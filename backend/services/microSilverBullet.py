"""
Microservicio Autónomo de Monitoreo, Análisis y Ejecución SILVER BULLET (microSilverBullet.py)
Estrategia: ICT SILVER BULLET (importada y adaptada desde Sentinel/core/SilverBullet.py)

Concepto Institucional ICT:
  1. Ventanas de Liquidez de 1 hora (horario nativo Nueva York, trasladado automáticamente a CDMX):
     - LONDON_OPEN : 03:00 – 04:00 NY
     - NY_OPENING  : 08:30 – 09:30 NY
     - NY_AM       : 10:00 – 11:00 NY
     - NY_PM       : 14:00 – 15:00 NY
  2. Rango de Referencia (primeros 15 min de la ventana): marca High y Low reales (mechas).
  3. Barrido de Liquidez (Liquidity Sweep) en los 45 min posteriores + filtro ADX >= minAdx:
     - Sweep de mínimos: low < refLow y close > refLow -> sesgo LARGO.
     - Sweep de máximos: high > refHigh y close < refHigh -> sesgo CORTO.
  4. Market Structure Shift (MSS): ruptura de estructura de las últimas 5 velas en dirección del sesgo.
  5. Fair Value Gap (FVG) de 3 velas (>= fvgMinPct) no mitigado tras el sweep/MSS.
  6. Entrada al retroceso al 25% superior/inferior del FVG (lógica Sentinel `calculate_fvg_setup`),
     Stop Loss detrás de la vela 1 / extremo del sweep (+ 0.1 ATR buffer),
     Take Profit estructural (Swing High/Low 20 velas, tope 3.0 ATR, piso minRr).
  7. Máximo 1 operación por ventana activa; gestión de BreakEven (50% hacia TP) y TSL opcional.
"""

import os
import sys
import time
import json
import logging
import threading as _threading
from datetime import datetime, timedelta, timezone, time as dt_time
from typing import Dict, Any, List, Optional, Tuple

import numpy as np
import pandas as pd
import talib as ta
import pytz
from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from backend.services.trade_executor import (
    execute_single_asset_entry,
    execute_single_asset_close,
    calculate_margin,
    check_account_margin_health
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("microSilverBullet")

STRATEGY_NAME = "SILVERBULLET"

SILVER_BULLET_WINDOWS: Dict[str, Dict[str, Any]] = {
    "LONDON_OPEN": {"label": "London Open", "short": "LDN 03-04 NY", "start": dt_time(3, 0), "end": dt_time(4, 0)},
    "NY_OPENING":  {"label": "NY Opening",  "short": "NY Open 08:30-09:30", "start": dt_time(8, 30), "end": dt_time(9, 30)},
    "NY_AM":       {"label": "New York AM", "short": "NY AM 10-11", "start": dt_time(10, 0), "end": dt_time(11, 0)},
    "NY_PM":       {"label": "New York PM", "short": "NY PM 14-15", "start": dt_time(14, 0), "end": dt_time(15, 0)},
}


def getAdaptiveConfigForSilverBullet(dbSession, symbol: str) -> Dict[str, Any]:
    """
    Lee configuración óptima para SilverBullet desde symbolstrategyconfig (strategy='SilverBullet').
    """
    defaultCfg = {
        "ventana": "ALL",
        "fvgMinPct": 0.0001,
        "minAdx": 15.0,
        "minRr": 1.5,
        "maxRr": 3.0,
        "usarFiltroHtf": True,
        "usarBreakEven": True,
        "usarTSL": False,
        "recommendation": "NEUTRAL",
        "winRate": 0.0,
        "profitFactor": 0.0
    }
    try:
        clean = (symbol or "").replace("/", "").strip().upper()
        row = dbSession.execute(text("""
            SELECT parametersJson, enabled
            FROM symbolstrategyconfig
            WHERE strategy IN ('SilverBullet', 'SILVERBULLET')
              AND UPPER(REPLACE(symbol, '/', '')) = :sym
            ORDER BY updatedAt DESC
            LIMIT 1
        """), {"sym": clean}).fetchone()

        if row and row[0]:
            params = json.loads(row[0]) if isinstance(row[0], str) else row[0]
            if isinstance(params, dict):
                defaultCfg["ventana"] = str(params.get("ventana", defaultCfg["ventana"])).upper()
                defaultCfg["fvgMinPct"] = float(params.get("fvgMinPct", params.get("fvg_min_pct", defaultCfg["fvgMinPct"])))
                defaultCfg["minAdx"] = float(params.get("minAdx", params.get("min_adx", defaultCfg["minAdx"])))
                defaultCfg["minRr"] = float(params.get("minRr", params.get("min_rr", defaultCfg["minRr"])))
                defaultCfg["maxRr"] = float(params.get("maxRr", defaultCfg["maxRr"]))
                defaultCfg["usarFiltroHtf"] = bool(params.get("usarFiltroHtf", params.get("filterByHtfTrend", False)))
                defaultCfg["usarBreakEven"] = bool(params.get("usarBreakEven", True))
                defaultCfg["usarTSL"] = bool(params.get("usarTSL", False))
                defaultCfg["recommendation"] = str(params.get("recommendation", "RECOMENDADA" if row[1] else "NEUTRAL"))
                defaultCfg["winRate"] = float(params.get("winRate", 0.0))
                defaultCfg["profitFactor"] = float(params.get("profitFactor", 0.0))
    except Exception as e:
        logger.debug(f"No se encontró config adaptativa SilverBullet para {symbol}: {e}")
    return defaultCfg


def fetchSilverBulletCandlesHistory(
    symbol: str,
    timeframe: str = "5min",
    days: int = 60,
    limit: int = 3500
) -> pd.DataFrame:
    """Reutiliza el cargador exact-timeframe de velas consolidadas (5min por defecto)."""
    from backend.services.microSniper import fetchSniperCandlesHistory
    return fetchSniperCandlesHistory(symbol=symbol, timeframe=timeframe, days=days, limitBars=limit)


def _getPipMultiplier(symbol: str) -> float:
    cleanSym = (symbol or "").replace("/", "").strip().upper()
    isJpy = "JPY" in cleanSym
    isCrypto = any(k in cleanSym for k in ["BTC", "ETH", "SOL", "LTC", "XRP"])
    isIndex = any(k in cleanSym for k in ["NAS100", "US30", "SPX500", "GER40"])
    isGold = "XAU" in cleanSym
    isOilSilverStock = any(k in cleanSym for k in [
        "XAG", "XTI", "XBR", "SPY", "APPLE", "QCOMM", "EWW",
        "NVIDIA", "GOOGLE", "AMAZON", "TESLA", "MSFT", "AMD"
    ])
    if isCrypto or isIndex:
        return 1.0
    if isGold:
        return 10.0
    if isJpy or isOilSilverStock:
        return 100.0
    return 10000.0


def calculateSilverBulletAnalysis(
    df: pd.DataFrame,
    symbol: str,
    ventana: str = "ALL",
    fvgMinPct: float = 0.0001,
    minAdx: float = 15.0,
    minRr: float = 1.5,
    maxRr: float = 3.0,
    usarFiltroHtf: bool = True,
    usarBreakEven: bool = True,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
    modoEntrada: str = "SILVER_BULLET"
) -> Dict[str, Any]:
    """
    Motor de análisis y simulación histórica ICT Silver Bullet (fiel a Sentinel/core/SilverBullet.py).

    Retorna:
      - currentWindow: ventana más reciente/activa con rango de referencia, sweep, MSS, FVG y estado
      - sessionZoom: límites de zoom en ms para la gráfica
      - signals: señales recientes detectadas
      - trades: historial completo de trades simulados en el periodo
      - metrics: winRate, profitFactor, netProfit, maxDrawdownPct, totalTrades, winningTrades, losingTrades
      - equityCurve: curva de capital simulado
    """
    if df is None or df.empty or len(df) < 35:
        return {
            "currentWindow": None,
            "sessionZoom": None,
            "signals": [],
            "trades": [],
            "metrics": {
                "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                "winRate": 0.0, "profitFactor": 0.0, "netProfit": 0.0,
                "maxDrawdownPct": 0.0, "totalPips": 0.0, "currentAdx": 0.0
            },
            "equityCurve": []
        }

    df = df.sort_index()
    localTz = pytz.timezone("America/Mexico_City")
    nyTz = pytz.timezone("America/New_York")

    df_tz = df.copy()
    if df_tz.index.tz is None:
        df_tz.index = df_tz.index.tz_localize(localTz, ambiguous="infer", nonexistent="shift_forward")
    else:
        df_tz.index = df_tz.index.tz_convert(localTz)

    closeVals = df_tz["close"].values.astype(float)
    highVals = df_tz["high"].values.astype(float)
    lowVals = df_tz["low"].values.astype(float)
    openVals = df_tz["open"].values.astype(float)

    adxArr = ta.ADX(highVals, lowVals, closeVals, timeperiod=14) if len(closeVals) >= 28 else np.full_like(closeVals, 25.0)
    atrArr = ta.ATR(highVals, lowVals, closeVals, timeperiod=14) if len(closeVals) >= 20 else np.full_like(closeVals, max(float(np.mean(highVals - lowVals)), 1e-5))
    ema200Arr = ta.EMA(closeVals, timeperiod=200) if len(closeVals) >= 200 else np.full_like(closeVals, np.nan)

    curAdxVal = float(adxArr[-1]) if (len(adxArr) > 0 and not np.isnan(adxArr[-1])) else 20.0

    pipMult = _getPipMultiplier(symbol)
    fvgMinPctVal = max(0.00001, float(fvgMinPct or 0.0001))
    minAdxVal = max(0.0, float(minAdx if minAdx is not None else 15.0))
    minRrVal = max(0.8, float(minRr or 1.5))
    maxRrVal = max(minRrVal, float(maxRr or 3.0))

    ventanaNorm = str(ventana or "ALL").strip().upper()
    if ventanaNorm in SILVER_BULLET_WINDOWS:
        selectedWindows = [(ventanaNorm, SILVER_BULLET_WINDOWS[ventanaNorm])]
    else:
        selectedWindows = list(SILVER_BULLET_WINDOWS.items())

    idxNy = df_tz.index.tz_convert(nyTz)
    nyDates = pd.unique(idxNy.date)

    trades: List[Dict[str, Any]] = []
    signals: List[Dict[str, Any]] = []
    lastWindowInfo: Optional[Dict[str, Any]] = None
    lastZoomBounds: Optional[Dict[str, Any]] = None
    nowLocal = datetime.now(localTz)

    # Pre-map timestamp -> positional index in df_tz for O(1) lookup
    tsToPos = {ts: i for i, ts in enumerate(df_tz.index)}

    for nyDay in nyDates:
        dayMask = (idxNy.date == nyDay)
        df_day = df_tz.loc[dayMask]
        if len(df_day) < 6:
            continue

        for wName, wInfo in selectedWindows:
            wStartNy = nyTz.localize(datetime.combine(nyDay, wInfo["start"]))
            wEndNy = nyTz.localize(datetime.combine(nyDay, wInfo["end"]))
            refEndNy = wStartNy + timedelta(minutes=15)
            # Ventana operativa para retest del FVG hasta 1h después del cierre de la hora Silver Bullet (como Sentinel)
            execEndNy = wStartNy + timedelta(hours=2)

            wStartLocal = wStartNy.astimezone(localTz)
            wEndLocal = wEndNy.astimezone(localTz)
            refEndLocal = refEndNy.astimezone(localTz)
            execEndLocal = execEndNy.astimezone(localTz)

            df_ref = df_day[(df_day.index >= wStartLocal) & (df_day.index < refEndLocal)]
            if df_ref.empty:
                continue

            refHigh = float(df_ref[["high", "open", "close"]].max().max())
            refLow = float(df_ref[["low", "open", "close"]].min().min())
            lastRefCandleTs = df_ref.index[-1]
            refSize = refHigh - refLow
            if refSize <= 0:
                continue

            statusStr = "VENTANA CONCLUIDA"
            if wStartLocal <= nowLocal <= execEndLocal:
                if nowLocal < refEndLocal:
                    statusStr = f"FORMANDO RANGO REF 15m ({wInfo['label']})"
                elif nowLocal <= wEndLocal:
                    statusStr = f"VENTANA ACTIVA · BUSCANDO SWEEP + FVG ({wInfo['label']})"
                else:
                    statusStr = f"EXTENSIÓN RETEST FVG ({wInfo['label']})"

            winInfoObj: Dict[str, Any] = {
                "windowKey": wName,
                "windowLabel": wInfo["label"],
                "windowShort": wInfo["short"],
                "session": "NY",
                "timeZone": "America/Mexico_City",
                "sessionDate": str(nyDay),
                "windowStart": wStartLocal.isoformat(),
                "windowEnd": wEndLocal.isoformat(),
                "refEnd": refEndLocal.isoformat(),
                "execEnd": execEndLocal.isoformat(),
                "windowStartMs": int(wStartLocal.timestamp() * 1000),
                "windowEndMs": int(wEndLocal.timestamp() * 1000),
                "refEndMs": int(refEndLocal.timestamp() * 1000),
                "lastRefCandleMs": int(lastRefCandleTs.timestamp() * 1000),
                "execEndMs": int(execEndLocal.timestamp() * 1000),
                "refHigh": round(refHigh, 5),
                "refLow": round(refLow, 5),
                "refSizePips": round(refSize * pipMult, 1),
                "minAdx": minAdxVal,
                "currentAdx": round(curAdxVal, 1),
                "minRr": minRrVal,
                "fvgMinPct": fvgMinPctVal,
                "status": statusStr,
                "sweep": None,
                "fvg": None
            }

            zoomStart = wStartLocal - timedelta(minutes=45)
            zoomEnd = execEndLocal + timedelta(minutes=45)
            zoomBoundsObj = {
                "zoomStart": zoomStart.isoformat(),
                "zoomEnd": zoomEnd.isoformat(),
                "startTsMs": int(zoomStart.timestamp() * 1000),
                "endTsMs": int(zoomEnd.timestamp() * 1000)
            }

            # Siempre conservar la ventana cronológicamente más reciente con velas
            lastWindowInfo = winInfoObj
            lastZoomBounds = zoomBoundsObj

            # 1. Detectar Liquidity Sweep en [refEndLocal, wEndLocal)
            df_post = df_day[(df_day.index >= refEndLocal) & (df_day.index < wEndLocal)]
            if df_post.empty:
                continue

            modoNorm = str(modoEntrada or "SILVER_BULLET").strip().upper()
            allowSb = modoNorm in ("SILVER_BULLET", "AMBOS")
            allowImb = modoNorm in ("IMBALANCE_SESION", "IMBALANCE", "AMBOS")

            sweepInfo: Optional[Dict[str, Any]] = None
            sweepPosInDay: Optional[int] = None
            if allowSb:
                for iPost in range(len(df_post)):
                    tsV = df_post.index[iPost]
                    posGlob = tsToPos[tsV]
                    adxV = float(adxArr[posGlob]) if not np.isnan(adxArr[posGlob]) else 25.0
                    if adxV < minAdxVal:
                        continue
                    vLow = float(lowVals[posGlob])
                    vHigh = float(highVals[posGlob])
                    vClose = float(closeVals[posGlob])

                    # Sweep de mínimos -> sesgo LARGO (mecha rompe refLow, cierra dentro > refLow)
                    if vLow < refLow and vClose > refLow:
                        sweepInfo = {
                            "direction": "LARGO",
                            "sweptLevel": round(refLow, 5),
                            "extremePrice": round(vLow, 5),
                            "time": tsV.isoformat(),
                            "timeMs": int(tsV.timestamp() * 1000),
                            "adx": round(adxV, 1)
                        }
                        sweepPosInDay = df_day.index.get_loc(tsV)
                        break

                    # Sweep de máximos -> sesgo CORTO (mecha rompe refHigh, cierra dentro < refHigh)
                    if vHigh > refHigh and vClose < refHigh:
                        sweepInfo = {
                            "direction": "CORTO",
                            "sweptLevel": round(refHigh, 5),
                            "extremePrice": round(vHigh, 5),
                            "time": tsV.isoformat(),
                            "timeMs": int(tsV.timestamp() * 1000),
                            "adx": round(adxV, 1)
                        }
                        sweepPosInDay = df_day.index.get_loc(tsV)
                        break

            isImbalanceMode = False
            if not sweepInfo or sweepPosInDay is None:
                if not allowImb:
                    continue
                isImbalanceMode = True
                winInfoObj["status"] = f"IMBALANCE {wInfo['label']} · BUSCANDO FVG DIRECTO"
                direction = "BOTH"
                df_search = df_day[(df_day.index >= wStartLocal) & (df_day.index <= execEndLocal)]
            else:
                winInfoObj["sweep"] = sweepInfo
                winInfoObj["status"] = f"SWEEP {sweepInfo['direction']} DETECTADO · BUSCANDO MSS + FVG"
                direction = sweepInfo["direction"]
                df_search = df_day.iloc[sweepPosInDay + 1:]
                df_search = df_search[df_search.index <= execEndLocal]

            if df_search.empty:
                continue

            fvgInfo: Optional[Dict[str, Any]] = None
            fvgPosGlob: Optional[int] = None
            fvgPosInDay: Optional[int] = None
            mssDone = isImbalanceMode

            for tsS in df_search.index:
                posG = tsToPos[tsS]
                if posG < 6:
                    continue
                cS = float(closeVals[posG])
                if isImbalanceMode:
                    adxS = float(adxArr[posG]) if not np.isnan(adxArr[posG]) else 25.0
                    if adxS < minAdxVal:
                        continue
                # Verificar MSS en ventana de 5 velas previas (solo en modo Silver Bullet)
                if not mssDone:
                    if direction == "LARGO" and cS > float(np.max(highVals[posG - 5:posG])):
                        mssDone = True
                    elif direction == "CORTO" and cS < float(np.min(lowVals[posG - 5:posG])):
                        mssDone = True
                if not mssDone:
                    continue

                # Filtro opcional HTF (EMA 200 en 5m como proxy macro tendencial)
                if usarFiltroHtf and not np.isnan(ema200Arr[posG]):
                    if direction == "LARGO" and cS < float(ema200Arr[posG]):
                        continue
                    if direction == "CORTO" and cS > float(ema200Arr[posG]):
                        continue

                # Fair Value Gap de 3 velas: vela1 = posG-2, vela2 = posG-1, vela3 = posG
                v1High = float(highVals[posG - 2])
                v1Low = float(lowVals[posG - 2])
                v3High = float(highVals[posG])
                v3Low = float(lowVals[posG])
                atrVal = float(atrArr[posG]) if not np.isnan(atrArr[posG]) and atrArr[posG] > 0 else max(refSize * 0.25, 1e-5)

                canBull = (direction in ("LARGO", "BOTH")) and (not usarFiltroHtf or np.isnan(ema200Arr[posG]) or cS >= float(ema200Arr[posG]))
                canBear = (direction in ("CORTO", "BOTH")) and (not usarFiltroHtf or np.isnan(ema200Arr[posG]) or cS <= float(ema200Arr[posG]))

                if canBull and v3Low > v1High:
                    direction = "LARGO"
                    gapSize = v3Low - v1High
                    if (gapSize / max(cS, 1e-9)) >= fvgMinPctVal:
                        fvgTop = v3Low
                        fvgBot = v1High
                        targetEntry = fvgTop - (gapSize * 0.25)
                        slBase = min(v1Low, float(sweepInfo["extremePrice"])) if sweepInfo else v1Low
                        slPx = slBase - (atrVal * 0.10)
                        slDist = targetEntry - slPx
                        if slDist <= 0:
                            continue
                        priorStart = max(0, posG - 20)
                        swingHigh = float(np.max(highVals[priorStart:posG + 1]))
                        tpCap = targetEntry + (atrVal * 3.0)
                        tpRef = min(swingHigh, tpCap) if swingHigh > targetEntry else (targetEntry + slDist * minRrVal)
                        tpMin = targetEntry + (slDist * minRrVal)
                        tpMax = targetEntry + (slDist * maxRrVal)
                        tpPx = min(max(tpRef, tpMin), tpMax)

                        fvgInfo = {
                            "type": "Bullish_FVG",
                            "direction": "LARGO",
                            "mode": "IMBALANCE" if isImbalanceMode else "SILVER_BULLET",
                            "top": round(fvgTop, 5),
                            "bottom": round(fvgBot, 5),
                            "mid": round((fvgTop + fvgBot) / 2.0, 5),
                            "entry": round(targetEntry, 5),
                            "sl": round(slPx, 5),
                            "tp": round(tpPx, 5),
                            "rr": round((tpPx - targetEntry) / slDist, 2),
                            "gapPct": round((gapSize / max(cS, 1e-9)) * 100.0, 4),
                            "candleTime": tsS.isoformat(),
                            "candleTimeMs": int(tsS.timestamp() * 1000),
                            "startCandleTimeMs": int(df_tz.index[posG - 2].timestamp() * 1000),
                            "status": "ESPERANDO_RETEST"
                        }
                        fvgPosGlob = posG
                        fvgPosInDay = df_day.index.get_loc(tsS)
                        break

                elif canBear and v3High < v1Low:
                    direction = "CORTO"
                    gapSize = v1Low - v3High
                    if (gapSize / max(cS, 1e-9)) >= fvgMinPctVal:
                        fvgTop = v1Low
                        fvgBot = v3High
                        targetEntry = fvgBot + (gapSize * 0.25)
                        slBase = max(v1High, float(sweepInfo["extremePrice"])) if sweepInfo else v1High
                        slPx = slBase + (atrVal * 0.10)
                        slDist = slPx - targetEntry
                        if slDist <= 0:
                            continue
                        priorStart = max(0, posG - 20)
                        swingLow = float(np.min(lowVals[priorStart:posG + 1]))
                        tpCap = targetEntry - (atrVal * 3.0)
                        tpRef = max(swingLow, tpCap) if swingLow < targetEntry else (targetEntry - slDist * minRrVal)
                        tpMin = targetEntry - (slDist * minRrVal)
                        tpMax = targetEntry - (slDist * maxRrVal)
                        tpPx = max(min(tpRef, tpMin), tpMax)

                        fvgInfo = {
                            "type": "Bearish_FVG",
                            "direction": "CORTO",
                            "top": round(fvgTop, 5),
                            "bottom": round(fvgBot, 5),
                            "mid": round((fvgTop + fvgBot) / 2.0, 5),
                            "entry": round(targetEntry, 5),
                            "sl": round(slPx, 5),
                            "tp": round(tpPx, 5),
                            "rr": round((targetEntry - tpPx) / slDist, 2),
                            "gapPct": round((gapSize / max(cS, 1e-9)) * 100.0, 4),
                            "candleTime": tsS.isoformat(),
                            "candleTimeMs": int(tsS.timestamp() * 1000),
                            "startCandleTimeMs": int(df_tz.index[posG - 2].timestamp() * 1000),
                            "status": "ESPERANDO_RETEST"
                        }
                        fvgPosGlob = posG
                        fvgPosInDay = df_day.index.get_loc(tsS)
                        break

            if not fvgInfo or fvgPosGlob is None or fvgPosInDay is None:
                continue

            winInfoObj["fvg"] = fvgInfo
            winInfoObj["status"] = f"FVG {direction} CONFIRMADO ({wInfo['label']}) · ESPERANDO RETEST"

            # 3. Esperar Retest del FVG dentro de la ventana operativa (hasta execEndLocal)
            entryPx = float(fvgInfo["entry"])
            slPx = float(fvgInfo["sl"])
            tpPx = float(fvgInfo["tp"])
            slDist = abs(entryPx - slPx)

            df_retest = df_day.iloc[fvgPosInDay + 1:]
            df_retest_win = df_retest[df_retest.index <= execEndLocal]

            entryTs = None
            entryPosInDay = None
            from backend.core.market_hours import is_market_open_at
            for tsR in df_retest_win.index:
                if not is_market_open_at(symbol, tsR):
                    continue
                posR = tsToPos[tsR]
                rLow = float(lowVals[posR])
                rHigh = float(highVals[posR])
                # Verificar invalidación previa por SL antes del toque
                if direction == "LARGO":
                    if rLow <= slPx:
                        break
                    if rLow <= entryPx:
                        entryTs = tsR
                        entryPosInDay = df_day.index.get_loc(tsR)
                        break
                else:
                    if rHigh >= slPx:
                        break
                    if rHigh >= entryPx:
                        entryTs = tsR
                        entryPosInDay = df_day.index.get_loc(tsR)
                        break

            if entryTs is None or entryPosInDay is None:
                continue

            fvgInfo["status"] = "ACTIVADO"
            winInfoObj["status"] = f"ENTRADA {direction} ACTIVADA EN FVG ({wInfo['label']})"

            # 4. Simular salida de la operación en las velas posteriores (del resto del día)
            df_after = df_day.iloc[entryPosInDay + 1:]
            exitPx = None
            exitTs = None
            exitReason = "EN_CURSO"
            curSl = slPx
            beTriggered = False
            _sb_bed = max(abs(entryPx - slPx) * 0.85, abs(tpPx - entryPx) * 0.55)
            beLevel = entryPx + _sb_bed if direction == "LARGO" else entryPx - _sb_bed

            for tsE in df_after.index:
                posE = tsToPos[tsE]
                eH = float(highVals[posE])
                eL = float(lowVals[posE])
                if direction == "LARGO":
                    if usarBreakEven and not beTriggered and eH >= beLevel:
                        beTriggered = True
                        curSl = entryPx
                    if eL <= curSl:
                        exitPx = curSl
                        exitTs = tsE
                        exitReason = "BREAKEVEN" if (beTriggered and abs(curSl - entryPx) < 1e-8) else "STOP_LOSS"
                        break
                    if eH >= tpPx:
                        exitPx = tpPx
                        exitTs = tsE
                        exitReason = "TAKE_PROFIT"
                        break
                else:
                    if usarBreakEven and not beTriggered and eL <= beLevel:
                        beTriggered = True
                        curSl = entryPx
                    if eH >= curSl:
                        exitPx = curSl
                        exitTs = tsE
                        exitReason = "BREAKEVEN" if (beTriggered and abs(curSl - entryPx) < 1e-8) else "STOP_LOSS"
                        break
                    if eL <= tpPx:
                        exitPx = tpPx
                        exitTs = tsE
                        exitReason = "TAKE_PROFIT"
                        break

            if exitPx is None and not df_after.empty:
                # Si la sesión ya cerró (día anterior), cerrar al final del día
                if nyDay < nowLocal.astimezone(nyTz).date():
                    exitTs = df_after.index[-1]
                    exitPx = float(df_after["close"].iloc[-1])
                    exitReason = "CIERRE_SESION"

            sigObj: Dict[str, Any] = {
                "datetime": entryTs.strftime("%Y-%m-%d %H:%M"),
                "timeMs": int(entryTs.timestamp() * 1000),
                "direction": direction,
                "window": wName,
                "windowLabel": wInfo["label"],
                "entry": round(entryPx, 5),
                "stopLoss": round(slPx, 5),
                "takeProfit": round(tpPx, 5),
                "rr": fvgInfo["rr"],
                "adx": sweepInfo["adx"] if sweepInfo else round(curAdxVal, 1),
                "exitReason": exitReason if exitPx is not None else None,
                "exitPrice": round(exitPx, 5) if exitPx is not None else None,
                "closeTime": exitTs.strftime("%Y-%m-%d %H:%M") if exitTs is not None else None,
                "closeTimeMs": int(exitTs.timestamp() * 1000) if exitTs is not None else None
            }
            signals.append(sigObj)

            if exitPx is not None and exitTs is not None:
                fvgInfo["closeTimeMs"] = int(exitTs.timestamp() * 1000)
                fvgInfo["exitReason"] = exitReason
                winInfoObj["tradeCloseTimeMs"] = int(exitTs.timestamp() * 1000)
                winInfoObj["exitReason"] = exitReason

                rawPips = (exitPx - entryPx) * pipMult if direction == "LARGO" else (entryPx - exitPx) * pipMult
                rMultiple = ((exitPx - entryPx) / slDist) if direction == "LARGO" else ((entryPx - exitPx) / slDist)
                riskUsd = initialCapital * (riskPct / 100.0)
                pnlUsd = round(riskUsd * rMultiple, 2)

                trades.append({
                    "direction": direction,
                    "window": wInfo["label"],
                    "entryDate": entryTs.strftime("%Y-%m-%d %H:%M"),
                    "exitDate": exitTs.strftime("%Y-%m-%d %H:%M"),
                    "entryPrice": round(entryPx, 5),
                    "exitPrice": round(exitPx, 5),
                    "stopLoss": round(slPx, 5),
                    "takeProfit": round(tpPx, 5),
                    "pips": round(rawPips, 1),
                    "rMultiple": round(rMultiple, 2),
                    "pnl": pnlUsd,
                    "exitReason": exitReason
                })

    # Métricas y curva de capital
    totalTrades = len(trades)
    wins = [t for t in trades if t["pnl"] > 0]
    losses = [t for t in trades if t["pnl"] < 0]
    grossWin = sum(t["pnl"] for t in wins)
    grossLoss = abs(sum(t["pnl"] for t in losses))
    netProfit = round(sum(t["pnl"] for t in trades), 2)
    winRate = round((len(wins) / totalTrades) * 100.0, 1) if totalTrades > 0 else 0.0
    profitFactor = round(grossWin / grossLoss, 2) if grossLoss > 0 else (9.99 if grossWin > 0 else 0.0)
    totalPips = round(sum(t["pips"] for t in trades), 1)

    equity = initialCapital
    peak = initialCapital
    maxDd = 0.0
    equityCurve = []
    for t in trades:
        equity = round(equity + t["pnl"], 2)
        if equity > peak:
            peak = equity
        dd = ((peak - equity) / peak * 100.0) if peak > 0 else 0.0
        if dd > maxDd:
            maxDd = dd
        equityCurve.append({"date": t["exitDate"], "equity": equity})

    metrics = {
        "totalTrades": totalTrades,
        "winningTrades": len(wins),
        "losingTrades": len(losses),
        "winRate": winRate,
        "profitFactor": profitFactor,
        "netProfit": netProfit,
        "maxDrawdownPct": round(maxDd, 2),
        "totalPips": totalPips,
        "currentAdx": round(curAdxVal, 1)
    }

    return {
        "currentWindow": lastWindowInfo,
        "sessionZoom": lastZoomBounds,
        "signals": signals[-20:],
        "trades": trades,
        "metrics": metrics,
        "equityCurve": equityCurve
    }


# ==============================================================================
# EVALUACIÓN EN TIEMPO REAL Y MOTOR MULTI-HILO A NIVEL DE CUENTA
# ==============================================================================

_lastSbLogTime: Dict[Tuple[int, str], float] = {}
_failedSbOrderCooldown: Dict[Tuple[int, str], float] = {}
_sbCacheLock = _threading.Lock()
_sbCandlesCache: Dict[Tuple, Tuple[float, pd.DataFrame]] = {}
_sbSignalsCache: Dict[Tuple, Tuple[float, Dict[str, Any]]] = {}
_SB_CANDLES_TTL_SEC = 15.0
_SB_SIGNALS_TTL_SEC = 20.0


def _shouldLogSb(idCuenta: int, symbol: str, intervalSec: float = 30.0) -> bool:
    key = (idCuenta, symbol)
    now = time.time()
    if now - _lastSbLogTime.get(key, 0.0) >= intervalSec:
        _lastSbLogTime[key] = now
        return True
    return False


def _isSbInCooldown(idCuenta: int, symbol: str) -> bool:
    return time.time() < _failedSbOrderCooldown.get((idCuenta, symbol), 0.0)


def _setSbCooldown(idCuenta: int, symbol: str, seconds: float = 120.0) -> None:
    _failedSbOrderCooldown[(idCuenta, symbol)] = time.time() + seconds


def _getCachedSbCandles(symbol: str, timeframe: str, days: int = 10) -> pd.DataFrame:
    key = (symbol.upper(), timeframe.lower(), int(days))
    now = time.time()
    with _sbCacheLock:
        entry = _sbCandlesCache.get(key)
        if entry and (now - entry[0] < _SB_CANDLES_TTL_SEC):
            return entry[1]
    df = fetchSilverBulletCandlesHistory(symbol, timeframe=timeframe, days=days)
    with _sbCacheLock:
        _sbCandlesCache[key] = (time.time(), df)
    return df


def _getCachedSbAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str,
    ventana: str,
    fvgMinPct: float,
    minAdx: float,
    minRr: float,
    maxRr: float,
    usarFiltroHtf: bool,
    usarBreakEven: bool,
    modoEntrada: str = "SILVER_BULLET"
) -> Dict[str, Any]:
    lastTs = str(df.index[-1]) if (df is not None and not df.empty) else ""
    key = (
        symbol.upper(), timeframe.lower(), ventana, round(float(fvgMinPct), 6),
        round(float(minAdx), 2), round(float(minRr), 2), round(float(maxRr), 2),
        bool(usarFiltroHtf), bool(usarBreakEven), str(modoEntrada or "SILVER_BULLET").upper(), lastTs
    )
    now = time.time()
    with _sbCacheLock:
        entry = _sbSignalsCache.get(key)
        if entry and (now - entry[0] < _SB_SIGNALS_TTL_SEC):
            return entry[1]
    res = calculateSilverBulletAnalysis(
        df=df,
        symbol=symbol,
        ventana=ventana,
        fvgMinPct=fvgMinPct,
        minAdx=minAdx,
        minRr=minRr,
        maxRr=maxRr,
        usarFiltroHtf=usarFiltroHtf,
        usarBreakEven=usarBreakEven,
        modoEntrada=modoEntrada
    )
    with _sbCacheLock:
        if len(_sbSignalsCache) > 128:
            oldest = min(_sbSignalsCache.items(), key=lambda kv: kv[1][0])[0]
            _sbSignalsCache.pop(oldest, None)
        _sbSignalsCache[key] = (time.time(), res)
    return res


def evaluateSingleSilverBullet(dbSession, sbRecord: Dict[str, Any]) -> None:
    """
    Evalúa un par configurado en userSILVERBULLET en tiempo real:
      - Gestiona posiciones abiertas (BreakEven, TSL, TP, SL con reconfirmación anti-spike 1s, cierre fin de semana).
      - Si no hay posición abierta y operar=1, evalúa setups ICT Silver Bullet recientes.
    """
    from backend.services.microSniper import (
        isMarketOpenForSymbol,
        isDividendShortRestricted
    )
    from backend.services.microCart import isWeekendClosingWindow

    idCuenta = int(sbRecord["idCuenta"])
    symbol = str(sbRecord["symbol"]).strip()
    timeframe = str(sbRecord.get("Temporalidad") or "5min").strip()
    operar = bool(sbRecord.get("operar", False))
    ventana = str(sbRecord.get("ventana") or "ALL").strip().upper()
    fvgMinPct = float(sbRecord.get("fvgMinPct") or 0.0001)
    minAdx = float(sbRecord.get("minAdx") if sbRecord.get("minAdx") is not None else 15.0)
    minRr = float(sbRecord.get("minRr") or 1.5)
    maxRr = float(sbRecord.get("maxRr") or 3.0)
    usarFiltroHtf = bool(sbRecord.get("usarFiltroHtf", False))
    usarBreakEven = bool(sbRecord.get("usarBreakEven", True))
    usarTSL = bool(sbRecord.get("usarTSL", False))

    openTrades = dbSession.execute(text("""
        SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven, margin_used, ticketId, openTime
        FROM trades
        WHERE idCuenta = :idc
          AND strategy IN ('SILVERBULLET', 'SilverBullet')
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()

    if not openTrades and not operar:
        return

    nowUtc = datetime.now(timezone.utc)
    from backend.services.holidayService import isHolidayEveClosingWindow
    isFridayPreCloseWindow = bool(openTrades and ((nowUtc.weekday() == 4 and nowUtc.hour == 21) or isHolidayEveClosingWindow()) and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession))
    if not isMarketOpenForSymbol(symbol) and not isFridayPreCloseWindow:
        if _shouldLogSb(idCuenta, symbol, 300.0):
            logger.info(f"⏸️ [SILVERBULLET] Mercado cerrado para {symbol}.")
        return

    df = _getCachedSbCandles(symbol, timeframe=timeframe, days=10)
    if df.empty or len(df) < 50:
        if _shouldLogSb(idCuenta, symbol, 60.0):
            logger.warning(f"⚠️ [SILVERBULLET] Velas insuficientes para {symbol} ({timeframe}).")
        return

    currentPx = float(df["close"].iloc[-1])
    highVal = float(df["high"].iloc[-1])
    lowVal = float(df["low"].iloc[-1])
    lastCandleTs = df.index[-1]

    candleIsFresh = False
    try:
        tsLast = pd.to_datetime(lastCandleTs)
        if hasattr(tsLast, "tz") and tsLast.tz is not None:
            tsLast = tsLast.tz_localize(None)
        candleIsFresh = abs((datetime.now() - tsLast.to_pydatetime()).total_seconds()) <= 900.0
    except Exception:
        candleIsFresh = False

    livePx = None
    firstDirection = str(openTrades[0]["direction"] or "LARGO").upper() if openTrades else None
    if openTrades:
        try:
            from backend.api.routes import get_live_price_from_mt5
            fetchedLive = get_live_price_from_mt5(symbol, direction=firstDirection)
            refPx = float(openTrades[0]["entryPrice"] or currentPx)
            if fetchedLive and fetchedLive > 0 and refPx > 0 and 0.75 < (fetchedLive / refPx) < 1.35:
                livePx = float(fetchedLive)
                currentPx = livePx
                trOpenDt = openTrades[0].get("openTime")
                candleAfterOpen = True
                if trOpenDt is not None:
                    try:
                        tsL = pd.to_datetime(lastCandleTs).tz_localize(None) if getattr(pd.to_datetime(lastCandleTs), "tz", None) else pd.to_datetime(lastCandleTs)
                        tsO = pd.to_datetime(trOpenDt).tz_localize(None) if getattr(pd.to_datetime(trOpenDt), "tz", None) else pd.to_datetime(trOpenDt)
                        candleAfterOpen = (tsL >= tsO)
                    except Exception:
                        candleAfterOpen = False
                if candleIsFresh and candleAfterOpen and 0.90 < (highVal / livePx) < 1.10 and 0.90 < (lowVal / livePx) < 1.10:
                    highVal = max(highVal, livePx)
                    lowVal = min(lowVal, livePx)
                else:
                    highVal = livePx
                    lowVal = livePx
        except Exception:
            pass

    # Gestión de posiciones abiertas
    if openTrades:
        firstTr = openTrades[0]
        direction = str(firstTr["direction"] or "LARGO").upper()
        isLong = "LARG" in direction or "BUY" in direction
        entryPx = float(firstTr["entryPrice"] or currentPx)
        slPx = float(firstTr["stopLoss"]) if firstTr.get("stopLoss") is not None else None
        tpPx = float(firstTr["takeProfit"]) if firstTr.get("takeProfit") is not None else None
        isBe = bool(firstTr.get("isBreakEven", 0))

        shouldClose = False
        exitReason = ""
        exitFillPx = currentPx

        if usarBreakEven and not isBe and tpPx and entryPx:
            beTrigger = entryPx + (tpPx - entryPx) * 0.50 if isLong else entryPx - (entryPx - tpPx) * 0.50
            if (highVal >= beTrigger) if isLong else (lowVal <= beTrigger):
                dbSession.execute(text("UPDATE trades SET isBreakEven = 1, stopLoss = :nsl WHERE idTrade = :idt"), {"nsl": entryPx, "idt": firstTr["idTrade"]})
                dbSession.commit()
                logger.info(f"🛡️ [SILVERBULLET] Posición #{firstTr['idTrade']} {symbol} movida a BreakEven @ {entryPx:.5f}")
                isBe = True
                slPx = entryPx

        if usarTSL and slPx and (isBe or not usarBreakEven):
            atrVal = float((df["high"].iloc[-14:] - df["low"].iloc[-14:]).mean()) if len(df) >= 14 else 0.0010
            slDistance = atrVal * 1.5
            if isLong:
                cand = min(highVal - slDistance, tpPx) if tpPx is not None else (highVal - slDistance)
                if cand > slPx:
                    dbSession.execute(text("UPDATE trades SET stopLoss = :nsl WHERE idTrade = :idt"), {"nsl": cand, "idt": firstTr["idTrade"]})
                    dbSession.commit()
                    slPx = cand
            else:
                cand = max(lowVal + slDistance, tpPx) if tpPx is not None else (lowVal + slDistance)
                if cand < slPx:
                    dbSession.execute(text("UPDATE trades SET stopLoss = :nsl WHERE idTrade = :idt"), {"nsl": cand, "idt": firstTr["idTrade"]})
                    dbSession.commit()
                    slPx = cand

        if tpPx is not None:
            if (highVal >= tpPx) if isLong else (lowVal <= tpPx):
                shouldClose = True
                exitReason = f"Take Profit Alcanzado (@ {tpPx:.5f})"
                exitFillPx = tpPx

        if not shouldClose and slPx is not None:
            if (lowVal <= slPx) if isLong else (highVal >= slPx):
                confirmedSl = True
                try:
                    from backend.api.routes import get_live_price_from_mt5
                    time.sleep(1.0)
                    confirmPx = get_live_price_from_mt5(symbol, direction=direction)
                    if confirmPx and confirmPx > 0:
                        if not ((confirmPx <= slPx) if isLong else (confirmPx >= slPx)):
                            confirmedSl = False
                        else:
                            currentPx = float(confirmPx)
                except Exception:
                    pass
                if confirmedSl:
                    shouldClose = True
                    exitReason = f"{'BreakEven' if isBe and abs(slPx - entryPx) < 0.0001 else 'Stop Loss'} Ejecutado (@ {slPx:.5f})"
                    exitFillPx = currentPx if (livePx is not None) else slPx

        if not shouldClose and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            shouldClose = True
            exitReason = "Cierre Preventivo Fin de Semana"
            exitFillPx = currentPx

        if shouldClose:
            logger.info(f"🎯 [SILVERBULLET] Cerrando #{firstTr['idTrade']} {symbol}: {exitReason}")
            for tr in openTrades:
                execute_single_asset_close(
                    dbSession=dbSession,
                    idCuenta=idCuenta,
                    tradeRow=dict(tr),
                    strategy=STRATEGY_NAME,
                    exitPrice=exitFillPx,
                    closeReason=f"Cierre SILVERBULLET ({exitReason})"
                )
            _setSbCooldown(idCuenta, symbol, 180.0)
            if str(sbRecord.get("accionCierre") or "Continua").strip().lower() == "para":
                dbSession.execute(text("UPDATE userSILVERBULLET SET operar = 0 WHERE id = :sid"), {"sid": sbRecord["id"]})
                dbSession.commit()
        return

    # Evaluación de nuevas señales Silver Bullet
    if operar:
        if isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            return
        from backend.services.holidayService import isHolidayEntryBlocked
        isHolBlocked, holDetail = isHolidayEntryBlocked()
        if isHolBlocked:
            if _shouldLogSb(idCuenta, symbol, 300.0):
                logger.info(f"🗓️ [SILVERBULLET] [{symbol}] {holDetail}. Apertura omitida.")
            return
        if _isSbInCooldown(idCuenta, symbol):
            return

        resAnalysis = _getCachedSbAnalysis(
            df=df, symbol=symbol, timeframe=timeframe, ventana=ventana,
            fvgMinPct=fvgMinPct, minAdx=minAdx, minRr=minRr, maxRr=maxRr,
            usarFiltroHtf=usarFiltroHtf, usarBreakEven=usarBreakEven,
            modoEntrada=str(sbRecord.get("modoEntrada") or "SILVER_BULLET")
        )
        signals = resAnalysis.get("signals", [])
        if not signals:
            if _shouldLogSb(idCuenta, symbol, 60.0):
                cw = resAnalysis.get("currentWindow")
                st = cw.get("status", "Sin señal") if cw else "Sin ventana activa"
                logger.info(f"🔫 [SILVERBULLET] Cuenta {idCuenta} | {symbol} | Px={currentPx:.5f} | {st}")
            return

        lastSig = signals[-1]
        try:
            sigDt = pd.to_datetime(lastSig.get("datetime"))
            diffSec = abs((datetime.now() - sigDt.to_pydatetime()).total_seconds())
            if diffSec > 1200:
                return
        except Exception:
            return

        directionStr = "LARGO" if lastSig.get("direction") == "LARGO" else "CORTO"
        isLong = (directionStr == "LARGO")
        entryPx = float(lastSig["entry"])
        slPrice = float(lastSig["stopLoss"])
        tpPrice = float(lastSig["takeProfit"])

        if not isLong:
            isDivRestr, divDetail = isDividendShortRestricted(dbSession, symbol)
            if isDivRestr:
                logger.info(f"🚫 [SILVERBULLET] [{symbol}] CORTO bloqueado por dividendos ({divDetail}).")
                return

        rowAcc = dbSession.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc"), {"idc": idCuenta}).fetchone()
        cap = float(rowAcc[0] or 1000.0) if rowAcc else 1000.0
        riesgoPct = float(rowAcc[1] or 1.0) if rowAcc else 1.0
        multRiesgo = max(0.1, float(sbRecord.get("multiplicadorRiesgo") or 1.0))

        effectiveRiesgoPct = riesgoPct * multRiesgo
        allocationRate = (effectiveRiesgoPct / 100.0) if effectiveRiesgoPct >= 0.05 else effectiveRiesgoPct
        if allocationRate <= 0:
            allocationRate = 0.01

        canOperate, marginInd, totalMargin, equity, minMarginRequired = check_account_margin_health(dbSession, idCuenta, cap)
        if not canOperate:
            logger.warning(f"⛔ [SILVERBULLET] [{symbol}] Margen insuficiente ({marginInd:.1f}% < {minMarginRequired:.0f}%).")
            return

        cleanSym = symbol.replace("/", "").upper()
        rowSym = dbSession.execute(text("SELECT min_lots, margen, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
        minLots = float(rowSym[0] or 1000.0) if rowSym else 1000.0
        margenPct = float(rowSym[1] or 0.5) if rowSym else 0.5
        minMargen1Lot = max(0.01, calculate_margin(symbol, minLots, entryPx, margenPct))
        availableEquity = max(0.0, equity - totalMargin)
        sizingBase = min(availableEquity, max(0.0, cap - totalMargin))

        entryBudget = sizingBase * allocationRate
        multA = max(1, int(entryBudget // minMargen1Lot)) if (entryBudget >= minMargen1Lot and minMargen1Lot > 0) else 1
        marginUsed = round(multA * minMargen1Lot, 2)
        projectedTotalMargin = totalMargin + marginUsed
        projectedIndicator = (equity / projectedTotalMargin * 100.0) if (projectedTotalMargin > 0 and equity > 0) else 0.0

        if (marginUsed > availableEquity) or (projectedIndicator < minMarginRequired):
            multA = 1
            marginUsed = round(minMargen1Lot, 2)
            projectedTotalMargin = totalMargin + marginUsed
            projectedIndicator = (equity / projectedTotalMargin * 100.0) if (projectedTotalMargin > 0 and equity > 0) else 0.0

        if (marginUsed > availableEquity) or (projectedIndicator < minMarginRequired):
            return

        units = round(multA * minLots, 4)
        winLbl = lastSig.get("windowLabel") or ventana
        logger.info(
            f"🎯 [SILVERBULLET] DISPARO {directionStr} en {symbol} ({winLbl}) | "
            f"Px={entryPx:.5f} | SL={slPrice:.5f} | TP={tpPrice:.5f} | Units={units:g} | Cuenta #{idCuenta}"
        )

        resEntry = execute_single_asset_entry(
            dbSession=dbSession,
            idCuenta=idCuenta,
            strategy=STRATEGY_NAME,
            setup=f"SILVERBULLET {winLbl} {timeframe.upper()}",
            symbol=symbol,
            direction=directionStr,
            timeframe=timeframe,
            size=units,
            price=entryPx,
            sl=slPrice,
            tp=tpPrice,
            margenPct=margenPct,
            comment=f"SILVERBULLET {winLbl} {directionStr}",
            signalType=f"SILVERBULLET {winLbl}",
            candleDt=datetime.now()
        )
        if not resEntry.get("success"):
            _setSbCooldown(idCuenta, symbol, 120.0)
            logger.error(f"❌ [SILVERBULLET] Error ejecutando orden Cuenta #{idCuenta} {symbol}: {resEntry.get('error')}")


def processSilverBulletForAccount(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        try:
            from backend.services.genericStrategyRuntime import reconcile_broker_closed_trades
            reconcile_broker_closed_trades(db, idCuenta, "SILVERBULLET", logger)
        except Exception as exRec:
            logger.debug(f"[SILVERBULLET] Reconcile skip Cuenta #{idCuenta}: {exRec}")
        sql = text("""
            SELECT s.id, s.idUsuario, s.idCuenta, s.symbol, s.Temporalidad, s.periodo,
                   s.ventana, s.fvgMinPct, s.minAdx, s.minRr, s.maxRr, s.usarFiltroHtf,
                   s.operar, s.accionCierre, s.tipoCierre, s.usarBreakEven, s.usarTSL, s.multiplicadorRiesgo,
                   COALESCE(s.modoEntrada, 'SILVER_BULLET') AS modoEntrada
            FROM userSILVERBULLET s
            JOIN cuenta c ON s.idCuenta = c.idCuenta
            WHERE s.idCuenta = :idc AND (s.borrado = 0 OR s.borrado IS NULL) AND c.Activo = 1
              AND (s.operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = s.idCuenta
                    AND t.strategy IN ('SILVERBULLET', 'SilverBullet')
                    AND (t.symbol = s.symbol OR t.setup = s.symbol)
                    AND t.status = 'OPEN'
              ))
            ORDER BY s.operar DESC, s.id ASC
        """)
        records = db.execute(sql, {"idc": idCuenta}).mappings().fetchall()
        from backend.services.genericStrategyRuntime import sort_configs_by_entry_priority
        records = sort_configs_by_entry_priority(db, idCuenta, "SILVERBULLET", records)
        for rec in records:
            try:
                evaluateSingleSilverBullet(db, dict(rec))
            except Exception as exSingle:
                logger.error(f"❌ [SILVERBULLET] Error evaluando {rec.get('symbol')} (Cuenta {idCuenta}): {exSingle}", exc_info=True)
            time.sleep(0.3)
    except Exception as exAcc:
        logger.error(f"❌ [SILVERBULLET] Error procesando Cuenta #{idCuenta}: {exAcc}", exc_info=True)
    finally:
        db.close()


def main() -> None:
    import fcntl
    from concurrent.futures import ThreadPoolExecutor

    lock_file = open("/tmp/microSilverBullet.lock", "w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (IOError, BlockingIOError):
        print("⚠️ Ya existe una instancia de microSilverBullet en ejecución. Abortando.")
        sys.exit(0)

    logger.info("==========================================================")
    logger.info("🚀 Iniciando Microservicio SILVER BULLET (microSilverBullet.py)")
    logger.info("⚡ Ventanas ICT: London Open / NY Opening / NY AM / NY PM")
    logger.info("==========================================================")

    executor = ThreadPoolExecutor(max_workers=10, thread_name_prefix="SilverBulletWorker")

    while True:
        db = SessionLocal()
        try:
            sqlAccounts = text("""
                SELECT DISTINCT s.idCuenta
                FROM userSILVERBULLET s
                JOIN cuenta c ON s.idCuenta = c.idCuenta
                WHERE (s.borrado = 0 OR s.borrado IS NULL) AND c.Activo = 1
                  AND (s.operar = 1 OR EXISTS (
                      SELECT 1 FROM trades t
                      WHERE t.idCuenta = s.idCuenta
                        AND t.strategy IN ('SILVERBULLET', 'SilverBullet')
                        AND (t.symbol = s.symbol OR t.setup = s.symbol)
                        AND t.status = 'OPEN'
                  ))
                ORDER BY s.idCuenta ASC
            """)
            activeAccountIds = [int(r[0]) for r in db.execute(sqlAccounts).fetchall()]
        except Exception as exMain:
            logger.error(f"❌ [SILVERBULLET] Error consultando cuentas activas: {exMain}", exc_info=True)
            activeAccountIds = []
        finally:
            db.close()

        if activeAccountIds:
            futures = [executor.submit(processSilverBulletForAccount, accId) for accId in activeAccountIds]
            for f in futures:
                try:
                    f.result(timeout=120.0)
                except Exception as exFut:
                    logger.error(f"❌ [SILVERBULLET] Excepción en hilo de cuenta: {exFut}")

        time.sleep(6.0)


if __name__ == "__main__":
    main()
