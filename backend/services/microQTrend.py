"""
Microservicio Autónomo de Monitoreo, Análisis y Ejecución QTREND (microQTrend.py)
Estrategia: QTrend + SuperTrend Confluence (importada desde Sentinel/core/QTrend.py)

Mecánica Institucional:
  1. Canal SuperTrend (ATR Stop dinámico): calcula tendencia (+1 Alcista / -1 Bajista)
     y banda de trailing stop (stTrail) con periodo `supertrendPeriod` y multiplicador `supertrendMultiplier`.
  2. Indicador Q-Trend: EMAs rápida (`qtrendFast`) y lenta (`qtrendSlow`).
  3. Confluencia sincronizada:
     - LARGO: SuperTrend Alcista + EMA Rápida > EMA Lenta, con ambos cruces recientes (<= maxCrossAge velas).
     - CORTO: SuperTrend Bajista + EMA Rápida < EMA Lenta, con ambos cruces recientes (<= maxCrossAge velas).
  4. Filtros de calidad ATR (opcionales `usarFiltroAtr`):
     - Vela de disparo no sobre-extendida (`high - low <= 2.0 * ATR(14)`).
     - Distancia de SL controlada (`|entry - stTrail| <= 2.5 * ATR(14)`).
  5. Stop Loss exacto en la banda SuperTrend (`stTrail`), Take Profit por relación Riesgo:Beneficio (`minRr`),
     BreakEven automático al 50% hacia TP y Trailing Stop Loss opcional.
"""

import os
import sys
import time
import json
import logging
import threading as _threading
from datetime import datetime, timezone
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
logger = logging.getLogger("microQTrend")

STRATEGY_NAME = "QTREND"


def calculateSuperTrendSeries(df: pd.DataFrame, period: int = 10, multiplier: float = 3.0) -> Tuple[np.ndarray, np.ndarray]:
    """
    Replica exacta de Sentinel `technical.calculateAtrStop(df, period, multiplier)`:
    retorna (stTrend [+1/-1], stTrail [nivel de banda SuperTrend]).
    """
    close = df["close"].values.astype(float)
    high = df["high"].values.astype(float)
    low = df["low"].values.astype(float)

    n = len(close)
    if n == 0:
        return np.array([]), np.array([])

    effPeriod = max(2, min(int(period or 10), max(2, n - 1)))
    effMult = max(0.5, float(multiplier or 3.0))
    stAtr = ta.ATR(high, low, close, timeperiod=effPeriod)
    stAtrSeries = pd.Series(stAtr).ffill().bfill().fillna(max(float(np.mean(high - low)), 1e-5)).values

    upperBand = close + (effMult * stAtrSeries)
    lowerBand = close - (effMult * stAtrSeries)

    stTrend = np.ones(n, dtype=int)
    stTrail = np.zeros(n, dtype=float)

    currentSt = 1
    lastStTrail = float(lowerBand[0])
    stTrend[0] = 1
    stTrail[0] = lastStTrail

    for i in range(1, n):
        if currentSt == 1:
            if close[i] < lastStTrail:
                currentSt = -1
                lastStTrail = float(upperBand[i])
            else:
                lastStTrail = max(float(lowerBand[i]), lastStTrail)
        else:
            if close[i] > lastStTrail:
                currentSt = 1
                lastStTrail = float(lowerBand[i])
            else:
                lastStTrail = min(float(upperBand[i]), lastStTrail)
        stTrend[i] = currentSt
        stTrail[i] = lastStTrail

    return stTrend, stTrail


def _getPipMultiplier(symbol: str) -> float:
    cleanSym = (symbol or "").replace("/", "").strip().upper()
    if any(k in cleanSym for k in ["BTC", "ETH", "SOL", "LTC", "XRP", "NAS100", "US30", "SPX500", "GER40"]):
        return 1.0
    if "XAU" in cleanSym:
        return 10.0
    if "JPY" in cleanSym or any(k in cleanSym for k in [
        "XAG", "XTI", "XBR", "SPY", "APPLE", "QCOMM", "EWW",
        "NVIDIA", "GOOGLE", "AMAZON", "TESLA", "MSFT", "AMD"
    ]):
        return 100.0
    return 10000.0


def getAdaptiveConfigForQTrend(dbSession, symbol: str) -> Dict[str, Any]:
    defaultCfg = {
        "Temporalidad": "15min",
        "supertrendPeriod": 10,
        "supertrendMultiplier": 3.0,
        "qtrendFast": 11,
        "qtrendSlow": 26,
        "minRr": 1.5,
        "maxCrossAge": 3,
        "usarFiltroAtr": True,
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
            WHERE UPPER(strategy) = 'QTREND'
              AND UPPER(REPLACE(symbol, '/', '')) = :sym
            ORDER BY updatedAt DESC
            LIMIT 1
        """), {"sym": clean}).fetchone()

        if row and row[0]:
            params = json.loads(row[0]) if isinstance(row[0], str) else row[0]
            if isinstance(params, dict):
                defaultCfg["supertrendPeriod"] = int(params.get("supertrendPeriod", params.get("supertrend_period", 10)))
                defaultCfg["supertrendMultiplier"] = float(params.get("supertrendMultiplier", params.get("supertrend_multiplier", 3.0)))
                defaultCfg["qtrendFast"] = int(params.get("qtrendFast", params.get("qtrend_fast", 11)))
                defaultCfg["qtrendSlow"] = int(params.get("qtrendSlow", params.get("qtrend_slow", 26)))
                defaultCfg["minRr"] = float(params.get("minRr", params.get("min_rr", params.get("tpParam", 1.5))))
                defaultCfg["maxCrossAge"] = int(params.get("maxCrossAge", 3))
                defaultCfg["usarFiltroAtr"] = bool(params.get("usarFiltroAtr", True))
                defaultCfg["recommendation"] = str(params.get("recommendation", "RECOMENDADA" if row[1] else "NEUTRAL"))
                defaultCfg["winRate"] = float(params.get("winRate", 0.0))
                defaultCfg["profitFactor"] = float(params.get("profitFactor", 0.0))
    except Exception as e:
        logger.debug(f"No se encontró config adaptativa QTrend para {symbol}: {e}")
    return defaultCfg


def fetchQTrendCandlesHistory(
    symbol: str,
    timeframe: str = "15min",
    days: int = 60,
    limit: int = 3500
) -> pd.DataFrame:
    """Lee velas consolidadas exact-timeframe directamente desde MySQL candles."""
    from backend.services.microSniper import fetchSniperCandlesHistory
    return fetchSniperCandlesHistory(symbol=symbol, timeframe=timeframe, days=days, limitBars=limit)


def calculateQTrendAnalysis(
    df: pd.DataFrame,
    symbol: str,
    supertrendPeriod: int = 10,
    supertrendMultiplier: float = 3.0,
    qtrendFast: int = 11,
    qtrendSlow: int = 26,
    minRr: float = 1.5,
    maxCrossAge: int = 3,
    usarFiltroAtr: bool = True,
    usarBreakEven: bool = True,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0
) -> Dict[str, Any]:
    """
    Motor de análisis y backtesting fiel a Sentinel/core/QTrend.py.
    Retorna indicadores (emaFast, emaSlow, stTrail, stTrend), estado actual, señales, trades y métricas.
    """
    if df is None or df.empty or len(df) < 40:
        return {
            "currentState": None,
            "indicators": {},
            "signals": [],
            "trades": [],
            "metrics": {
                "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                "winRate": 0.0, "profitFactor": 0.0, "netProfit": 0.0,
                "maxDrawdownPct": 0.0, "totalPips": 0.0
            },
            "equityCurve": []
        }

    df = df.sort_index()
    localTz = pytz.timezone("America/Mexico_City")
    df_tz = df.copy()
    if df_tz.index.tz is None:
        df_tz.index = df_tz.index.tz_localize(localTz, ambiguous="infer", nonexistent="shift_forward")
    else:
        df_tz.index = df_tz.index.tz_convert(localTz)

    closeVals = df_tz["close"].values.astype(float)
    highVals = df_tz["high"].values.astype(float)
    lowVals = df_tz["low"].values.astype(float)
    n = len(closeVals)

    stPeriod = max(4, int(supertrendPeriod or 10))
    stMult = max(0.5, float(supertrendMultiplier or 3.0))
    qFast = max(3, int(qtrendFast or 11))
    qSlow = max(qFast + 2, int(qtrendSlow or 26))
    rrVal = max(0.8, float(minRr or 1.5))
    crossAgeLim = max(1, min(10, int(maxCrossAge or 3)))

    stTrend, stTrail = calculateSuperTrendSeries(df_tz, period=stPeriod, multiplier=stMult)
    emaFast = pd.Series(ta.EMA(closeVals, timeperiod=qFast)).ffill().bfill().values
    emaSlow = pd.Series(ta.EMA(closeVals, timeperiod=qSlow)).ffill().bfill().values
    atrArr = pd.Series(ta.ATR(highVals, lowVals, closeVals, timeperiod=14)).ffill().bfill().values

    pipMult = _getPipMultiplier(symbol)
    startIdx = max(stPeriod, qSlow, 16) + 2

    trades: List[Dict[str, Any]] = []
    signals: List[Dict[str, Any]] = []
    activeSim: Optional[Dict[str, Any]] = None

    for i in range(startIdx, n):
        ts = df_tz.index[i]
        cPx = float(closeVals[i])
        hPx = float(highVals[i])
        lPx = float(lowVals[i])

        # 1. Gestionar trade simulado activo
        if activeSim is not None:
            d = activeSim["direction"]
            ep = activeSim["entry"]
            tp = activeSim["tp"]
            curSl = activeSim["curSl"]
            slDist = activeSim["slDist"]
            beDone = activeSim["beDone"]
            beTrig = activeSim["beTrig"]

            closed = False
            exitPx = cPx
            exitReason = ""

            if d == "LARGO":
                if usarBreakEven and not beDone and hPx >= beTrig:
                    activeSim["beDone"] = True
                    activeSim["curSl"] = ep
                    curSl = ep
                if lPx <= curSl:
                    closed = True
                    exitPx = curSl
                    exitReason = "BREAKEVEN" if (activeSim["beDone"] and abs(curSl - ep) < 1e-8) else "STOP_LOSS"
                elif hPx >= tp:
                    closed = True
                    exitPx = tp
                    exitReason = "TAKE_PROFIT"
            else:
                if usarBreakEven and not beDone and lPx <= beTrig:
                    activeSim["beDone"] = True
                    activeSim["curSl"] = ep
                    curSl = ep
                if hPx >= curSl:
                    closed = True
                    exitPx = curSl
                    exitReason = "BREAKEVEN" if (activeSim["beDone"] and abs(curSl - ep) < 1e-8) else "STOP_LOSS"
                elif lPx <= tp:
                    closed = True
                    exitPx = tp
                    exitReason = "TAKE_PROFIT"

            if closed:
                rawPips = (exitPx - ep) * pipMult if d == "LARGO" else (ep - exitPx) * pipMult
                rMult = ((exitPx - ep) / slDist) if d == "LARGO" else ((ep - exitPx) / slDist)
                pnlUsd = round((initialCapital * (riskPct / 100.0)) * rMult, 2)

                trades.append({
                    "direction": d,
                    "entryDate": activeSim["entryTs"].strftime("%Y-%m-%d %H:%M"),
                    "exitDate": ts.strftime("%Y-%m-%d %H:%M"),
                    "entryPrice": round(ep, 5),
                    "exitPrice": round(exitPx, 5),
                    "stopLoss": round(activeSim["origSl"], 5),
                    "takeProfit": round(tp, 5),
                    "pips": round(rawPips, 1),
                    "rMultiple": round(rMult, 2),
                    "pnl": pnlUsd,
                    "exitReason": exitReason
                })
                # Actualizar última señal con datos de cierre
                if signals:
                    signals[-1]["exitReason"] = exitReason
                    signals[-1]["exitPrice"] = round(exitPx, 5)
                    signals[-1]["closeTime"] = ts.strftime("%Y-%m-%d %H:%M")
                    signals[-1]["closeTimeMs"] = int(ts.timestamp() * 1000)
                activeSim = None
            continue

        # 2. Detectar confluencia SuperTrend + Q-Trend EMAs (idéntico a Sentinel QTrend.py)
        from backend.core.market_hours import is_market_open_at
        if not is_market_open_at(symbol, ts):
            continue
        stBull = (stTrend[i] == 1)
        stBear = (stTrend[i] == -1)
        qtBull = (emaFast[i] > emaSlow[i])
        qtBear = (emaFast[i] < emaSlow[i])

        direction: Optional[str] = None

        if stBull and qtBull:
            stAge = -1
            qtAge = -1
            for age in range(0, crossAgeLim + 1):
                k = i - age
                if k > 0 and stTrend[k - 1] == -1 and stTrend[k] == 1:
                    stAge = age
                    break
            for age in range(0, crossAgeLim + 1):
                k = i - age
                if k > 0 and emaFast[k - 1] <= emaSlow[k - 1] and emaFast[k] > emaSlow[k]:
                    qtAge = age
                    break
            if 0 <= stAge <= crossAgeLim and 0 <= qtAge <= crossAgeLim:
                direction = "LARGO"

        elif stBear and qtBear:
            stAge = -1
            qtAge = -1
            for age in range(0, crossAgeLim + 1):
                k = i - age
                if k > 0 and stTrend[k - 1] == 1 and stTrend[k] == -1:
                    stAge = age
                    break
            for age in range(0, crossAgeLim + 1):
                k = i - age
                if k > 0 and emaFast[k - 1] >= emaSlow[k - 1] and emaFast[k] < emaSlow[k]:
                    qtAge = age
                    break
            if 0 <= stAge <= crossAgeLim and 0 <= qtAge <= crossAgeLim:
                direction = "CORTO"

        if not direction:
            continue

        slPx = float(stTrail[i])
        # Validar que el SL esté del lado correcto
        if direction == "LARGO" and slPx >= cPx:
            continue
        if direction == "CORTO" and slPx <= cPx:
            continue

        slDist = abs(cPx - slPx)
        if slDist <= 0:
            continue

        atrV = float(atrArr[i]) if not np.isnan(atrArr[i]) else 0.0
        if usarFiltroAtr and atrV > 0:
            if (hPx - lPx) > (2.0 * atrV):
                continue
            if slDist > (2.5 * atrV):
                continue

        tpPx = (cPx + rrVal * slDist) if direction == "LARGO" else (cPx - rrVal * slDist)
        beTrig = (cPx + (tpPx - cPx) * 0.50) if direction == "LARGO" else (cPx - (cPx - tpPx) * 0.50)

        signals.append({
            "datetime": ts.strftime("%Y-%m-%d %H:%M"),
            "timeMs": int(ts.timestamp() * 1000),
            "direction": direction,
            "entry": round(cPx, 5),
            "stopLoss": round(slPx, 5),
            "takeProfit": round(tpPx, 5),
            "rr": round(rrVal, 2),
            "exitReason": None,
            "exitPrice": None,
            "closeTime": None,
            "closeTimeMs": None
        })

        activeSim = {
            "direction": direction,
            "entry": cPx,
            "origSl": slPx,
            "curSl": slPx,
            "tp": tpPx,
            "slDist": slDist,
            "beDone": False,
            "beTrig": beTrig,
            "entryTs": ts
        }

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

    lastSt = int(stTrend[-1])
    lastEmaDiff = float(emaFast[-1] - emaSlow[-1])
    alignedBull = (lastSt == 1 and lastEmaDiff > 0)
    alignedBear = (lastSt == -1 and lastEmaDiff < 0)
    trendState = "ALCISTA CONFIRMADA" if alignedBull else ("BAJISTA CONFIRMADA" if alignedBear else "TRANSICIÓN / SIN CONFLUENCIA")

    currentState = {
        "trendState": trendState,
        "supertrendDir": "ALCISTA" if lastSt == 1 else "BAJISTA",
        "qtrendDir": "ALCISTA" if lastEmaDiff > 0 else "BAJISTA",
        "stTrail": round(float(stTrail[-1]), 5),
        "emaFast": round(float(emaFast[-1]), 5),
        "emaSlow": round(float(emaSlow[-1]), 5),
        "atr": round(float(atrArr[-1]), 5),
        "supertrendPeriod": stPeriod,
        "supertrendMultiplier": stMult,
        "qtrendFast": qFast,
        "qtrendSlow": qSlow,
        "minRr": rrVal
    }

    # Series recortadas a las últimas 360 velas para la gráfica
    tailN = min(360, n)
    offset = n - tailN
    indicators = {
        "emaFast": [round(float(x), 5) for x in emaFast[offset:]],
        "emaSlow": [round(float(x), 5) for x in emaSlow[offset:]],
        "stTrail": [round(float(x), 5) for x in stTrail[offset:]],
        "stTrend": [int(x) for x in stTrend[offset:]]
    }

    return {
        "currentState": currentState,
        "indicators": indicators,
        "signals": signals[-25:],
        "trades": trades,
        "metrics": {
            "totalTrades": totalTrades,
            "winningTrades": len(wins),
            "losingTrades": len(losses),
            "winRate": winRate,
            "profitFactor": profitFactor,
            "netProfit": netProfit,
            "maxDrawdownPct": round(maxDd, 2),
            "totalPips": totalPips
        },
        "equityCurve": equityCurve
    }


# ==============================================================================
# EVALUACIÓN EN TIEMPO REAL Y DAEMON MULTI-HILO POR CUENTA
# ==============================================================================

_lastQtLogTime: Dict[Tuple[int, str], float] = {}
_failedQtCooldown: Dict[Tuple[int, str], float] = {}
_qtCacheLock = _threading.Lock()
_qtCandlesCache: Dict[Tuple, Tuple[float, pd.DataFrame]] = {}
_qtSignalsCache: Dict[Tuple, Tuple[float, Dict[str, Any]]] = {}


def _shouldLogQt(idCuenta: int, symbol: str, intervalSec: float = 30.0) -> bool:
    key = (idCuenta, symbol)
    now = time.time()
    if now - _lastQtLogTime.get(key, 0.0) >= intervalSec:
        _lastQtLogTime[key] = now
        return True
    return False


def _getCachedQtCandles(symbol: str, timeframe: str, days: int = 15) -> pd.DataFrame:
    key = (symbol.upper(), timeframe.lower(), int(days))
    now = time.time()
    with _qtCacheLock:
        entry = _qtCandlesCache.get(key)
        if entry and (now - entry[0] < 20.0):
            return entry[1]
    df = fetchQTrendCandlesHistory(symbol, timeframe=timeframe, days=days)
    with _qtCacheLock:
        _qtCandlesCache[key] = (time.time(), df)
    return df


def _getCachedQtAnalysis(df: pd.DataFrame, symbol: str, timeframe: str, rec: Dict[str, Any]) -> Dict[str, Any]:
    lastTs = str(df.index[-1]) if (df is not None and not df.empty) else ""
    key = (
        symbol.upper(), timeframe.lower(),
        int(rec.get("supertrendPeriod") or 10), round(float(rec.get("supertrendMultiplier") or 3.0), 2),
        int(rec.get("qtrendFast") or 11), int(rec.get("qtrendSlow") or 26),
        round(float(rec.get("minRr") or 1.5), 2), int(rec.get("maxCrossAge") or 3),
        bool(rec.get("usarFiltroAtr", True)), bool(rec.get("usarBreakEven", True)), lastTs
    )
    now = time.time()
    with _qtCacheLock:
        entry = _qtSignalsCache.get(key)
        if entry and (now - entry[0] < 20.0):
            return entry[1]
    res = calculateQTrendAnalysis(
        df=df, symbol=symbol,
        supertrendPeriod=int(rec.get("supertrendPeriod") or 10),
        supertrendMultiplier=float(rec.get("supertrendMultiplier") or 3.0),
        qtrendFast=int(rec.get("qtrendFast") or 11),
        qtrendSlow=int(rec.get("qtrendSlow") or 26),
        minRr=float(rec.get("minRr") or 1.5),
        maxCrossAge=int(rec.get("maxCrossAge") or 3),
        usarFiltroAtr=bool(rec.get("usarFiltroAtr", True)),
        usarBreakEven=bool(rec.get("usarBreakEven", True))
    )
    with _qtCacheLock:
        if len(_qtSignalsCache) > 128:
            oldest = min(_qtSignalsCache.items(), key=lambda kv: kv[1][0])[0]
            _qtSignalsCache.pop(oldest, None)
        _qtSignalsCache[key] = (time.time(), res)
    return res


def evaluateSingleQTrend(dbSession, qtRecord: Dict[str, Any]) -> None:
    from backend.services.microSniper import (
        isMarketOpenForSymbol,
        isDividendShortRestricted
    )
    from backend.services.microCart import isWeekendClosingWindow

    idCuenta = int(qtRecord["idCuenta"])
    symbol = str(qtRecord["symbol"]).strip()
    timeframe = str(qtRecord.get("Temporalidad") or "15min").strip()
    operar = bool(qtRecord.get("operar", False))
    usarBreakEven = bool(qtRecord.get("usarBreakEven", True))
    usarTSL = bool(qtRecord.get("usarTSL", False))

    openTrades = dbSession.execute(text("""
        SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven, margin_used, ticketId, openTime
        FROM trades
        WHERE idCuenta = :idc
          AND UPPER(strategy) LIKE '%%QTREND%%'
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()

    if not openTrades and not operar:
        return

    isIntradayTf = str(timeframe or "").strip().lower() in ("1min", "5min", "15min", "30min", "1m", "5m", "15m", "30m")
    nowUtc = datetime.now(timezone.utc)
    from backend.services.holidayService import isHolidayEveClosingWindow
    isFridayPreCloseWindow = bool(openTrades and isIntradayTf and ((nowUtc.weekday() == 4 and nowUtc.hour == 21) or isHolidayEveClosingWindow()) and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession))
    if not isMarketOpenForSymbol(symbol) and not isFridayPreCloseWindow:
        if _shouldLogQt(idCuenta, symbol, 300.0):
            logger.info(f"⏸️ [QTREND] Mercado cerrado para {symbol}.")
        return

    df = _getCachedQtCandles(symbol, timeframe=timeframe, days=15)
    if df.empty or len(df) < 40:
        return

    currentPx = float(df["close"].iloc[-1])
    highVal = float(df["high"].iloc[-1])
    lowVal = float(df["low"].iloc[-1])
    lastCandleTs = df.index[-1]

    livePx = None
    if openTrades:
        firstTr = openTrades[0]
        direction = str(firstTr["direction"] or "LARGO").upper()
        isLong = "LARG" in direction or "BUY" in direction
        entryPx = float(firstTr["entryPrice"] or currentPx)
        slPx = float(firstTr["stopLoss"]) if firstTr.get("stopLoss") is not None else None
        tpPx = float(firstTr["takeProfit"]) if firstTr.get("takeProfit") is not None else None
        isBe = bool(firstTr.get("isBreakEven", 0))

        try:
            from backend.api.routes import get_live_price_from_mt5
            fetchedLive = get_live_price_from_mt5(symbol, direction=direction)
            if fetchedLive and fetchedLive > 0 and entryPx > 0 and 0.75 < (fetchedLive / entryPx) < 1.35:
                livePx = float(fetchedLive)
                currentPx = livePx
                highVal = max(highVal, livePx)
                lowVal = min(lowVal, livePx)
        except Exception:
            pass

        shouldClose = False
        exitReason = ""
        exitFillPx = currentPx

        if usarBreakEven and not isBe and tpPx and entryPx:
            beTrigger = entryPx + (tpPx - entryPx) * 0.50 if isLong else entryPx - (entryPx - tpPx) * 0.50
            if (highVal >= beTrigger) if isLong else (lowVal <= beTrigger):
                dbSession.execute(text("UPDATE trades SET isBreakEven = 1, stopLoss = :nsl WHERE idTrade = :idt"), {"nsl": entryPx, "idt": firstTr["idTrade"]})
                dbSession.commit()
                isBe = True
                slPx = entryPx

        if usarTSL and slPx and (isBe or not usarBreakEven):
            stPeriod = int(qtRecord.get("supertrendPeriod") or 10)
            stMult = float(qtRecord.get("supertrendMultiplier") or 3.0)
            _, stTrailArr = calculateSuperTrendSeries(df, period=stPeriod, multiplier=stMult)
            cand = float(stTrailArr[-1])
            if isLong and cand > slPx and (tpPx is None or cand < tpPx):
                dbSession.execute(text("UPDATE trades SET stopLoss = :nsl WHERE idTrade = :idt"), {"nsl": cand, "idt": firstTr["idTrade"]})
                dbSession.commit()
                slPx = cand
            elif (not isLong) and cand < slPx and (tpPx is None or cand > tpPx):
                dbSession.execute(text("UPDATE trades SET stopLoss = :nsl WHERE idTrade = :idt"), {"nsl": cand, "idt": firstTr["idTrade"]})
                dbSession.commit()
                slPx = cand

        if tpPx is not None and ((highVal >= tpPx) if isLong else (lowVal <= tpPx)):
            shouldClose = True
            exitReason = f"Take Profit Alcanzado (@ {tpPx:.5f})"
            exitFillPx = tpPx

        if not shouldClose and slPx is not None and ((lowVal <= slPx) if isLong else (highVal >= slPx)):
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

        # Cierre preventivo de viernes solo en temporalidades intradía (1h/4h/1d swing permanecen abiertas)
        if not shouldClose and isIntradayTf and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            shouldClose = True
            exitReason = "Cierre Preventivo Fin de Semana (Intradía)"
            exitFillPx = currentPx

        if shouldClose:
            logger.info(f"🎯 [QTREND] Cerrando #{firstTr['idTrade']} {symbol}: {exitReason}")
            for tr in openTrades:
                execute_single_asset_close(
                    dbSession=dbSession, idCuenta=idCuenta, tradeRow=dict(tr),
                    strategy=STRATEGY_NAME, exitPrice=exitFillPx,
                    closeReason=f"Cierre QTREND ({exitReason})"
                )
            _failedQtCooldown[(idCuenta, symbol)] = time.time() + 180.0
            if str(qtRecord.get("accionCierre") or "Continua").strip().lower() == "para":
                dbSession.execute(text("UPDATE userQTREND SET operar = 0 WHERE id = :qid"), {"qid": qtRecord["id"]})
                dbSession.commit()
        return

    # Evaluar nueva señal QTrend
    if operar:
        if isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            return
        from backend.services.holidayService import isHolidayEntryBlocked
        isHolBlocked, _ = isHolidayEntryBlocked()
        if isHolBlocked:
            return
        if time.time() < _failedQtCooldown.get((idCuenta, symbol), 0.0):
            return

        resAnalysis = _getCachedQtAnalysis(df, symbol, timeframe, qtRecord)
        signals = resAnalysis.get("signals", [])
        if not signals:
            if _shouldLogQt(idCuenta, symbol, 60.0):
                st = (resAnalysis.get("currentState") or {}).get("trendState", "Sin señal")
                logger.info(f"📈 [QTREND] Cuenta {idCuenta} | {symbol} ({timeframe}) | Px={currentPx:.5f} | {st}")
            return

        lastSig = signals[-1]
        if lastSig.get("exitReason"):
            return
        try:
            sigDt = pd.to_datetime(lastSig.get("datetime"))
            tfSecMap = {"5min": 600, "15min": 1800, "30min": 3600, "1h": 7200, "4h": 14400}
            maxAgeSec = tfSecMap.get(timeframe.lower(), 1800)
            if abs((datetime.now() - sigDt.to_pydatetime()).total_seconds()) > maxAgeSec:
                return
        except Exception:
            return

        directionStr = "LARGO" if lastSig.get("direction") == "LARGO" else "CORTO"
        isLong = (directionStr == "LARGO")
        entryPx = float(lastSig["entry"])
        slPrice = float(lastSig["stopLoss"])
        tpPrice = float(lastSig["takeProfit"])

        if not isLong:
            isDivRestr, _ = isDividendShortRestricted(dbSession, symbol)
            if isDivRestr:
                return

        rowAcc = dbSession.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc"), {"idc": idCuenta}).fetchone()
        cap = float(rowAcc[0] or 1000.0) if rowAcc else 1000.0
        riesgoPct = float(rowAcc[1] or 1.0) if rowAcc else 1.0
        multRiesgo = max(0.1, float(qtRecord.get("multiplicadorRiesgo") or 1.0))

        effectiveRiesgoPct = riesgoPct * multRiesgo
        allocationRate = (effectiveRiesgoPct / 100.0) if effectiveRiesgoPct >= 0.05 else effectiveRiesgoPct
        if allocationRate <= 0:
            allocationRate = 0.01

        canOperate, _, totalMargin, equity, minMarginRequired = check_account_margin_health(dbSession, idCuenta, cap)
        if not canOperate:
            return

        cleanSym = symbol.replace("/", "").upper()
        rowSym = dbSession.execute(text("SELECT min_lots, margen FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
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
        logger.info(f"📈 [QTREND] DISPARO {directionStr} en {symbol} ({timeframe}) | Px={entryPx:.5f} | SL={slPrice:.5f} | TP={tpPrice:.5f} | Units={units:g} | Cuenta #{idCuenta}")

        resEntry = execute_single_asset_entry(
            dbSession=dbSession, idCuenta=idCuenta, strategy=STRATEGY_NAME,
            setup=f"QTREND {timeframe.upper()}", symbol=symbol, direction=directionStr,
            timeframe=timeframe, size=units, price=entryPx, sl=slPrice, tp=tpPrice,
            margenPct=margenPct, comment=f"QTREND {directionStr} ({timeframe})",
            signalType="QTREND", candleDt=datetime.now()
        )
        if not resEntry.get("success"):
            _failedQtCooldown[(idCuenta, symbol)] = time.time() + 120.0
            logger.error(f"❌ [QTREND] Error ejecutando orden Cuenta #{idCuenta} {symbol}: {resEntry.get('error')}")


def processQTrendForAccount(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        try:
            from backend.services.genericStrategyRuntime import reconcile_broker_closed_trades
            reconcile_broker_closed_trades(db, idCuenta, "QTREND", logger)
        except Exception as exRec:
            logger.debug(f"[QTREND] Reconcile skip Cuenta #{idCuenta}: {exRec}")
        sql = text("""
            SELECT q.id, q.idUsuario, q.idCuenta, q.symbol, q.Temporalidad, q.periodo,
                   q.supertrendPeriod, q.supertrendMultiplier, q.qtrendFast, q.qtrendSlow,
                   q.minRr, q.maxCrossAge, q.usarFiltroAtr, q.operar, q.accionCierre,
                   q.tipoCierre, q.usarBreakEven, q.usarTSL, q.multiplicadorRiesgo
            FROM userQTREND q
            JOIN cuenta c ON q.idCuenta = c.idCuenta
            WHERE q.idCuenta = :idc AND (q.borrado = 0 OR q.borrado IS NULL) AND c.Activo = 1
              AND (q.operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = q.idCuenta
                    AND UPPER(t.strategy) LIKE '%%QTREND%%'
                    AND (t.symbol = q.symbol OR t.setup = q.symbol)
                    AND t.status = 'OPEN'
              ))
            ORDER BY q.operar DESC, q.id ASC
        """)
        records = db.execute(sql, {"idc": idCuenta}).mappings().fetchall()
        from backend.services.genericStrategyRuntime import sort_configs_by_entry_priority
        records = sort_configs_by_entry_priority(db, idCuenta, "QTREND", records)
        for rec in records:
            try:
                evaluateSingleQTrend(db, dict(rec))
            except Exception as exSingle:
                logger.error(f"❌ [QTREND] Error evaluando {rec.get('symbol')} (Cuenta {idCuenta}): {exSingle}", exc_info=True)
            time.sleep(0.3)
    except Exception as exAcc:
        logger.error(f"❌ [QTREND] Error procesando Cuenta #{idCuenta}: {exAcc}", exc_info=True)
    finally:
        db.close()


def main() -> None:
    import fcntl
    from concurrent.futures import ThreadPoolExecutor

    lock_file = open("/tmp/microQTrend.lock", "w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (IOError, BlockingIOError):
        print("⚠️ Ya existe una instancia de microQTrend en ejecución. Abortando.")
        sys.exit(0)

    logger.info("==========================================================")
    logger.info("🚀 Iniciando Microservicio QTREND (microQTrend.py)")
    logger.info("📈 Motor Confluencia: SuperTrend ATR Stop + Q-Trend EMAs")
    logger.info("==========================================================")

    executor = ThreadPoolExecutor(max_workers=10, thread_name_prefix="QTrendWorker")

    while True:
        db = SessionLocal()
        try:
            sqlAccounts = text("""
                SELECT DISTINCT q.idCuenta
                FROM userQTREND q
                JOIN cuenta c ON q.idCuenta = c.idCuenta
                WHERE (q.borrado = 0 OR q.borrado IS NULL) AND c.Activo = 1
                  AND (q.operar = 1 OR EXISTS (
                      SELECT 1 FROM trades t
                      WHERE t.idCuenta = q.idCuenta
                        AND UPPER(t.strategy) LIKE '%%QTREND%%'
                        AND (t.symbol = q.symbol OR t.setup = q.symbol)
                        AND t.status = 'OPEN'
                  ))
                ORDER BY q.idCuenta ASC
            """)
            activeAccountIds = [int(r[0]) for r in db.execute(sqlAccounts).fetchall()]
        except Exception as exMain:
            logger.error(f"❌ [QTREND] Error consultando cuentas activas: {exMain}", exc_info=True)
            activeAccountIds = []
        finally:
            db.close()

        if activeAccountIds:
            futures = [executor.submit(processQTrendForAccount, accId) for accId in activeAccountIds]
            for f in futures:
                try:
                    f.result(timeout=120.0)
                except Exception as exFut:
                    logger.error(f"❌ [QTREND] Excepción en hilo de cuenta: {exFut}")

        time.sleep(6.0)


if __name__ == "__main__":
    main()
