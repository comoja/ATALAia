"""
Microservicio Autónomo de Análisis, Monitoreo y Ejecución de BREAKOUT (microBreakout.py)
Estrategia: BREAKOUT (Ruptura de Rango de Apertura en Sesiones NY / Londres)

Reglas Institucionales:
  1. Identificación del Rango de Apertura:
     - Sesión Nueva York: Apertura oficial 08:30 NY (07:30 CDMX).
     - Sesión Londres: Apertura oficial 08:00 Londres / 03:00 NY (02:00 CDMX).
     - Duración del Rango: 15 min (por defecto) o 30 min.
     - Se extrae el Máximo (rangeHigh) y Mínimo (rangeLow) del rango de apertura.
  2. Ventana de Operación y Horario Límite ("definir un horario: para que despues de ese horario ya no entre"):
     - Monitorea velas M5 cerradas después de concluir el rango.
     - Si la hora actual de la vela supera la horaFin / hora límite (ej. 11:00 NY), NO se permite nueva entrada.
  3. Confirmación de Ruptura y Filtros de Seguridad:
     - Ruptura Alcista: Cierre de vela M5 > rangeHigh.
     - Ruptura Bajista: Cierre de vela M5 < rangeLow.
     - Filtro Macro EMA 200: En compras, precio >= EMA 200; en ventas, precio <= EMA 200.
     - Filtro de Calidad de Vela: Cuerpo de vela >= 60% del rango total (evita mechas o fakeouts).
     - Filtro Impulse MACD / Momentum: Confirmación direccional del histograma.
  4. Gestión de Riesgo (R:R) y Salidas:
     - Stop Loss estructural: Al extremo opuesto del rango de apertura.
     - Take Profit: Multiplicador R:R sobre la distancia de riesgo (mínimo 1:1, configurable a 1.5 o 2.0).
     - BreakEven adaptativo: Protege a 0 una vez alcanzado el 50%-75% del recorrido hacia TP.
  5. Zoom de Horario:
     - Proporciona coordenadas de tiempo (minTs, maxTs) para enfocar la gráfica en la ventana matutina.
"""

import os
import sys
import time
import math
import json
import logging
import asyncio
from datetime import datetime, time as dt_time, timedelta, timezone
from typing import List, Dict, Any, Optional, Tuple, Set

import numpy as np
import pandas as pd
import pytz
import talib as ta
from sqlalchemy import text

# Asegurar raíz de ATALAia en sys.path
rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from backend.core.pnl_calculator import calculate_unrealized_pnl, calculate_margin
from backend.services.microRatio import calculateSymbolNATR
from backend.services.trade_executor import (
    check_account_margin_health,
    check_projected_margin,
    execute_single_asset_entry,
    execute_single_asset_close,
    send_broker_order,
    get_account_broker
)
from Sentinel.analysis import technical
from Sentinel.core.models import Signal
from middleware.config import constants as config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [microBreakout] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("microBreakout")

STRATEGY_NAME = "BREAKOUT"


def fetchBreakoutCandlesHistory(
    symbol: str,
    timeframe: str = "5min",
    days: int = 60,
    limit: int = 2500
) -> pd.DataFrame:
    """
    Obtiene historial de velas en temporalidad intradiaria (5min por defecto)
    desde la tabla candles unificada con velas recientes de 1min hasta el instante actual.
    """
    from backend.services.microSniper import fetchSniperCandlesHistory
    return fetchSniperCandlesHistory(symbol=symbol, timeframe=timeframe, days=days, limitBars=limit)


def getAdaptiveConfigForBreakout(db, symbol: str) -> Dict[str, Any]:
    """
    Obtiene la calibración adaptativa para BREAKOUT desde symbolstrategyconfig o defaults.
    """
    cleanSym = (symbol or "").replace("/", "").strip().upper()
    defaultCfg = {
        "sesion": "NY",
        "horaInicio": "09:30",
        "duracionRangoMin": 15,
        "horaFin": "12:00",
        "minRr": 2.0,
        "maxRr": 2.0,
        "usarEma200": False,
        "usarImpulseMacd": False,
        "cuerpoVelaMin": 0.50,
        "usarBreakEven": True,
        "usarTSL": False,
        "multiplicadorRiesgo": 1.0
    }
    try:
        sql = text("""
            SELECT parametersJson
            FROM symbolstrategyconfig
            WHERE strategy IN ('BreakoutNY', 'BREAKOUT')
              AND UPPER(REPLACE(symbol, '/', '')) = :sym
            LIMIT 1
        """)
        row = db.execute(sql, {"sym": cleanSym}).fetchone()
        if row and row[0]:
            params = json.loads(row[0]) if isinstance(row[0], str) else row[0]
            if "sesion" in params and params["sesion"]:
                defaultCfg["sesion"] = str(params["sesion"]).strip().upper()
            if "range_duration" in params:
                defaultCfg["duracionRangoMin"] = int(params["range_duration"])
            if "min_rr" in params:
                defaultCfg["minRr"] = float(params["min_rr"])
            if "start_hour" in params:
                h = int(params["start_hour"])
                m = int(params.get("start_minute", 30))
                defaultCfg["horaInicio"] = f"{h:02d}:{m:02d}"
            if "cutoff_hour" in params and params["cutoff_hour"]:
                defaultCfg["horaFin"] = str(params["cutoff_hour"]).strip()
            elif "trading_window" in params:
                # Si trading_window está en minutos desde rangeEnd
                twMin = int(params["trading_window"])
                hIni, mIni = map(int, defaultCfg["horaInicio"].split(":"))
                dur = defaultCfg["duracionRangoMin"]
                totMin = hIni * 60 + mIni + dur + twMin
                hFin = min(23, totMin // 60)
                mFin = totMin % 60
                defaultCfg["horaFin"] = f"{hFin:02d}:{mFin:02d}"
    except Exception as e:
        logger.warn(f"No se pudo cargar config de symbolstrategyconfig para {symbol}: {e}")

    return defaultCfg


BREAKOUT_DIRECTIONAL_TSL_ASSETS = {
    "XAUUSD", "NAS100", "BTCUSD", "US30", "XAGUSD", "XTIUSD", "XBRUSD", "ETHEREUM", "ETHUSD"
}
BREAKOUT_TSL_TP_TRIGGER_PCT = 0.60   # Activa TSL automático al alcanzar >= 60% del avance hacia TP
BREAKOUT_TSL_MIN_LOCK_PCT = 0.35     # Al activarse TSL, asegura mínimo 35% del recorrido hacia TP


def is_directional_tsl_asset(symbol: str) -> bool:
    clean = str(symbol or "").upper().replace("/", "").replace("_", "").replace("-", "").strip()
    return clean in BREAKOUT_DIRECTIONAL_TSL_ASSETS


def calculateBreakoutRangeAndSignals(
    df: pd.DataFrame,
    symbol: str,
    sesion: str = "NY",
    horaInicio: str = "09:30",
    duracionRangoMin: int = 15,
    horaFin: str = "12:00",
    minRr: float = 1.0,
    usarEma200: bool = True,
    usarImpulseMacd: bool = True,
    cuerpoVelaMin: float = 0.60,
    modoEntrada: str = "OB_RETEST",
    usarTSL: bool = False,
    usarBreakEven: bool = True,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
) -> Dict[str, Any]:
    """
    Calcula los rangos de apertura matutina (NY o Londres), detecta rupturas
    válidas respetando la hora límite ('horaFin'), aplica filtros y simula resultados.
    
    Retorna:
      - currentRange: rango actual o más reciente (rangeHigh, rangeLow, rangeStart, rangeEnd, cutoffTime, status)
      - sessionZoom: coordenadas de inicio y fin (minTs, maxTs) para hacer zoom en la gráfica
      - signals: lista de señales detectadas
      - trades: lista de operaciones históricas simuladas
      - metrics: métricas de rendimiento (winRate, profitFactor, netPnl, etc.)
    """
    if df.empty or len(df) < 20:
        return {
            "currentRange": None,
            "sessionZoom": None,
            "signals": [],
            "trades": [],
            "metrics": {}
        }

    # Asegurar orden cronológico
    df = df.sort_index()

    # Zona horaria de referencia: la base de datos y la gráfica operan en America/Mexico_City.
    # El usuario configura horaInicio y horaFin en el horario nativo de la sesión seleccionada (NY o LDN).
    # Se realiza el traslado automático a America/Mexico_City para sincronizar exactamente con las velas intradiarias.
    localTz = pytz.timezone("America/Mexico_City")

    sessionUpper = str(sesion or "NY").upper().strip()
    if any(k in sessionUpper for k in ["LON", "LDN"]):
        sessionTz = pytz.timezone("Europe/London")
    else:
        sessionTz = pytz.timezone("America/New_York")

    # Localizar / convertir index si es naive (las velas en BD están en America/Mexico_City)
    if df.index.tz is None:
        df_tz = df.copy()
        df_tz.index = df_tz.index.tz_localize(localTz)
    else:
        df_tz = df.copy()
        df_tz.index = df_tz.index.tz_convert(localTz)

    # Indicadores técnicos en toda la serie
    closeVals = df_tz["close"].values
    highVals = df_tz["high"].values
    lowVals = df_tz["low"].values
    openVals = df_tz["open"].values

    ema200 = ta.EMA(closeVals, timeperiod=200) if len(closeVals) >= 200 else np.full_like(closeVals, np.nan)
    macd, macdsignal, macdhist = ta.MACD(closeVals, fastperiod=12, slowperiod=26, signalperiod=9) if len(closeVals) >= 35 else (np.zeros_like(closeVals), np.zeros_like(closeVals), np.zeros_like(closeVals))

    # Parsear horaInicio y horaFin (formato HH:MM)
    defaultHIni, defaultMIni = (8, 0) if any(k in sessionUpper for k in ["LON", "LDN"]) else (9, 30)
    defaultHFin, defaultMFin = (11, 30) if any(k in sessionUpper for k in ["LON", "LDN"]) else (12, 0)

    from urllib.parse import unquote as _unquote
    try:
        rawIni = _unquote(_unquote(str(horaInicio or f"{defaultHIni:02d}:{defaultMIni:02d}"))).strip()
        hIni, mIni = map(int, rawIni.split(":"))
    except Exception:
        hIni, mIni = defaultHIni, defaultMIni

    try:
        rawFin = _unquote(_unquote(str(horaFin or f"{defaultHFin:02d}:{defaultMFin:02d}"))).strip()
        hFin, mFin = map(int, rawFin.split(":"))
    except Exception:
        hFin, mFin = defaultHFin, defaultMFin

    durRange = max(5, int(duracionRangoMin or 15))

    # Multiplicador de pip / punto por clase de activo
    cleanSym = (symbol or "").replace("/", "").strip().upper()
    isJpy = "JPY" in cleanSym
    isCrypto = any(k in cleanSym for k in ["BTC", "ETH", "SOL", "LTC", "XRP"])
    isIndex = any(k in cleanSym for k in ["NAS100", "US30", "SPX500", "GER40"])
    isGold = "XAU" in cleanSym
    isOilSilverStock = any(k in cleanSym for k in ["XAG", "XTI", "XBR", "SPY", "APPLE", "QCOMM", "EWW", "NVIDIA", "GOOGLE", "AMAZON", "TESLA", "MSFT", "AMD"])
    if isCrypto or isIndex:
        pipMult = 1.0
    elif isGold:
        pipMult = 10.0
    elif isJpy or isOilSilverStock:
        pipMult = 100.0
    else:
        pipMult = 10000.0

    # Agrupar por días en la zona de referencia
    df_tz["session_date"] = df_tz.index.date
    uniqueDays = df_tz["session_date"].unique()

    trades: List[Dict[str, Any]] = []
    signals: List[Dict[str, Any]] = []

    lastRangeInfo: Optional[Dict[str, Any]] = None
    lastZoomBounds: Optional[Dict[str, Any]] = None

    for day in uniqueDays:
        df_day = df_tz[df_tz["session_date"] == day]
        if len(df_day) < 3:
            continue

        # Fechas límite del rango de apertura localizadas en la zona nativa de la sesión
        # y trasladadas a la zona horaria local de las velas (America/Mexico_City)
        startNative = sessionTz.localize(datetime.combine(day, dt_time(hIni, mIni)))
        startTs = startNative.astimezone(localTz)
        endRangeTs = startTs + timedelta(minutes=durRange)

        cutoffNative = sessionTz.localize(datetime.combine(day, dt_time(hFin, mFin)))
        cutoffTs = cutoffNative.astimezone(localTz)

        # Zoom bounds: desde 45 min antes de la apertura hasta 60 min después del cutoff
        zoomStart = startTs - timedelta(minutes=45)
        zoomEnd = cutoffTs + timedelta(minutes=60)

        # Velas dentro del rango de apertura [startTs, endRangeTs)
        df_range = df_day[(df_day.index >= startTs) & (df_day.index < endRangeTs)]
        if df_range.empty:
            continue

        # Garantizar Máx/Mín real con mechas (high/low) de TODAS las velas del rango (incluyendo la última)
        rangeHigh = float(df_range[["high", "open", "close"]].max().max())
        rangeLow = float(df_range[["low", "open", "close"]].min().min())
        lastRangeCandleTs = df_range.index[-1]
        rangeSize = rangeHigh - rangeLow
        if rangeSize <= 0:
            continue

        # Guardar como último rango evaluado
        statusRange = "RANGO DEFINIDO"
        nowInRef = datetime.now(localTz)
        if day == nowInRef.date():
            if nowInRef < endRangeTs:
                statusRange = "FORMANDO RANGO DE APERTURA"
            elif nowInRef <= cutoffTs:
                statusRange = "RANGO ACTIVO - ESPERANDO RUPTURA"
            else:
                statusRange = "SESIÓN CONCLUIDA (HORA LÍMITE ALCANZADA)"

        lastRangeInfo = {
            "session": sesion.upper(),
            "timeZone": "America/Mexico_City",
            "sessionDate": str(day),
            "rangeStart": startTs.isoformat(),
            "rangeEnd": endRangeTs.isoformat(),
            "cutoffTime": cutoffTs.isoformat(),
            "rangeStartMs": int(startTs.timestamp() * 1000),
            "rangeEndMs": int(endRangeTs.timestamp() * 1000),
            "lastRangeCandleMs": int(lastRangeCandleTs.timestamp() * 1000),
            "cutoffTimeMs": int(cutoffTs.timestamp() * 1000),
            "rangeHigh": round(rangeHigh, 5),
            "rangeLow": round(rangeLow, 5),
            "rangeSizePips": round(rangeSize * pipMult, 1),
            "minRr": float(minRr or 2.0),
            "status": statusRange
        }

        # Guardar zoom bounds para la sesión más reciente
        lastZoomBounds = {
            "zoomStart": zoomStart.isoformat(),
            "zoomEnd": zoomEnd.isoformat(),
            "startTsMs": int(zoomStart.timestamp() * 1000),
            "endTsMs": int(zoomEnd.timestamp() * 1000)
        }

        # Velas en la ventana operativa (después de cerrar el rango y ANTES de horaFin)
        df_window = df_day[(df_day.index >= endRangeTs) & (df_day.index <= cutoffTs)]
        if df_window.empty:
            continue

        # =====================================================================
        # ESTRATEGIA VIDEO (El Sensei Trading · "1 trade al día = 1%"):
        # 1. Rango de 15m a las 9:30 NY (08:30 CDMX): marcar High y Low reales (mechas).
        # 2. Esperar el cierre de la siguiente vela de 15m (o posterior en ventana):
        #    - Si cierra por encima de rangeHigh -> buscar COMPRA (LARGO).
        #    - Si cierra por debajo de rangeLow  -> buscar VENTA (CORTO).
        # 3. Bajar a 5m y buscar el Order Block (última vela contraria) más cercano
        #    que se encuentre DENTRO de la zona [startTs, breakoutConfirmTs).
        # 4. Esperar que el precio regrese (Retest) al Order Block para entrar.
        # 5. Stop Loss detrás del Order Block y Take Profit R:R 1:2 (máx. 1 trade/día).
        # =====================================================================
        breakoutDir: Optional[str] = None
        breakoutCandleTs = None
        breakoutConfirmTs = None
        obCandleTs = None
        obHigh: Optional[float] = None
        obLow: Optional[float] = None

        confirmStepMin = 15
        blockStart = endRangeTs
        while blockStart < cutoffTs:
            blockEnd = blockStart + timedelta(minutes=confirmStepMin)
            df_block = df_day[(df_day.index >= blockStart) & (df_day.index < blockEnd)]
            if df_block.empty:
                blockStart = blockEnd
                continue

            # Verificar que la vela de 15m realmente ya cerró (no evaluar una vela de 15m a medias en vivo)
            lastBarInBlock = df_block.index[-1]
            hasNextBarAfterBlock = not df_day[df_day.index >= blockEnd].empty
            isBlockClosed = hasNextBarAfterBlock or (nowInRef >= blockEnd)
            if not isBlockClosed:
                break

            c15Close = float(df_block["close"].iloc[-1])
            locPos = df_tz.index.get_loc(lastBarInBlock)
            curEma = ema200[locPos] if not np.isnan(ema200[locPos]) else None
            curMacdHist = macdhist[locPos] if not np.isnan(macdhist[locPos]) else 0.0

            # Ruptura Alcista confirmada al cierre de la vela de 15m (> rangeHigh)
            if c15Close > rangeHigh:
                if usarEma200 and curEma is not None and c15Close < curEma:
                    blockStart = blockEnd
                    continue
                if usarImpulseMacd and curMacdHist < 0:
                    blockStart = blockEnd
                    continue

                breakoutDir = "LARGO"
                breakoutCandleTs = lastBarInBlock
                breakoutConfirmTs = blockEnd

                # Order Block (5m): última vela bajista (close < open) más cercana DENTRO de la zona
                zoneCandles = df_day[(df_day.index >= startTs) & (df_day.index < blockEnd)]
                bearishAll = zoneCandles[zoneCandles["close"] < zoneCandles["open"]]
                # Priorizar velas bajistas que estén dentro / tocando la zona del rango (low <= rangeHigh)
                bearishInZone = bearishAll[bearishAll["low"] <= rangeHigh]
                obPool = bearishInZone if not bearishInZone.empty else bearishAll

                if not obPool.empty:
                    obCandle = obPool.iloc[-1]
                    obHigh = float(obCandle["high"])
                    obLow = float(obCandle["low"])
                    obCandleTs = obCandle.name
                else:
                    obHigh = rangeHigh
                    obLow = rangeHigh - (rangeSize * 0.25)
                    obCandleTs = lastRangeCandleTs

                if obLow >= obHigh:
                    obLow = obHigh - max(rangeSize * 0.15, 1e-5)
                break

            # Ruptura Bajista confirmada al cierre de la vela de 15m (< rangeLow)
            elif c15Close < rangeLow:
                if usarEma200 and curEma is not None and c15Close > curEma:
                    blockStart = blockEnd
                    continue
                if usarImpulseMacd and curMacdHist > 0:
                    blockStart = blockEnd
                    continue

                breakoutDir = "CORTO"
                breakoutCandleTs = lastBarInBlock
                breakoutConfirmTs = blockEnd

                # Order Block (5m): última vela alcista (close > open) más cercana DENTRO de la zona
                zoneCandles = df_day[(df_day.index >= startTs) & (df_day.index < blockEnd)]
                bullishAll = zoneCandles[zoneCandles["close"] > zoneCandles["open"]]
                # Priorizar velas alcistas que estén dentro / tocando la zona del rango (high >= rangeLow)
                bullishInZone = bullishAll[bullishAll["high"] >= rangeLow]
                obPool = bullishInZone if not bullishInZone.empty else bullishAll

                if not obPool.empty:
                    obCandle = obPool.iloc[-1]
                    obHigh = float(obCandle["high"])
                    obLow = float(obCandle["low"])
                    obCandleTs = obCandle.name
                else:
                    obLow = rangeLow
                    obHigh = rangeLow + (rangeSize * 0.25)
                    obCandleTs = lastRangeCandleTs

                if obHigh <= obLow:
                    obHigh = obLow + max(rangeSize * 0.15, 1e-5)
                break

            blockStart = blockEnd

        if not breakoutDir or breakoutCandleTs is None or breakoutConfirmTs is None or obHigh is None or obLow is None:
            continue

        # Registrar Order Block en la info del rango para la sesión activa
        if lastRangeInfo:
            obCandleVal = obCandleTs if obCandleTs is not None else breakoutCandleTs
            lastRangeInfo["orderBlock"] = {
                "high": round(obHigh, 5),
                "low": round(obLow, 5),
                "direction": breakoutDir,
                "candleTime": obCandleVal.isoformat(),
                "candleTimeMs": int(obCandleVal.timestamp() * 1000),
                "breakoutTime": breakoutConfirmTs.isoformat(),
                "breakoutTimeMs": int(breakoutConfirmTs.timestamp() * 1000),
                "status": "ESPERANDO_RETEST"
            }

        # 2. Ejecutar entrada según modoEntrada:
        #    - OB_RETEST (Sensei): espera pullback al Order Block (5m), SL detrás del OB
        #    - RANGE_RETEST: espera pullback al borde roto del rango (rangeHigh/rangeLow), SL al extremo opuesto del rango
        #    - DIRECTA: entra al cierre de la vela de 15m que confirmó la ruptura (captura días de impulso vertical), SL detrás del OB
        modo = str(modoEntrada or "OB_RETEST").strip().upper()
        if modo not in ("OB_RETEST", "RANGE_RETEST", "DIRECTA"):
            modo = "OB_RETEST"

        df_retest_window = df_day[(df_day.index >= breakoutConfirmTs) & (df_day.index <= cutoffTs)]
        tradeExecuted = False
        entryPx = 0.0
        slPx = 0.0
        tpPx = 0.0
        entryTs = None

        minSlBuf = 10.0 if isCrypto else (1.0 if isIndex else (0.20 if isGold else (0.02 if isOilSilverStock else (0.003 if isJpy else 0.00005))))
        slBuffer = max(rangeSize * 0.05, minSlBuf)

        from backend.core.market_hours import is_market_open_at
        if modo == "DIRECTA":
            if is_market_open_at(symbol, breakoutCandleTs):
                cBreakPx = float(df_day.loc[breakoutCandleTs, "close"])
                if breakoutDir == "LARGO":
                    entryPx = cBreakPx
                    slPx = min(obLow, rangeHigh) - slBuffer
                    riskDist = entryPx - slPx
                    if riskDist > 0:
                        tpPx = entryPx + (float(minRr or 2.0) * riskDist)
                        entryTs = breakoutCandleTs
                        tradeExecuted = True
                else:
                    entryPx = cBreakPx
                    slPx = max(obHigh, rangeLow) + slBuffer
                    riskDist = slPx - entryPx
                    if riskDist > 0:
                        tpPx = entryPx - (float(minRr or 2.0) * riskDist)
                        entryTs = breakoutCandleTs
                        tradeExecuted = True
        else:
            for rIdx, rRow in df_retest_window.iterrows():
                if not is_market_open_at(symbol, rIdx):
                    continue
                rH = float(rRow["high"])
                rL = float(rRow["low"])

                if modo == "RANGE_RETEST":
                    if breakoutDir == "LARGO":
                        if rL <= rangeHigh:
                            entryPx = rangeHigh
                            slPx = rangeLow - slBuffer
                            riskDist = entryPx - slPx
                            if riskDist <= 0:
                                continue
                            tpPx = entryPx + (float(minRr or 2.0) * riskDist)
                            entryTs = rIdx
                            tradeExecuted = True
                            break
                    else:  # CORTO
                        if rH >= rangeLow:
                            entryPx = rangeLow
                            slPx = rangeHigh + slBuffer
                            riskDist = slPx - entryPx
                            if riskDist <= 0:
                                continue
                            tpPx = entryPx - (float(minRr or 2.0) * riskDist)
                            entryTs = rIdx
                            tradeExecuted = True
                            break
                else:  # OB_RETEST (Sensei)
                    if breakoutDir == "LARGO":
                        # Retest: el precio retrocede y toca la zona superior del Order Block
                        if rL <= obHigh:
                            entryPx = obHigh
                            slPx = obLow - slBuffer
                            riskDist = entryPx - slPx
                            if riskDist <= 0:
                                continue
                            tpPx = entryPx + (float(minRr or 2.0) * riskDist)
                            entryTs = rIdx
                            tradeExecuted = True
                            break
                    else:  # CORTO
                        # Retest: el precio retrocede y toca la zona inferior del Order Block
                        if rH >= obLow:
                            entryPx = obLow
                            slPx = obHigh + slBuffer
                            riskDist = slPx - entryPx
                            if riskDist <= 0:
                                continue
                            tpPx = entryPx - (float(minRr or 2.0) * riskDist)
                            entryTs = rIdx
                            tradeExecuted = True
                            break

        if not tradeExecuted or entryTs is None:
            # Si el día actual tuvo ruptura pero aún no retestea, se refleja en el estado del rango
            if lastRangeInfo and day == nowInRef.date():
                lblModo = "BORDE DEL RANGO (5m)" if modo == "RANGE_RETEST" else "ORDER BLOCK (5m)"
                lastRangeInfo["status"] = f"RUPTURA {breakoutDir} CONFIRMADA - ESPERANDO RETEST EN {lblModo}"
            continue

        # Ruptura y Retest completados con éxito -> Señal de entrada
        riskDist = abs(entryPx - slPx)
        sigObj = {
            "datetime": entryTs.isoformat(),
            "symbol": symbol,
            "direction": breakoutDir,
            "entry": round(entryPx, 5),
            "stopLoss": round(slPx, 5),
            "takeProfit": round(tpPx, 5),
            "rangeHigh": round(rangeHigh, 5),
            "rangeLow": round(rangeLow, 5),
            "orderBlockHigh": round(obHigh, 5),
            "orderBlockLow": round(obLow, 5),
            "riskPips": round(riskDist * pipMult, 1)
        }
        signals.append(sigObj)

        if lastRangeInfo and day == nowInRef.date():
            lastRangeInfo["status"] = f"OPERACIÓN {breakoutDir} EN VIVO (RETEST CONFIRMADO)"
            if "orderBlock" in lastRangeInfo and lastRangeInfo["orderBlock"]:
                lastRangeInfo["orderBlock"]["retestTime"] = entryTs.isoformat()
                lastRangeInfo["orderBlock"]["retestTimeMs"] = int(entryTs.timestamp() * 1000)
                lastRangeInfo["orderBlock"]["status"] = "RETEST_CONFIRMADO"

        # 3. Simular desenlace del trade vela a vela durante el resto del día (1 trade al día)
        df_after = df_day[df_day.index > entryTs]
        isClosed = False
        exitPx = entryPx
        exitReason = "CIERRE_SESION"
        exitTs = entryTs
        simSl = slPx
        simBe = False
        simBestHigh = entryPx
        simBestLow = entryPx
        tpSpan = abs(tpPx - entryPx)
        effectiveTsl = bool(usarTSL) or is_directional_tsl_asset(symbol)
        atrDay = float((df_day["high"] - df_day["low"]).tail(14).mean()) if len(df_day) >= 5 else max(riskDist * 0.5, 1e-5)

        for aIdx, aRow in df_after.iterrows():
            aHigh = float(aRow["high"])
            aLow = float(aRow["low"])
            exitTs = aIdx

            if breakoutDir == "LARGO":
                if aLow <= simSl:
                    exitPx = simSl
                    exitReason = "TRAILING_STOP" if (simSl > entryPx) else ("BREAK_EVEN" if simBe else "STOP_LOSS")
                    isClosed = True
                    break
                if aHigh >= tpPx:
                    exitPx = tpPx
                    exitReason = "TAKE_PROFIT"
                    isClosed = True
                    break
                if aHigh > simBestHigh:
                    simBestHigh = aHigh
                if tpSpan > 0:
                    prog = (simBestHigh - entryPx) / tpSpan
                    if usarBreakEven and not simBe and prog >= 0.55 and (simBestHigh - entryPx) >= abs(entryPx - simSl) * 0.85:
                        simSl = max(simSl, entryPx)
                        simBe = True
                    if effectiveTsl and prog >= BREAKOUT_TSL_TP_TRIGGER_PCT:
                        minLock = entryPx + tpSpan * BREAKOUT_TSL_MIN_LOCK_PCT
                        candSl = min(max(simBestHigh - atrDay * 1.5, minLock), tpPx)
                        if candSl > simSl:
                            simSl = candSl
            else:  # CORTO
                if aHigh >= simSl:
                    exitPx = simSl
                    exitReason = "TRAILING_STOP" if (simSl < entryPx) else ("BREAK_EVEN" if simBe else "STOP_LOSS")
                    isClosed = True
                    break
                if aLow <= tpPx:
                    exitPx = tpPx
                    exitReason = "TAKE_PROFIT"
                    isClosed = True
                    break
                if aLow < simBestLow:
                    simBestLow = aLow
                if tpSpan > 0:
                    prog = (entryPx - simBestLow) / tpSpan
                    if usarBreakEven and not simBe and prog >= 0.55 and (entryPx - simBestLow) >= abs(entryPx - simSl) * 0.85:
                        simSl = min(simSl, entryPx)
                        simBe = True
                    if effectiveTsl and prog >= BREAKOUT_TSL_TP_TRIGGER_PCT:
                        minLock = entryPx - tpSpan * BREAKOUT_TSL_MIN_LOCK_PCT
                        candSl = max(min(simBestLow + atrDay * 1.5, minLock), tpPx)
                        if candSl < simSl:
                            simSl = candSl

        if not isClosed and not df_after.empty:
            exitPx = float(df_after.iloc[-1]["close"])
            exitTs = df_after.index[-1]
            exitReason = "CIERRE_DIA"

        pnlPips = (exitPx - entryPx) * pipMult if breakoutDir == "LARGO" else (entryPx - exitPx) * pipMult
        isWin = pnlPips > 0

        # Actualizar metadatos de cierre en la señal
        sigObj["closeTime"] = exitTs.isoformat()
        sigObj["closeTimeMs"] = int(exitTs.timestamp() * 1000)
        sigObj["exitPrice"] = round(exitPx, 5)
        sigObj["exitReason"] = exitReason
        sigObj["isClosed"] = isClosed

        if lastRangeInfo and day == nowInRef.date():
            lastRangeInfo["tradeCloseTimeMs"] = int(exitTs.timestamp() * 1000)
            lastRangeInfo["exitReason"] = exitReason
            lastRangeInfo["isClosed"] = isClosed
            if "orderBlock" in lastRangeInfo and lastRangeInfo["orderBlock"]:
                lastRangeInfo["orderBlock"]["closeTime"] = exitTs.isoformat()
                lastRangeInfo["orderBlock"]["closeTimeMs"] = int(exitTs.timestamp() * 1000)
                lastRangeInfo["orderBlock"]["exitPrice"] = round(exitPx, 5)
                lastRangeInfo["orderBlock"]["exitReason"] = exitReason
                lastRangeInfo["orderBlock"]["isClosed"] = isClosed
                lastRangeInfo["orderBlock"]["status"] = f"CONCLUIDO ({exitReason})"
            if isClosed:
                lastRangeInfo["status"] = f"OPERACIÓN {breakoutDir} CONCLUIDA ({exitReason})"
            else:
                lastRangeInfo["status"] = f"OPERACIÓN {breakoutDir} EN VIVO (EN PROGRESO)"

        trades.append({
            "openTime": entryTs.strftime("%Y-%m-%d %H:%M:%S"),
            "closeTime": exitTs.strftime("%Y-%m-%d %H:%M:%S"),
            "symbol": symbol,
            "direction": breakoutDir,
            "entryPrice": round(entryPx, 5),
            "exitPrice": round(exitPx, 5),
            "stopLoss": round(slPx, 5),
            "takeProfit": round(tpPx, 5),
            "pnlPips": round(pnlPips, 1),
            "riskPips": round(riskDist * pipMult, 2),
            "isWin": isWin,
            "exitReason": exitReason
        })

    # Calcular Métricas del Backtest con base en el Capital real de la cuenta
    baseCap = float(initialCapital) if (initialCapital and float(initialCapital) > 0) else 1000.0
    riskMoney = max(1.0, baseCap * (float(riskPct or 1.0) / 100.0))

    totalTrades = len(trades)
    winningTrades = sum(1 for t in trades if t["isWin"])
    losingTrades = totalTrades - winningTrades
    winRate = (winningTrades / totalTrades * 100.0) if totalTrades > 0 else 0.0

    # Curva de Equity acumulada y PnL ($) real por trade
    equityCurve = []
    runningBalance = baseCap
    peakBalance = baseCap
    minBalance = baseCap
    maxDrawdownPct = 0.0
    maxDrawdownUsd = 0.0
    grossWinUsd = 0.0
    grossLossUsd = 0.0
    operatedDates = set()

    equityCurve.append({"time": "Inicio", "balance": round(runningBalance, 2)})
    for t in trades:
        rPips = float(t.get("riskPips") or 0.0)
        pPips = float(t.get("pnlPips") or 0.0)
        if rPips > 1e-6:
            rMult = max(-1.5, min(pPips / rPips, 10.0))
            tradeDollarPnl = round(riskMoney * rMult, 2)
        else:
            tradeDollarPnl = round(pPips * 1.5, 2)
        t["pnl"] = tradeDollarPnl
        if tradeDollarPnl > 0:
            grossWinUsd += tradeDollarPnl
        elif tradeDollarPnl < 0:
            grossLossUsd += abs(tradeDollarPnl)

        runningBalance += tradeDollarPnl
        if runningBalance > peakBalance:
            peakBalance = runningBalance
        if runningBalance < minBalance:
            minBalance = runningBalance
        ddUsd = max(0.0, peakBalance - runningBalance)
        if ddUsd > maxDrawdownUsd:
            maxDrawdownUsd = ddUsd
        dd = (ddUsd / peakBalance * 100.0) if peakBalance > 0 else 0.0
        if dd > maxDrawdownPct:
            maxDrawdownPct = dd

        ot = str(t.get("openTime") or "")
        if len(ot) >= 10:
            operatedDates.add(ot[:10])

        equityCurve.append({
            "time": t["closeTime"],
            "balance": round(runningBalance, 2),
            "pnl": tradeDollarPnl
        })

    netPnlPips = sum(t["pnlPips"] for t in trades)
    profitFactor = (grossWinUsd / grossLossUsd) if grossLossUsd > 0 else (99.0 if grossWinUsd > 0 else 0.0)
    netProfitUsd = round(runningBalance - baseCap, 2)
    totalReturnPct = round((netProfitUsd / baseCap) * 100.0, 2) if baseCap > 0 else 0.0

    metrics = {
        "totalTrades": totalTrades,
        "winningTrades": winningTrades,
        "losingTrades": losingTrades,
        "winRate": round(winRate, 1),
        "profitFactor": round(min(profitFactor, 99.0), 2),
        "netPnlPips": round(netPnlPips, 1),
        "netProfit": netProfitUsd,
        "totalReturnPct": totalReturnPct,
        "maxDrawdownPct": round(maxDrawdownPct, 2),
        "capitalDisminuido": round(maxDrawdownUsd, 2),
        "minCapital": round(minBalance, 2),
        "initialCapital": round(baseCap, 2),
        "finalBalance": round(runningBalance, 2),
        "finalCapital": round(runningBalance, 2),
        "operatedDays": len(operatedDates),
    }

    return {
        "currentRange": lastRangeInfo,
        "sessionZoom": lastZoomBounds,
        "signals": signals[-15:],  # Últimas señales
        "trades": trades,
        "metrics": metrics,
        "equityCurve": equityCurve
    }


# ==============================================================================
# EVALUACIÓN EN TIEMPO REAL Y MOTOR MULTI-HILO A NIVEL DE CUENTA
# ==============================================================================

_lastBreakoutLogTime: Dict[Tuple[int, str], float] = {}
_failedBreakoutOrderCooldown: Dict[Tuple[int, str], float] = {}


def shouldLogBreakoutStatus(idCuenta: int, symbol: str, intervalSec: float = 30.0) -> bool:
    key = (idCuenta, symbol)
    now = time.time()
    last = _lastBreakoutLogTime.get(key, 0.0)
    if now - last >= intervalSec:
        _lastBreakoutLogTime[key] = now
        return True
    return False


def isBreakoutOrderInCooldown(idCuenta: int, symbol: str) -> bool:
    key = (idCuenta, symbol)
    now = time.time()
    until = _failedBreakoutOrderCooldown.get(key, 0.0)
    return now < until


# Caché compartido entre hilos de cuentas (evita recargar y recalcular el mismo símbolo 14 veces cada 6s)
import threading as _threading
_breakoutCacheLock = _threading.Lock()
_breakoutCandlesCache: Dict[Tuple, Tuple[float, pd.DataFrame]] = {}
_breakoutSignalsCache: Dict[Tuple, Tuple[float, Dict[str, Any]]] = {}
_BREAKOUT_CANDLES_TTL_SEC = 15.0
_BREAKOUT_SIGNALS_TTL_SEC = 20.0


def _getCachedBreakoutCandles(symbol: str, timeframe: str, days: int = 10) -> pd.DataFrame:
    key = (symbol.upper(), timeframe.lower(), int(days))
    now = time.time()
    with _breakoutCacheLock:
        entry = _breakoutCandlesCache.get(key)
        if entry and (now - entry[0] < _BREAKOUT_CANDLES_TTL_SEC):
            return entry[1]
    df = fetchBreakoutCandlesHistory(symbol, timeframe=timeframe, days=days)
    with _breakoutCacheLock:
        _breakoutCandlesCache[key] = (time.time(), df)
    return df


def _getCachedBreakoutSignals(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str,
    sesion: str,
    horaInicio: str,
    duracionRangoMin: int,
    horaFin: str,
    minRr: float,
    usarEma200: bool,
    usarImpulseMacd: bool,
    cuerpoVelaMin: float,
    modoEntrada: str = "OB_RETEST"
) -> Dict[str, Any]:
    lastTs = str(df.index[-1]) if (df is not None and not df.empty) else ""
    modoNorm = str(modoEntrada or "OB_RETEST").strip().upper()
    key = (
        symbol.upper(), timeframe.lower(), sesion, horaInicio, int(duracionRangoMin),
        horaFin, round(float(minRr), 3), bool(usarEma200), bool(usarImpulseMacd),
        round(float(cuerpoVelaMin), 3), modoNorm, lastTs
    )
    now = time.time()
    with _breakoutCacheLock:
        entry = _breakoutSignalsCache.get(key)
        if entry and (now - entry[0] < _BREAKOUT_SIGNALS_TTL_SEC):
            return entry[1]
    res = calculateBreakoutRangeAndSignals(
        df=df,
        symbol=symbol,
        sesion=sesion,
        horaInicio=horaInicio,
        duracionRangoMin=duracionRangoMin,
        horaFin=horaFin,
        minRr=minRr,
        usarEma200=usarEma200,
        usarImpulseMacd=usarImpulseMacd,
        cuerpoVelaMin=cuerpoVelaMin,
        modoEntrada=modoNorm
    )
    with _breakoutCacheLock:
        if len(_breakoutSignalsCache) > 128:
            oldest = min(_breakoutSignalsCache.items(), key=lambda kv: kv[1][0])[0]
            _breakoutSignalsCache.pop(oldest, None)
        _breakoutSignalsCache[key] = (time.time(), res)
    return res


def setBreakoutOrderCooldown(idCuenta: int, symbol: str, seconds: float = 120.0) -> None:
    key = (idCuenta, symbol)
    _failedBreakoutOrderCooldown[key] = time.time() + seconds


def evaluateSingleBreakout(dbSession, breakoutRecord: Dict[str, Any]) -> None:
    """
    Evalúa un par configurado en userBREAKOUT en tiempo real:
      - Monitorea trades activos (TP, SL, BreakEven, TSL).
      - Si no hay trade activo y operar=1, evalúa señales de ruptura del rango matutino.
    """
    from backend.services.microSniper import (
        isMarketOpenForSymbol,
        isDividendShortRestricted
    )
    from backend.services.microCart import isWeekendClosingWindow

    idCuenta = int(breakoutRecord["idCuenta"])
    symbol = str(breakoutRecord["symbol"]).strip()
    timeframe = str(breakoutRecord.get("Temporalidad") or "5min").strip()
    operar = bool(breakoutRecord.get("operar", False))
    sesion = str(breakoutRecord.get("sesion") or "NY").strip().upper()
    horaInicio = str(breakoutRecord.get("horaInicio") or "09:30").strip()
    duracionRangoMin = int(breakoutRecord.get("duracionRangoMin") or 15)
    horaFin = str(breakoutRecord.get("horaFin") or "12:00").strip()
    minRr = float(breakoutRecord.get("minRr") or 1.0)
    usarBreakEven = bool(breakoutRecord.get("usarBreakEven", True))
    usarTSL = bool(breakoutRecord.get("usarTSL", False))
    usarEma200 = bool(breakoutRecord.get("usarEma200", True))
    usarImpulseMacd = bool(breakoutRecord.get("usarImpulseMacd", True))
    cuerpoVelaMin = float(breakoutRecord.get("cuerpoVelaMin") or 0.60)

    # 1. Verificar si hay posición abierta para este símbolo y cuenta en BREAKOUT
    openTrades = dbSession.execute(text("""
        SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven, margin_used, ticketId, openTime
        FROM trades
        WHERE idCuenta = :idc
          AND strategy = :strat
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "strat": STRATEGY_NAME, "sym": symbol}).mappings().fetchall()

    if not openTrades and not operar:
        return

    nowUtc = datetime.now(timezone.utc)
    from backend.services.holidayService import isHolidayEveClosingWindow
    isFridayPreCloseWindow = bool(openTrades and ((nowUtc.weekday() == 4 and nowUtc.hour == 21) or isHolidayEveClosingWindow()) and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession))
    if not isMarketOpenForSymbol(symbol) and not isFridayPreCloseWindow:
        if openTrades:
            if shouldLogBreakoutStatus(idCuenta, symbol, 300.0):
                logger.info(f"⏸️ [BREAKOUT] Mercado cerrado para {symbol}. Posición #{openTrades[0]['idTrade']} en pausa.")
        else:
            if shouldLogBreakoutStatus(idCuenta, symbol, 300.0):
                logger.info(f"⏸️ [BREAKOUT] Mercado cerrado para {symbol}.")
        return

    # Usar ventana ligera de 10 días (sobrado para EMA200 y rango del día) con caché compartido entre cuentas (15s)
    df = _getCachedBreakoutCandles(symbol, timeframe=timeframe, days=10)
    if df.empty or len(df) < 50:
        if shouldLogBreakoutStatus(idCuenta, symbol, 60.0):
            logger.warning(f"⚠️ [BREAKOUT] Velas insuficientes para {symbol} ({timeframe}).")
        return

    currentPx = float(df["close"].iloc[-1])
    highVal = float(df["high"].iloc[-1])
    lowVal = float(df["low"].iloc[-1])
    lastCandleTs = df.index[-1] if len(df) > 0 else None

    # Determinar si la última vela de BD es fresca (< 15 min) y posterior a la apertura del trade
    candleIsFresh = False
    if lastCandleTs is not None:
        try:
            tsLast = pd.to_datetime(lastCandleTs)
            if hasattr(tsLast, "tz") and tsLast.tz is not None:
                tsLast = tsLast.tz_localize(None)
            ageSec = abs((datetime.now() - tsLast.to_pydatetime()).total_seconds())
            candleIsFresh = (ageSec <= 900.0)
        except Exception:
            candleIsFresh = False

    # Si hay posición abierta, actualizar precio instantáneo desde MT5 Bridge para TP/SL/BE/TSL al segundo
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
                # NUNCA mezclar high/low de una vela obsoleta o anterior a openTime con el precio vivo
                trOpenDt = openTrades[0].get("openTime")
                candleAfterOpen = True
                if trOpenDt is not None and lastCandleTs is not None:
                    try:
                        tsL = pd.to_datetime(lastCandleTs)
                        tsO = pd.to_datetime(trOpenDt)
                        if hasattr(tsL, "tz") and tsL.tz is not None:
                            tsL = tsL.tz_localize(None)
                        if hasattr(tsO, "tz") and tsO.tz is not None:
                            tsO = tsO.tz_localize(None)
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

    # Gestión de Posiciones Abiertas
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

        # A. BreakEven Protegido: requiere al menos +0.85R y >=55% hacia TP para proteger R:R real
        if usarBreakEven and not isBe and tpPx and entryPx:
            _bo_ru = abs(entryPx - slPx) if slPx else 0.0
            _bo_bed = max(_bo_ru * 0.85, abs(tpPx - entryPx) * 0.55)
            beTrigger = entryPx + _bo_bed if isLong else entryPx - _bo_bed
            hitBe = (highVal >= beTrigger) if isLong else (lowVal <= beTrigger)
            if hitBe:
                newSl = entryPx
                dbSession.execute(text("""
                    UPDATE trades
                    SET isBreakEven = 1, stopLoss = :nsl
                    WHERE idTrade = :idt
                """), {"nsl": newSl, "idt": firstTr["idTrade"]})
                dbSession.commit()
                logger.info(f"🛡️ [BREAKOUT] Posición #{firstTr['idTrade']} en {symbol} ({direction}) movida a BreakEven @ {entryPx:.5f}!")
                isBe = True
                slPx = newSl

        # B. Trailing Stop Loss Inteligente por % de avance hacia TP:
        #    Se activa automáticamente en emisoras direccionales (XAU/USD, NAS100, BTC/USD, etc.)
        #    o cuando usarTSL=True, SOLO cuando la ganancia alcanza >= 60% del recorrido hacia el TP.
        effectiveTsl = bool(usarTSL) or is_directional_tsl_asset(symbol)
        canTsl = effectiveTsl and slPx and tpPx and entryPx and (abs(tpPx - entryPx) > 1e-9)
        if canTsl:
            atrVal = float((df["high"].iloc[-14:] - df["low"].iloc[-14:]).mean()) if len(df) >= 14 else 0.0010
            slDistance = atrVal * 1.5
            tpSpan = abs(tpPx - entryPx)

            trOpenTime = firstTr.get("openTime")
            bestHigh = highVal
            bestLow = lowVal
            if trOpenTime and hasattr(df.index, "__ge__"):
                try:
                    tsOpen = pd.to_datetime(trOpenTime)
                    dfIdx = df.index.tz_localize(None) if (hasattr(df.index, "tz") and df.index.tz is not None) else df.index
                    dfSince = df[dfIdx >= tsOpen]
                    if len(dfSince) > 0:
                        bestHigh = max(float(dfSince["high"].max()), highVal)
                        bestLow = min(float(dfSince["low"].min()), lowVal)
                except Exception:
                    pass

            tpProgress = ((bestHigh - entryPx) / tpSpan) if isLong else ((entryPx - bestLow) / tpSpan)
            if tpProgress >= BREAKOUT_TSL_TP_TRIGGER_PCT:
                if isLong:
                    minLockSl = entryPx + tpSpan * BREAKOUT_TSL_MIN_LOCK_PCT
                    candidateSl = min(max(bestHigh - slDistance, minLockSl), tpPx)
                    if candidateSl > slPx:
                        dbSession.execute(text("UPDATE trades SET stopLoss = :nsl WHERE idTrade = :idt"), {"nsl": candidateSl, "idt": firstTr["idTrade"]})
                        dbSession.commit()
                        logger.info(
                            f"📈 [BREAKOUT] TSL Dinámico ({tpProgress*100:.0f}% hacia TP) #{firstTr['idTrade']} "
                            f"en {symbol} (LARGO): {slPx:.5f} -> {candidateSl:.5f}"
                        )
                        slPx = candidateSl
                else:
                    minLockSl = entryPx - tpSpan * BREAKOUT_TSL_MIN_LOCK_PCT
                    candidateSl = max(min(bestLow + slDistance, minLockSl), tpPx)
                    if candidateSl < slPx:
                        dbSession.execute(text("UPDATE trades SET stopLoss = :nsl WHERE idTrade = :idt"), {"nsl": candidateSl, "idt": firstTr["idTrade"]})
                        dbSession.commit()
                        logger.info(
                            f"📉 [BREAKOUT] TSL Dinámico ({tpProgress*100:.0f}% hacia TP) #{firstTr['idTrade']} "
                            f"en {symbol} (CORTO): {slPx:.5f} -> {candidateSl:.5f}"
                        )
                        slPx = candidateSl
                    slPx = candidateSl

        # C. Verificación de Cierre por Take Profit
        if tpPx is not None:
            hitTp = (highVal >= tpPx) if isLong else (lowVal <= tpPx)
            if hitTp:
                shouldClose = True
                exitReason = f"Take Profit Alcanzado (@ {tpPx:.5f})"
                exitFillPx = tpPx

        # D. Verificación de Cierre por Stop Loss / BreakEven (con doble confirmación anti-spike de 1s)
        if not shouldClose and slPx is not None:
            hitSl = (lowVal <= slPx) if isLong else (highVal >= slPx)
            if hitSl:
                confirmedSl = True
                try:
                    from backend.api.routes import get_live_price_from_mt5
                    time.sleep(1.0)
                    confirmPx = get_live_price_from_mt5(symbol, direction=direction)
                    if confirmPx and confirmPx > 0:
                        confirmBreach = (confirmPx <= slPx) if isLong else (confirmPx >= slPx)
                        if not confirmBreach:
                            logger.warning(
                                f"🛡️ [BREAKOUT] Falso Stop Loss descartado para #{firstTr['idTrade']} {symbol} ({direction}): "
                                f"highVal={highVal:.5f}, lowVal={lowVal:.5f}, slPx={slPx:.5f}, "
                                f"pero reconfirmación MT5 live={confirmPx:.5f} (lastCandle={lastCandleTs}, fresh={candleIsFresh})."
                            )
                            confirmedSl = False
                        else:
                            currentPx = float(confirmPx)
                except Exception:
                    pass
                if confirmedSl:
                    shouldClose = True
                    exitReason = f"{'BreakEven' if isBe and abs(slPx - entryPx) < 0.0001 else 'Stop Loss'} Ejecutado (@ {slPx:.5f})"
                    exitFillPx = currentPx if (livePx is not None) else slPx

        # E. Cierre Preventivo Fin de Semana
        if not shouldClose and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            shouldClose = True
            exitReason = "Cierre Preventivo Fin de Semana"
            exitFillPx = currentPx

        if shouldClose:
            logger.info(
                f"🎯 [BREAKOUT] Cierre de posición #{firstTr['idTrade']} {symbol} ({direction}): {exitReason} | "
                f"Px={currentPx:.5f} | High={highVal:.5f} | Low={lowVal:.5f} | LivePx={livePx} | LastCandle={lastCandleTs} (fresh={candleIsFresh})"
            )
            for tr in openTrades:
                resClose = execute_single_asset_close(
                    dbSession=dbSession,
                    idCuenta=idCuenta,
                    tradeRow=dict(tr),
                    strategy=STRATEGY_NAME,
                    exitPrice=exitFillPx,
                    closeReason=f"Cierre BREAKOUT ({exitReason})"
                )
                if not resClose.get("success"):
                    logger.error(f"❌ [BREAKOUT] Error cerrando Trade #{tr['idTrade']}: {resClose.get('error')}")

            setBreakoutOrderCooldown(idCuenta, symbol, 180.0)
            if str(breakoutRecord.get("accionCierre") or "Continua").strip().lower() == "para":
                dbSession.execute(text("UPDATE userBREAKOUT SET operar = 0 WHERE id = :bid"), {"bid": breakoutRecord["id"]})
                dbSession.commit()
            return
        else:
            if shouldLogBreakoutStatus(idCuenta, symbol, 30.0):
                logger.info(
                    f"⚡ [BREAKOUT] Posición #{firstTr['idTrade']} en curso: Cuenta {idCuenta} | {symbol} ({direction}) | "
                    f"Px={currentPx:.5f} | Entrada={entryPx:.5f} | SL={slPx or '-'} | TP={tpPx or '-'} | BE={'SÍ' if isBe else 'NO'}"
                )
            return

    # 2. Si no hay posición abierta y operar=1, evaluar nuevas señales de Breakout
    if not openTrades and operar:
        if isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            return

        # Pausa por día festivo (15:00 CST día previo -> 02:00 CST día posterior). Posiciones abiertas continúan naturalmente.
        from backend.services.holidayService import isHolidayEntryBlocked
        isHolBlocked, holDetail = isHolidayEntryBlocked()
        if isHolBlocked:
            if shouldLogBreakoutStatus(idCuenta, symbol, 300.0):
                logger.info(f"🗓️ [BREAKOUT] [{symbol}] {holDetail}. Apertura omitida.")
            return

        if isBreakoutOrderInCooldown(idCuenta, symbol):
            return

        modoEntradaCfg = str(breakoutRecord.get("modoEntrada") or "OB_RETEST").strip().upper()
        resAnalysis = _getCachedBreakoutSignals(
            df=df,
            symbol=symbol,
            timeframe=timeframe,
            sesion=sesion,
            horaInicio=horaInicio,
            duracionRangoMin=duracionRangoMin,
            horaFin=horaFin,
            minRr=minRr,
            usarEma200=usarEma200,
            usarImpulseMacd=usarImpulseMacd,
            cuerpoVelaMin=cuerpoVelaMin,
            modoEntrada=modoEntradaCfg
        )

        signals = resAnalysis.get("signals", [])
        if not signals:
            if shouldLogBreakoutStatus(idCuenta, symbol, 30.0):
                curR = resAnalysis.get("currentRange")
                st = curR.get("status", "Sin señal") if curR else "Sin rango hoy"
                logger.info(f"⚡ [BREAKOUT] Cuenta {idCuenta} | {symbol} ({timeframe}) | Px={currentPx:.5f} | Estado: {st} | Operar={operar}")
            return

        lastSig = signals[-1]
        sigDtStr = lastSig.get("datetime")
        # Verificar que la señal corresponda a la última vela cerrada (dentro de los últimos 20 minutos)
        try:
            sigDt = pd.to_datetime(sigDtStr)
            nowUtc = datetime.now(timezone.utc)
            if hasattr(sigDt, "tz") and sigDt.tz is not None:
                diffSec = (nowUtc - sigDt.tz_convert(timezone.utc)).total_seconds()
            else:
                diffSec = (datetime.now() - sigDt).total_seconds()

            if diffSec > 1500:  # Señal de hace más de 25 min -> ya pasó
                if shouldLogBreakoutStatus(idCuenta, symbol, 60.0):
                    logger.info(f"⏳ [BREAKOUT] Última señal para {symbol} ocurrió hace {int(diffSec/60)} min. En espera de nuevo rango.")
                return
        except Exception:
            pass

        directionStr = "LARGO" if lastSig.get("direction") == "LARGO" else "CORTO"
        isLong = (directionStr == "LARGO")
        entryPx = float(lastSig["entry"])
        slPrice = float(lastSig["stopLoss"])
        tpPrice = float(lastSig["takeProfit"])

        if not isLong:
            isDivRestr, divDetail = isDividendShortRestricted(dbSession, symbol)
            if isDivRestr:
                logger.info(f"🚫 [BREAKOUT] [{symbol}] Entrada en CORTO bloqueada por dividendos ({divDetail}).")
                return

        # Salud de Margen y Riesgo Financiero
        rowAcc = dbSession.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc"), {"idc": idCuenta}).fetchone()
        cap = float(rowAcc[0] or 1000.0) if rowAcc else 1000.0
        riesgoPct = float(rowAcc[1] or 1.0) if rowAcc else 1.0

        multRiesgo = 1.0
        rowUsr = dbSession.execute(text("SELECT multiplicadorRiesgo FROM userBREAKOUT WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL) LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
        if rowUsr and rowUsr[0] is not None:
            multRiesgo = max(0.1, float(rowUsr[0]))

        effectiveRiesgoPct = riesgoPct * multRiesgo
        allocationRate = (effectiveRiesgoPct / 100.0) if effectiveRiesgoPct >= 0.05 else effectiveRiesgoPct
        if allocationRate <= 0: allocationRate = 0.01

        canOperate, marginInd, totalMargin, equity, minMarginRequired = check_account_margin_health(dbSession, idCuenta, cap)
        if not canOperate:
            logger.warning(f"⛔ [BREAKOUT] [{symbol}] Apertura SUSPENDIDA para Cuenta #{idCuenta}: Margen ({marginInd:.1f}%) < {minMarginRequired:.0f}%.")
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
            logger.warning(f"⛔ [BREAKOUT] [{symbol}] Margen proyectado ({projectedIndicator:.1f}%) < {minMarginRequired:.0f}%. Entrada omitida.")
            return

        units = round(multA * minLots, 4)

        logger.info(
            f"🎯 [BREAKOUT] DISPARO DE RUPTURA {directionStr} en {symbol} | "
            f"Px={entryPx:.5f} | SL={slPrice:.5f} | TP={tpPrice:.5f} | R:R={minRr:.2f} | "
            f"Units={units:g} | Cuenta #{idCuenta}"
        )

        resEntry = execute_single_asset_entry(
            dbSession=dbSession,
            idCuenta=idCuenta,
            strategy=STRATEGY_NAME,
            setup=f"BREAKOUT {sesion} {timeframe.upper()}",
            symbol=symbol,
            direction=directionStr,
            timeframe=timeframe,
            size=units,
            price=entryPx,
            sl=slPrice,
            tp=tpPrice,
            margenPct=margenPct,
            comment=f"BREAKOUT {sesion} {directionStr} (R:R={minRr:.2f})",
            signalType=f"BREAKOUT {sesion}",
            candleDt=datetime.now()
        )

        if not resEntry.get("success"):
            setBreakoutOrderCooldown(idCuenta, symbol, 120.0)
            logger.error(f"❌ [BREAKOUT] No se pudo ejecutar orden para Cuenta #{idCuenta} {symbol}: {resEntry.get('error')}")
            return


def processBreakoutForAccount(idCuenta: int) -> None:
    """
    Función de trabajo para el hilo asignado a una cuenta específica.
    Abre su propia sesión de base de datos y evalúa todos los pares asignados a esa cuenta.
    """
    db = SessionLocal()
    try:
        try:
            from backend.services.genericStrategyRuntime import reconcile_broker_closed_trades
            reconcile_broker_closed_trades(db, idCuenta, "BREAKOUT", logger)
        except Exception as exRec:
            logger.debug(f"[BREAKOUT] Reconcile skip Cuenta #{idCuenta}: {exRec}")
        sql = text("""
            SELECT b.id, b.idUsuario, b.idCuenta, b.symbol, b.Temporalidad, b.periodo,
                   b.sesion, b.horaInicio, b.duracionRangoMin, b.horaFin,
                   b.minRr, b.maxRr, b.operar, b.accionCierre, b.tipoCierre,
                   b.usarBreakEven, b.usarTSL, b.usarEma200, b.usarImpulseMacd,
                   b.cuerpoVelaMin, b.multiplicadorRiesgo
            FROM userBREAKOUT b
            JOIN cuenta c ON b.idCuenta = c.idCuenta
            WHERE b.idCuenta = :idc AND (b.borrado = 0 OR b.borrado IS NULL) AND c.Activo = 1
              AND (b.operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t 
                  WHERE t.idCuenta = b.idCuenta 
                    AND t.strategy = 'BREAKOUT' 
                    AND (t.symbol = b.symbol OR t.setup = b.symbol)
                    AND t.status = 'OPEN'
              ))
            ORDER BY b.operar DESC, b.id ASC
        """)
        records = db.execute(sql, {"idc": idCuenta}).mappings().fetchall()
        from backend.services.genericStrategyRuntime import sort_configs_by_entry_priority
        records = sort_configs_by_entry_priority(db, idCuenta, "BREAKOUT", records)
        for rec in records:
            try:
                evaluateSingleBreakout(db, dict(rec))
            except Exception as exSingle:
                logger.error(f"❌ [BREAKOUT] Error evaluando {rec.get('symbol')} (Cuenta {idCuenta}): {exSingle}", exc_info=True)
            time.sleep(0.3)
    except Exception as exAcc:
        logger.error(f"❌ [BREAKOUT] Error procesando Cuenta #{idCuenta}: {exAcc}", exc_info=True)
    finally:
        db.close()


def main() -> None:
    import fcntl
    from concurrent.futures import ThreadPoolExecutor

    lock_file = open('/tmp/microBreakout.lock', 'w')
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (IOError, BlockingIOError):
        print("⚠️ Ya existe una instancia de microBreakout en ejecución. Abortando.")
        sys.exit(0)

    logger.info("==========================================================")
    logger.info("🚀 Iniciando Microservicio BREAKOUT (microBreakout.py)")
    logger.info("⚡ Arquitectura Concurrente: Pool de 10 Hilos por Cuenta")
    logger.info("==========================================================")

    executor = ThreadPoolExecutor(max_workers=10, thread_name_prefix="BreakoutWorker")

    while True:
        db = SessionLocal()
        try:
            sqlAccounts = text("""
                SELECT DISTINCT b.idCuenta
                FROM userBREAKOUT b
                JOIN cuenta c ON b.idCuenta = c.idCuenta
                WHERE (b.borrado = 0 OR b.borrado IS NULL) AND c.Activo = 1
                  AND (b.operar = 1 OR EXISTS (
                      SELECT 1 FROM trades t 
                      WHERE t.idCuenta = b.idCuenta 
                        AND t.strategy = 'BREAKOUT' 
                        AND (t.symbol = b.symbol OR t.setup = b.symbol)
                        AND t.status = 'OPEN'
                  ))
                ORDER BY b.idCuenta ASC
            """)
            accountRows = db.execute(sqlAccounts).fetchall()
            activeAccountIds = [int(r[0]) for r in accountRows]
        except Exception as exMain:
            logger.error(f"❌ [BREAKOUT] Error consultando cuentas activas: {exMain}", exc_info=True)
            activeAccountIds = []
        finally:
            db.close()

        if activeAccountIds:
            # Despachar las cuentas en paralelo en el pool de 10 hilos
            futures = [executor.submit(processBreakoutForAccount, accId) for accId in activeAccountIds]
            for f in futures:
                try:
                    f.result(timeout=120.0)
                except Exception as exFut:
                    logger.error(f"❌ [BREAKOUT] Excepción en hilo de cuenta: {exFut}")

        time.sleep(6.0)


if __name__ == "__main__":
    main()
