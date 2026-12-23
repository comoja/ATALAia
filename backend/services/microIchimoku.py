"""
Microservicio Autónomo de Monitoreo, Análisis y Ejecución ICHIMOKU (microIchimoku.py)
Estrategia: Ichimoku Kinko Hyo Cloud + Doble Kumo HTF + Kijun Stop (importada desde Sentinel/core/Ichimoku.py)

Mecánica Institucional:
  1. Líneas Ichimoku dinámicas:
     - Tenkan-sen (línea de conversión, periodo `tenkanPeriod`, default 9).
     - Kijun-sen (línea base / soporte dinámico, periodo `kijunPeriod`, default 26).
     - Senkou Span A = ((Tenkan + Kijun) / 2) desplazada `displacement` velas (default 26).
     - Senkou Span B = ((Max(senkouPeriod) + Min(senkouPeriod)) / 2) desplazada `displacement` velas (default 52/26).
  2. Filtro Doble Kumo HTF (`usarFiltroHtf`, default True):
     - Resamplea / evalúa el timeframe superior (5m->15m, 15m->1h, 30m->1h, 1h->4h, 4h->1d) para validar
       que el precio HTF esté del mismo lado del Kumo superior (ALCISTA / BAJISTA).
  3. Filtro Bollinger opcional (`usarFiltroBb`, default False):
     - Requiere precio alineado con BB Middle (20,2) y expansión de bandas (`bbWidth > prevBbWidth`).
  4. Reglas de entrada:
     - LARGO: close > KumoTop, Tenkan > Kijun, close >= Kijun, SpanA > SpanB (Kumo Alcista), y HTF ALCISTA.
     - CORTO: close < KumoBottom, Tenkan < Kijun, close <= Kijun, SpanA < SpanB (Kumo Bajista), y HTF BAJISTA.
  5. Stop Loss estructural en Kijun/Kumo con colchón `0.2 * ATR(14)` (validado `<= 4.0 * ATR(14)`),
     Take Profit por `minRr`, BreakEven automático al 50% hacia TP y Trailing Stop opcional sobre Kijun-sen.
"""

import os
import sys
import time
import json
import logging
import threading as _threading
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional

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
logger = logging.getLogger("microIchimoku")

STRATEGY_NAME = "ICHIMOKU"

HTF_RESAMPLE_MAP = {
    "5min": "15min",
    "15min": "1h",
    "30min": "1h",
    "1h": "4h",
    "4h": "1D",
}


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


def getAdaptiveConfigForIchimoku(dbSession, symbol: str) -> Dict[str, Any]:
    defaultCfg = {
        "Temporalidad": "15min",
        "tenkanPeriod": 9,
        "kijunPeriod": 26,
        "senkouPeriod": 52,
        "displacement": 26,
        "minRr": 1.5,
        "usarFiltroHtf": True,
        "usarFiltroBb": False,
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
            WHERE UPPER(strategy) = 'ICHIMOKU'
              AND UPPER(REPLACE(symbol, '/', '')) = :sym
            ORDER BY updatedAt DESC
            LIMIT 1
        """), {"sym": clean}).fetchone()

        if row and row[0]:
            params = json.loads(row[0]) if isinstance(row[0], str) else row[0]
            if isinstance(params, dict):
                defaultCfg["tenkanPeriod"] = int(params.get("tenkanPeriod", params.get("tenkan", params.get("tenkan_period", 9))))
                defaultCfg["kijunPeriod"] = int(params.get("kijunPeriod", params.get("kijun", params.get("kijun_period", 26))))
                defaultCfg["senkouPeriod"] = int(params.get("senkouPeriod", params.get("senkou", params.get("senkou_period", 52))))
                defaultCfg["displacement"] = int(params.get("displacement", 26))
                defaultCfg["minRr"] = float(params.get("minRr", params.get("min_rr", 1.5)))
                defaultCfg["usarFiltroHtf"] = bool(params.get("usarFiltroHtf", True))
                defaultCfg["usarFiltroBb"] = bool(params.get("usarFiltroBb", False))
                defaultCfg["recommendation"] = str(params.get("recommendation", "RECOMENDADA" if row[1] else "NEUTRAL"))
                defaultCfg["winRate"] = float(params.get("winRate", 0.0))
                defaultCfg["profitFactor"] = float(params.get("profitFactor", 0.0))
    except Exception as e:
        logger.debug(f"No se encontró config adaptativa Ichimoku para {symbol}: {e}")
    return defaultCfg


def fetchIchimokuCandlesHistory(
    symbol: str,
    timeframe: str = "15min",
    days: int = 60,
    limit: int = 3500
) -> pd.DataFrame:
    """Lee velas consolidadas exact-timeframe directamente desde MySQL candles."""
    from backend.services.microSniper import fetchSniperCandlesHistory
    return fetchSniperCandlesHistory(symbol=symbol, timeframe=timeframe, days=days, limitBars=limit)


def _computeIchimokuLines(df: pd.DataFrame, tenkan: int, kijun: int, senkou: int, displacement: int) -> pd.DataFrame:
    h = df["high"]
    l = df["low"]
    tenkanSen = (h.rolling(window=tenkan).max() + l.rolling(window=tenkan).min()) / 2.0
    kijunSen = (h.rolling(window=kijun).max() + l.rolling(window=kijun).min()) / 2.0
    spanA = ((tenkanSen + kijunSen) / 2.0).shift(displacement)
    spanB = ((h.rolling(window=senkou).max() + l.rolling(window=senkou).min()) / 2.0).shift(displacement)
    out = pd.DataFrame(index=df.index)
    out["tenkan"] = tenkanSen
    out["kijun"] = kijunSen
    out["spanA"] = spanA
    out["spanB"] = spanB
    return out


def _computeHtfTrendSeries(
    dfTz: pd.DataFrame,
    timeframe: str,
    tenkan: int,
    kijun: int,
    senkou: int,
    displacement: int
) -> pd.Series:
    rule = HTF_RESAMPLE_MAP.get((timeframe or "15min").lower(), "1h")
    try:
        dfHtf = dfTz[["open", "high", "low", "close"]].resample(rule, origin="start_day").agg({
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last"
        }).dropna()
        if len(dfHtf) < max(senkou, 30):
            return pd.Series("NEUTRAL", index=dfTz.index)
        ichiHtf = _computeIchimokuLines(dfHtf, tenkan, kijun, senkou, displacement)
        closeHtf = dfHtf["close"]
        spA = ichiHtf["spanA"]
        spB = ichiHtf["spanB"]
        tr = pd.Series("NEUTRAL", index=dfHtf.index)
        tr[(closeHtf > spA) & (closeHtf > spB)] = "ALCISTA"
        tr[(closeHtf < spA) & (closeHtf < spB)] = "BAJISTA"
        return tr.reindex(dfTz.index, method="ffill").fillna("NEUTRAL")
    except Exception:
        return pd.Series("NEUTRAL", index=dfTz.index)


def calculateIchimokuAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str = "15min",
    tenkanPeriod: int = 9,
    kijunPeriod: int = 26,
    senkouPeriod: int = 52,
    displacement: int = 26,
    minRr: float = 1.5,
    usarFiltroHtf: bool = True,
    usarFiltroBb: bool = False,
    usarBreakEven: bool = True,
    usarTSL: bool = False,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0
) -> Dict[str, Any]:
    """
    Motor de análisis y backtesting fiel a Sentinel/core/Ichimoku.py y run_ichimoku_optimization.py.
    Retorna líneas Ichimoku (tenkan, kijun, spanA, spanB), estado actual, señales, trades y métricas.
    """
    if df is None or df.empty or len(df) < 80:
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
    dfTz = df.copy()
    if dfTz.index.tz is None:
        dfTz.index = dfTz.index.tz_localize(localTz, ambiguous="infer", nonexistent="shift_forward")
    else:
        dfTz.index = dfTz.index.tz_convert(localTz)

    closeVals = dfTz["close"].values.astype(float)
    highVals = dfTz["high"].values.astype(float)
    lowVals = dfTz["low"].values.astype(float)
    n = len(closeVals)

    tPer = max(3, int(tenkanPeriod or 9))
    kPer = max(tPer + 2, int(kijunPeriod or 26))
    sPer = max(kPer + 4, int(senkouPeriod or 52))
    disp = max(10, int(displacement or 26))
    rrVal = max(0.8, float(minRr or 1.5))

    ichi = _computeIchimokuLines(dfTz, tPer, kPer, sPer, disp)
    tenkanArr = ichi["tenkan"].values
    kijunArr = ichi["kijun"].values
    spanAArr = ichi["spanA"].values
    spanBArr = ichi["spanB"].values

    atrArr = pd.Series(ta.ATR(highVals, lowVals, closeVals, timeperiod=14)).ffill().bfill().values
    bbUpper, bbMiddle, bbLower = ta.BBANDS(closeVals, timeperiod=20, nbdevup=2, nbdevdn=2, matype=0)
    bbWidth = bbUpper - bbLower

    htfSeries = _computeHtfTrendSeries(dfTz, timeframe, tPer, kPer, sPer, disp) if usarFiltroHtf else pd.Series("NEUTRAL", index=dfTz.index)
    htfVals = htfSeries.values

    pipMult = _getPipMultiplier(symbol)
    startIdx = max(sPer + disp, 80)
    if startIdx >= n - 2:
        startIdx = max(kPer + 5, int(n * 0.35))

    trades: List[Dict[str, Any]] = []
    signals: List[Dict[str, Any]] = []
    activeSim: Optional[Dict[str, Any]] = None

    for i in range(startIdx, n):
        ts = dfTz.index[i]
        cPx = float(closeVals[i])
        hPx = float(highVals[i])
        lPx = float(lowVals[i])
        tVal = tenkanArr[i]
        kVal = kijunArr[i]
        spA = spanAArr[i]
        spB = spanBArr[i]
        atrV = float(atrArr[i]) if not np.isnan(atrArr[i]) else 0.0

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
                if usarTSL and not np.isnan(kVal) and (activeSim["beDone"] or not usarBreakEven):
                    if kVal > curSl and kVal < tp:
                        activeSim["curSl"] = float(kVal)
                        curSl = float(kVal)
                if lPx <= curSl:
                    closed = True
                    exitPx = curSl
                    exitReason = "BREAKEVEN" if (activeSim["beDone"] and abs(curSl - ep) < 1e-8) else ("TRAILING_SL" if curSl > activeSim["origSl"] else "STOP_LOSS")
                elif hPx >= tp:
                    closed = True
                    exitPx = tp
                    exitReason = "TAKE_PROFIT"
            else:
                if usarBreakEven and not beDone and lPx <= beTrig:
                    activeSim["beDone"] = True
                    activeSim["curSl"] = ep
                    curSl = ep
                if usarTSL and not np.isnan(kVal) and (activeSim["beDone"] or not usarBreakEven):
                    if kVal < curSl and kVal > tp:
                        activeSim["curSl"] = float(kVal)
                        curSl = float(kVal)
                if hPx >= curSl:
                    closed = True
                    exitPx = curSl
                    exitReason = "BREAKEVEN" if (activeSim["beDone"] and abs(curSl - ep) < 1e-8) else ("TRAILING_SL" if curSl < activeSim["origSl"] else "STOP_LOSS")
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
                if signals:
                    signals[-1]["exitReason"] = exitReason
                    signals[-1]["exitPrice"] = round(exitPx, 5)
                    signals[-1]["closeTime"] = ts.strftime("%Y-%m-%d %H:%M")
                    signals[-1]["closeTimeMs"] = int(ts.timestamp() * 1000)
                activeSim = None
            continue

        if np.isnan(tVal) or np.isnan(kVal) or np.isnan(spA) or np.isnan(spB) or atrV <= 0:
            continue

        from backend.core.market_hours import is_market_open_at
        if not is_market_open_at(symbol, ts):
            continue

        kumoTop = max(float(spA), float(spB))
        kumoBottom = min(float(spA), float(spB))
        htfBias = str(htfVals[i])

        bbLongOk = True
        bbShortOk = True
        if usarFiltroBb:
            if np.isnan(bbMiddle[i]) or np.isnan(bbWidth[i]) or np.isnan(bbWidth[i - 1]):
                bbLongOk = False
                bbShortOk = False
            else:
                bbExp = bbWidth[i] > bbWidth[i - 1]
                bbLongOk = (cPx > bbMiddle[i]) and bbExp
                bbShortOk = (cPx < bbMiddle[i]) and bbExp

        htfLongOk = (not usarFiltroHtf) or (htfBias == "ALCISTA")
        htfShortOk = (not usarFiltroHtf) or (htfBias == "BAJISTA")

        isLong = (cPx > kumoTop) and (tVal > kVal) and (cPx >= kVal) and (spA > spB) and htfLongOk and bbLongOk
        isShort = (cPx < kumoBottom) and (tVal < kVal) and (cPx <= kVal) and (spA < spB) and htfShortOk and bbShortOk

        direction: Optional[str] = None
        if isLong:
            direction = "LARGO"
        elif isShort:
            direction = "CORTO"

        if not direction:
            continue

        if direction == "LARGO":
            slPrice = min(float(kVal), kumoTop) - (atrV * 0.2)
            if slPrice >= cPx:
                continue
        else:
            slPrice = max(float(kVal), kumoBottom) + (atrV * 0.2)
            if slPrice <= cPx:
                continue

        slDist = abs(cPx - slPrice)
        if slDist <= 0 or slDist > (atrV * 4.0):
            continue

        tpPrice = cPx + (slDist * rrVal) if direction == "LARGO" else cPx - (slDist * rrVal)
        beTrig = cPx + (slDist * rrVal * 0.50) if direction == "LARGO" else cPx - (slDist * rrVal * 0.50)

        activeSim = {
            "direction": direction,
            "entry": cPx,
            "origSl": slPrice,
            "curSl": slPrice,
            "tp": tpPrice,
            "slDist": slDist,
            "beDone": False,
            "beTrig": beTrig,
            "entryTs": ts
        }

        signals.append({
            "datetime": ts.strftime("%Y-%m-%d %H:%M"),
            "timestampMs": int(ts.timestamp() * 1000),
            "direction": direction,
            "entry": round(cPx, 5),
            "stopLoss": round(slPrice, 5),
            "takeProfit": round(tpPrice, 5),
            "rr": round(rrVal, 2),
            "htfTrend": htfBias,
            "label": f"ICHIMOKU {direction} · HTF:{htfBias}",
            "exitReason": None,
            "exitPrice": None,
            "closeTime": None,
            "closeTimeMs": None
        })

    # Métricas consolidadas
    totalTrades = len(trades)
    wins = [t for t in trades if t["pnl"] > 0]
    losses = [t for t in trades if t["pnl"] < 0]
    winRate = round((len(wins) / totalTrades) * 100.0, 2) if totalTrades > 0 else 0.0
    grossProfit = sum(t["pnl"] for t in wins)
    grossLoss = abs(sum(t["pnl"] for t in losses))
    profitFactor = round(grossProfit / grossLoss, 2) if grossLoss > 0 else (9.99 if grossProfit > 0 else 0.0)
    netProfit = round(sum(t["pnl"] for t in trades), 2)
    totalPips = round(sum(t["pips"] for t in trades), 1)

    eq = initialCapital
    peak = initialCapital
    maxDdPct = 0.0
    equityCurve = []
    for t in trades:
        eq += t["pnl"]
        if eq > peak:
            peak = eq
        dd = ((peak - eq) / peak) * 100.0 if peak > 0 else 0.0
        if dd > maxDdPct:
            maxDdPct = dd
        equityCurve.append({"date": t["exitDate"], "equity": round(eq, 2)})

    # Estado actual
    lastClose = float(closeVals[-1])
    lastTenkan = float(tenkanArr[-1]) if not np.isnan(tenkanArr[-1]) else lastClose
    lastKijun = float(kijunArr[-1]) if not np.isnan(kijunArr[-1]) else lastClose
    lastSpanA = float(spanAArr[-1]) if not np.isnan(spanAArr[-1]) else lastClose
    lastSpanB = float(spanBArr[-1]) if not np.isnan(spanBArr[-1]) else lastClose
    lastAtr = float(atrArr[-1]) if not np.isnan(atrArr[-1]) else 0.0
    lastHtf = str(htfVals[-1])

    kumoTopNow = max(lastSpanA, lastSpanB)
    kumoBotNow = min(lastSpanA, lastSpanB)
    if lastClose > kumoTopNow:
        kumoPos = "SOBRE KUMO"
    elif lastClose < kumoBotNow:
        kumoPos = "BAJO KUMO"
    else:
        kumoPos = "EN KUMO (NEUTRAL)"

    kumoColor = "ALCISTA" if lastSpanA >= lastSpanB else "BAJISTA"
    tkCross = "ALCISTA" if lastTenkan > lastKijun else ("BAJISTA" if lastTenkan < lastKijun else "NEUTRAL")

    if kumoPos == "SOBRE KUMO" and tkCross == "ALCISTA" and kumoColor == "ALCISTA":
        trendState = "ALCISTA CONFIRMADA"
    elif kumoPos == "BAJO KUMO" and tkCross == "BAJISTA" and kumoColor == "BAJISTA":
        trendState = "BAJISTA CONFIRMADA"
    else:
        trendState = f"CONSOLIDACIÓN ({kumoPos})"

    currentState = {
        "symbol": symbol,
        "timeframe": timeframe,
        "close": round(lastClose, 5),
        "tenkan": round(lastTenkan, 5),
        "kijun": round(lastKijun, 5),
        "spanA": round(lastSpanA, 5),
        "spanB": round(lastSpanB, 5),
        "kumoPosition": kumoPos,
        "kumoColor": kumoColor,
        "tkAlignment": tkCross,
        "htfTrend": lastHtf,
        "trendState": trendState,
        "atr14": round(lastAtr, 5),
        "activeSignal": signals[-1] if (signals and signals[-1].get("exitReason") is None) else None,
        "lastSignal": signals[-1] if signals else None
    }

    indicators = {
        "tenkan": [None if np.isnan(x) else round(float(x), 5) for x in tenkanArr],
        "kijun": [None if np.isnan(x) else round(float(x), 5) for x in kijunArr],
        "spanA": [None if np.isnan(x) else round(float(x), 5) for x in spanAArr],
        "spanB": [None if np.isnan(x) else round(float(x), 5) for x in spanBArr]
    }

    return {
        "currentState": currentState,
        "indicators": indicators,
        "signals": signals,
        "trades": trades,
        "metrics": {
            "totalTrades": totalTrades,
            "winningTrades": len(wins),
            "losingTrades": len(losses),
            "winRate": winRate,
            "profitFactor": profitFactor,
            "netProfit": netProfit,
            "maxDrawdownPct": round(maxDdPct, 2),
            "totalPips": totalPips
        },
        "equityCurve": equityCurve
    }


# ==============================================================================
# CACHÉ Y LOOP AUTÓNOMO DEL MICROSERVICIO ICHIMOKU
# ==============================================================================
_ichimokuCacheLock = _threading.Lock()
_ichimokuAnalysisCache: Dict[tuple, Dict[str, Any]] = {}
_failedIchiCooldown: Dict[tuple, float] = {}
_lastLogIchi: Dict[tuple, float] = {}


def _shouldLogIchi(idCuenta: int, symbol: str, interval: float = 60.0) -> bool:
    now = time.time()
    key = (idCuenta, symbol)
    if now - _lastLogIchi.get(key, 0.0) >= interval:
        _lastLogIchi[key] = now
        return True
    return False


def _getCachedIchiAnalysis(df: pd.DataFrame, symbol: str, timeframe: str, rec: Dict[str, Any]) -> Dict[str, Any]:
    lastTs = str(df.index[-1]) if (df is not None and not df.empty) else ""
    key = (
        symbol, timeframe,
        int(rec.get("tenkanPeriod") or 9),
        int(rec.get("kijunPeriod") or 26),
        int(rec.get("senkouPeriod") or 52),
        int(rec.get("displacement") or 26),
        float(rec.get("minRr") or 1.5),
        bool(rec.get("usarFiltroHtf", True)),
        bool(rec.get("usarFiltroBb", False)),
        bool(rec.get("usarBreakEven", True)),
        bool(rec.get("usarTSL", False))
    )
    with _ichimokuCacheLock:
        cached = _ichimokuAnalysisCache.get(key)
        if cached and cached.get("lastTs") == lastTs:
            return cached["data"]

    data = calculateIchimokuAnalysis(
        df=df,
        symbol=symbol,
        timeframe=timeframe,
        tenkanPeriod=int(rec.get("tenkanPeriod") or 9),
        kijunPeriod=int(rec.get("kijunPeriod") or 26),
        senkouPeriod=int(rec.get("senkouPeriod") or 52),
        displacement=int(rec.get("displacement") or 26),
        minRr=float(rec.get("minRr") or 1.5),
        usarFiltroHtf=bool(rec.get("usarFiltroHtf", True)),
        usarFiltroBb=bool(rec.get("usarFiltroBb", False)),
        usarBreakEven=bool(rec.get("usarBreakEven", True)),
        usarTSL=bool(rec.get("usarTSL", False))
    )
    with _ichimokuCacheLock:
        _ichimokuAnalysisCache[key] = {"lastTs": lastTs, "data": data}
    return data


_FOREX_ICHI_OPEN_TICKETS_CACHE: Dict[int, tuple] = {}


def _reconcileBrokerClosedIchiTrades(dbSession, idCuenta: int, symbol: str, openTrades: list) -> list:
    """
    Detecta cierres ejecutados automáticamente del lado de FOREX.com (ej. Stop Loss o Take Profit nativo)
    para posiciones ICHIMOKU abiertas, evitando que queden huérfanas como OPEN en ATALAia.
    Solo opera sobre tickets numéricos de FOREX.com y solo cierra en BD cuando /order/tradehistory confirma el cierre.
    """
    if not openTrades:
        return openTrades
    now_dt = datetime.now()
    forex_candidates = []
    for tr in openTrades:
        tk = str(tr.get("ticketId") or "").strip()
        if not tk or not tk.isdigit():
            continue
        ot = tr.get("openTime")
        if ot and isinstance(ot, datetime) and (now_dt - ot).total_seconds() < 45:
            continue
        forex_candidates.append((tr, tk))
    if not forex_candidates:
        return openTrades

    closed_ids = set()
    try:
        import re as _re
        import httpx as _httpx
        from backend.api.routes import _get_account_forex_config

        now_ts = time.time()
        cached = _FOREX_ICHI_OPEN_TICKETS_CACHE.get(int(idCuenta))
        open_set = None
        sess_info = None
        if cached and (now_ts - cached[0]) < 45.0:
            open_set = cached[1]
            sess_info = cached[2]
        else:
            cfg = _get_account_forex_config(int(idCuenta), dbSession)
            if cfg and cfg.get("username") and cfg.get("password"):
                with _httpx.Client(timeout=8.0) as cli:
                    sr = cli.post(
                        f"{cfg['api_url']}/session",
                        json={"UserName": cfg["username"], "Password": cfg["password"], "AppKey": cfg["app_key"] or "1"},
                        headers={"Content-Type": "application/json"},
                    )
                    if sr.status_code == 200 and sr.json().get("Session"):
                        tok = sr.json()["Session"]
                        hdr = {"UserName": cfg["username"], "Session": tok, "Content-Type": "application/json"}
                        acc = cli.get(f"{cfg['api_url']}/useraccount/ClientAndTradingAccount", headers=hdr).json()
                        tas = acc.get("TradingAccounts") or []
                        if tas:
                            ta_id = tas[0]["TradingAccountId"]
                            op_res = cli.get(f"{cfg['api_url']}/order/openpositions?TradingAccountId={ta_id}", headers=hdr)
                            if op_res.status_code == 200:
                                open_set = {str(p.get("OrderId")) for p in (op_res.json().get("OpenPositions") or []) if p.get("OrderId")}
                                sess_info = {"api_url": cfg["api_url"], "hdr": hdr, "ta_id": ta_id}
                                _FOREX_ICHI_OPEN_TICKETS_CACHE[int(idCuenta)] = (now_ts, open_set, sess_info)

        if open_set is not None and sess_info:
            missing = [(tr, tk) for (tr, tk) in forex_candidates if tk not in open_set]
            if missing:
                with _httpx.Client(timeout=8.0) as cli:
                    th_res = cli.get(
                        f"{sess_info['api_url']}/order/tradehistory?TradingAccountId={sess_info['ta_id']}&MaxResults=80",
                        headers=sess_info["hdr"],
                    )
                    history = (th_res.json().get("TradeHistory") or []) if th_res.status_code == 200 else []
                for tr, tk in missing:
                    tk_int = int(tk)
                    close_row = None
                    for h in history:
                        oids = h.get("OpeningOrderIds") or []
                        if tk_int in oids and int(h.get("OrderId") or 0) != tk_int:
                            close_row = h
                            break
                    if not close_row:
                        continue
                    exit_px = float(close_row.get("Price") or 0.0)
                    realised_pnl = float(close_row.get("RealisedPnl") or 0.0)
                    close_dt = now_dt
                    raw_exec = str(close_row.get("ExecutedDateTimeUtc") or "")
                    m_ms = _re.search(r"/Date\((\d+)\)/", raw_exec)
                    if m_ms:
                        try:
                            import pytz as _pytz
                            utc_dt = datetime.fromtimestamp(int(m_ms.group(1)) / 1000.0, tz=_pytz.UTC)
                            close_dt = utc_dt.astimezone(_pytz.timezone("America/Mexico_City")).replace(tzinfo=None)
                        except Exception:
                            close_dt = now_dt
                    margin_rel = float(tr.get("margin_used") or 0.0)
                    dbSession.execute(text("""
                        UPDATE trades SET status = 'CLOSED', exitPrice = :epx, pnl = :pnl, closeTime = :ct
                        WHERE idTrade = :idt AND status = 'OPEN'
                    """), {"epx": exit_px, "pnl": round(realised_pnl, 2), "ct": close_dt, "idt": tr["idTrade"]})
                    dbSession.execute(text("""
                        UPDATE cuenta SET Capital = COALESCE(Capital, 0) + :delta WHERE idCuenta = :idc
                    """), {"delta": round(margin_rel + realised_pnl, 2), "idc": idCuenta})
                    dbSession.commit()
                    closed_ids.add(tr["idTrade"])
                    logger.info(
                        f"🔄 [ICHIMOKU SL-SYNC FOREX] Trade #{tr['idTrade']} ({symbol}, ticket={tk}) cerrado por bróker "
                        f"@ {exit_px} | PnL={realised_pnl:+.2f} USD | Margen liberado=${margin_rel:.2f} | Cuenta #{idCuenta}"
                    )
    except Exception as ex:
        logger.debug(f"⚠️ [ICHIMOKU SL-SYNC FOREX] Error Cuenta #{idCuenta} {symbol}: {ex}")

    if closed_ids:
        return [tr for tr in openTrades if tr["idTrade"] not in closed_ids]
    return openTrades


def evaluateSingleIchimoku(dbSession, rec: Dict[str, Any]) -> None:
    from backend.services.microSniper import isMarketOpenForSymbol, isDividendShortRestricted
    from backend.services.microCart import isWeekendClosingWindow

    idCuenta = int(rec["idCuenta"])
    symbol = str(rec["symbol"])
    timeframe = str(rec.get("Temporalidad") or "15min")
    operar = bool(rec.get("operar", False))
    usarBreakEven = bool(rec.get("usarBreakEven", True))
    usarTSL = bool(rec.get("usarTSL", False))

    openTrades = dbSession.execute(text("""
        SELECT idTrade, symbol, direction, entryPrice, stopLoss, takeProfit, size,
               isBreakEven, margin_used, strategy, ticketId, openTime, setup
        FROM trades
        WHERE idCuenta = :idc
          AND UPPER(strategy) LIKE '%%ICHIMOKU%%'
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()

    if openTrades:
        prevCount = len(openTrades)
        openTrades = _reconcileBrokerClosedIchiTrades(dbSession, idCuenta, symbol, list(openTrades))
        if len(openTrades) < prevCount and not openTrades:
            if str(rec.get("accionCierre") or "Continua").strip().lower() == "para":
                dbSession.execute(text("UPDATE userICHIMOKU SET operar = 0 WHERE id = :iid"), {"iid": rec["id"]})
                dbSession.commit()
            return

    if not openTrades and not operar:
        return
    isIntradayTf = str(timeframe or "").strip().lower() in ("1min", "5min", "15min", "30min", "1m", "5m", "15m", "30m")
    nowUtc = datetime.now(timezone.utc)
    from backend.services.holidayService import isHolidayEveClosingWindow
    isFridayPreCloseWindow = bool(openTrades and isIntradayTf and ((nowUtc.weekday() == 4 and nowUtc.hour == 21) or isHolidayEveClosingWindow()) and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession))
    if not isMarketOpenForSymbol(symbol) and not isFridayPreCloseWindow:
        return

    df = fetchIchimokuCandlesHistory(symbol=symbol, timeframe=timeframe, days=30, limit=1800)
    if df is None or df.empty or len(df) < 80:
        return

    currentPx = float(df["close"].iloc[-1])

    # Gestionar posición abierta
    if openTrades:
        firstTr = openTrades[0]
        direction = str(firstTr["direction"]).upper()
        isLong = (direction in ("LONG", "LARGO", "BUY"))
        entryPx = float(firstTr["entryPrice"] or currentPx)
        slPx = float(firstTr["stopLoss"]) if firstTr["stopLoss"] is not None else None
        tpPx = float(firstTr["takeProfit"]) if firstTr["takeProfit"] is not None else None
        isBe = bool(firstTr["isBreakEven"])

        livePx = None
        usedBrokerPx = False
        highVal = float(df["high"].iloc[-1])
        lowVal = float(df["low"].iloc[-1])
        try:
            from backend.api.routes import get_forex_live_price, get_live_price_from_mt5
            fxPx = get_forex_live_price(symbol, idCuenta=idCuenta, db=dbSession)
            if fxPx and fxPx > 0:
                livePx = float(fxPx)
                usedBrokerPx = True
                currentPx = livePx
                # En símbolos con basis fuerte entre MT5 y FOREX.com (petróleo), usar solo precio broker
                cleanSym = symbol.replace("/", "").replace("_", "").upper()
                if cleanSym in ("XBRUSD", "BRNUSD", "XTIUSD", "WTIUSD"):
                    highVal = livePx
                    lowVal = livePx
                else:
                    highVal = max(highVal, livePx)
                    lowVal = min(lowVal, livePx)
            else:
                livePx = get_live_price_from_mt5(symbol, direction=direction)
                if livePx and livePx > 0:
                    currentPx = float(livePx)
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
            kPer = int(rec.get("kijunPeriod") or 26)
            kSeries = (df["high"].rolling(window=kPer).max() + df["low"].rolling(window=kPer).min()) / 2.0
            cand = float(kSeries.iloc[-1]) if not pd.isna(kSeries.iloc[-1]) else slPx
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
                from backend.api.routes import get_forex_live_price, get_live_price_from_mt5
                time.sleep(1.0)
                if usedBrokerPx:
                    confirmPx = get_forex_live_price(symbol, idCuenta=idCuenta, db=dbSession)
                else:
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
            logger.info(f"☁️ [ICHIMOKU] Cerrando #{firstTr['idTrade']} {symbol}: {exitReason}")
            for tr in openTrades:
                execute_single_asset_close(
                    dbSession=dbSession, idCuenta=idCuenta, tradeRow=dict(tr),
                    strategy=STRATEGY_NAME, exitPrice=exitFillPx,
                    closeReason=f"Cierre ICHIMOKU ({exitReason})"
                )
            _failedIchiCooldown[(idCuenta, symbol)] = time.time() + 180.0
            if str(rec.get("accionCierre") or "Continua").strip().lower() == "para":
                dbSession.execute(text("UPDATE userICHIMOKU SET operar = 0 WHERE id = :iid"), {"iid": rec["id"]})
                dbSession.commit()
        return

    # Evaluar nueva señal Ichimoku
    if operar:
        if isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            return
        from backend.services.holidayService import isHolidayEntryBlocked
        isHolBlocked, _ = isHolidayEntryBlocked()
        if isHolBlocked:
            return
        if time.time() < _failedIchiCooldown.get((idCuenta, symbol), 0.0):
            return

        resAnalysis = _getCachedIchiAnalysis(df, symbol, timeframe, rec)
        signals = resAnalysis.get("signals", [])
        if not signals:
            if _shouldLogIchi(idCuenta, symbol, 60.0):
                st = (resAnalysis.get("currentState") or {}).get("trendState", "Sin señal")
                logger.info(f"☁️ [ICHIMOKU] Cuenta {idCuenta} | {symbol} ({timeframe}) | Px={currentPx:.5f} | {st}")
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
        multRiesgo = max(0.1, float(rec.get("multiplicadorRiesgo") or 1.0))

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
        logger.info(f"☁️ [ICHIMOKU] DISPARO {directionStr} en {symbol} ({timeframe}) | Px={entryPx:.5f} | SL={slPrice:.5f} | TP={tpPrice:.5f} | Units={units:g} | Cuenta #{idCuenta}")

        resEntry = execute_single_asset_entry(
            dbSession=dbSession, idCuenta=idCuenta, strategy=STRATEGY_NAME,
            setup=f"ICHIMOKU {timeframe.upper()}", symbol=symbol, direction=directionStr,
            timeframe=timeframe, size=units, price=entryPx, sl=slPrice, tp=tpPrice,
            margenPct=margenPct, comment=f"ICHIMOKU {directionStr} ({timeframe})",
            signalType="ICHIMOKU", candleDt=datetime.now()
        )
        if not resEntry.get("success"):
            _failedIchiCooldown[(idCuenta, symbol)] = time.time() + 120.0
            logger.error(f"❌ [ICHIMOKU] Error ejecutando orden Cuenta #{idCuenta} {symbol}: {resEntry.get('error')}")


def processIchimokuForAccount(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        try:
            from backend.services.genericStrategyRuntime import reconcile_broker_closed_trades
            reconcile_broker_closed_trades(db, idCuenta, "ICHIMOKU", logger)
        except Exception as exRec:
            logger.debug(f"[ICHIMOKU] Reconcile skip Cuenta #{idCuenta}: {exRec}")
        sql = text("""
            SELECT i.id, i.idUsuario, i.idCuenta, i.symbol, i.Temporalidad, i.periodo,
                   i.tenkanPeriod, i.kijunPeriod, i.senkouPeriod, i.displacement,
                   i.minRr, i.usarFiltroHtf, i.usarFiltroBb, i.operar, i.accionCierre,
                   i.tipoCierre, i.usarBreakEven, i.usarTSL, i.multiplicadorRiesgo
            FROM userICHIMOKU i
            JOIN cuenta c ON i.idCuenta = c.idCuenta
            WHERE i.idCuenta = :idc AND (i.borrado = 0 OR i.borrado IS NULL) AND c.Activo = 1
              AND (i.operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = i.idCuenta
                    AND UPPER(t.strategy) LIKE '%%ICHIMOKU%%'
                    AND (t.symbol = i.symbol OR t.setup = i.symbol)
                    AND t.status = 'OPEN'
              ))
            ORDER BY i.operar DESC, i.id ASC
        """)
        records = db.execute(sql, {"idc": idCuenta}).mappings().fetchall()
        from backend.services.genericStrategyRuntime import sort_configs_by_entry_priority
        records = sort_configs_by_entry_priority(db, idCuenta, "ICHIMOKU", records)
        for rec in records:
            try:
                evaluateSingleIchimoku(db, dict(rec))
            except Exception as exSingle:
                logger.error(f"❌ [ICHIMOKU] Error evaluando {rec.get('symbol')} (Cuenta {idCuenta}): {exSingle}", exc_info=True)
            time.sleep(0.3)
    except Exception as exAcc:
        logger.error(f"❌ [ICHIMOKU] Error procesando Cuenta #{idCuenta}: {exAcc}", exc_info=True)
    finally:
        db.close()


def main() -> None:
    import fcntl
    from concurrent.futures import ThreadPoolExecutor

    lock_file = open("/tmp/microIchimoku.lock", "w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (IOError, BlockingIOError):
        print("⚠️ Ya existe una instancia de microIchimoku en ejecución. Abortando.")
        sys.exit(0)

    logger.info("==========================================================")
    logger.info("🚀 Iniciando Microservicio ICHIMOKU (microIchimoku.py)")
    logger.info("☁️ Motor Kinko Hyo: Nube Kumo + Doble Kumo HTF + Kijun SL")
    logger.info("==========================================================")

    executor = ThreadPoolExecutor(max_workers=10, thread_name_prefix="IchimokuWorker")

    while True:
        db = SessionLocal()
        try:
            sqlAccounts = text("""
                SELECT DISTINCT i.idCuenta
                FROM userICHIMOKU i
                JOIN cuenta c ON i.idCuenta = c.idCuenta
                WHERE (i.borrado = 0 OR i.borrado IS NULL) AND c.Activo = 1
                  AND (i.operar = 1 OR EXISTS (
                      SELECT 1 FROM trades t
                      WHERE t.idCuenta = i.idCuenta
                        AND UPPER(t.strategy) LIKE '%%ICHIMOKU%%'
                        AND (t.symbol = i.symbol OR t.setup = i.symbol)
                        AND t.status = 'OPEN'
                  ))
                ORDER BY i.idCuenta ASC
            """)
            activeAccountIds = [int(r[0]) for r in db.execute(sqlAccounts).fetchall()]
        except Exception as exMain:
            logger.error(f"❌ [ICHIMOKU] Error consultando cuentas activas: {exMain}", exc_info=True)
            activeAccountIds = []
        finally:
            db.close()

        if activeAccountIds:
            futures = [executor.submit(processIchimokuForAccount, accId) for accId in activeAccountIds]
            for f in futures:
                try:
                    f.result(timeout=120.0)
                except Exception as exFut:
                    logger.error(f"❌ [ICHIMOKU] Excepción en hilo de cuenta: {exFut}")

        time.sleep(6.0)


if __name__ == "__main__":
    main()
