#!/usr/bin/env python3
"""
Microservicio Autónomo de Estrategia VWAP (EMA 9/21 + VWAP de Sesión + ADX Momentum)
====================================================================================
Implementa la estrategia institucional de 4 pasos:
  1. Cruce de tendencia: EMA Rápida (9) cruza sobre/bajo EMA Lenta (21).
  2. Sesgo institucional: Precio de cierre sobre/bajo EMA Rápida y VWAP de sesión.
  3. Fuerza de tendencia: ADX(14) >= minAdx (20 por defecto) en la vela de confirmación.
  4. Gatillo de entrada: La siguiente vela rompe el máximo (LARGO) o mínimo (CORTO)
     de la vela de confirmación.

Gestión de riesgo:
  - SL estructural en el extremo de la vela de confirmación / EMA lenta (con piso ATR).
  - TP por relación Riesgo/Beneficio (minRr).
  - Break-Even automático al 50% de recorrido hacia TP (opcional).
  - Trailing Stop Loss opcional siguiendo la EMA lenta.
  - Cierre híbrido de viernes: solo intradía (5m/15m/30m) cierra a las 15:30 CDMX;
    1h/4h/1d swing permanecen abiertas durante el fin de semana.
  - Auto-sync de cierres ejecutados por FOREX.com y monitoreo con precio real del bróker.
"""

import os
import re
import sys
import time
import logging
import threading
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple

import numpy as np
import pandas as pd
import pytz
from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from backend.services.trade_executor import (
    calculate_margin,
    check_account_margin_health,
    execute_single_asset_entry,
    execute_single_asset_close,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("microVwap")

STRATEGY_NAME = "VWAP"

_vwapLogTimestamps: Dict[Tuple[int, str], float] = {}
_vwapCooldown: Dict[Tuple[int, str], float] = {}
_vwapAnalysisCache: Dict[Tuple[str, str, int, int, int, float, float, int, bool, bool, str], Tuple[float, Dict[str, Any]]] = {}
_vwapCacheLock = threading.Lock()
_FOREX_VWAP_OPEN_TICKETS_CACHE: Dict[int, tuple] = {}


def _getPipMultiplier(symbol: str) -> float:
    s = (symbol or "").upper().replace("/", "").replace("_", "")
    if "JPY" in s:
        return 100.0
    if any(k in s for k in ("XAU", "XAG", "XTI", "XBR", "BTC", "ETH", "NAS", "SPX", "US30", "SPY")):
        return 10.0
    if s in ("APPLE", "NVIDIA", "GOOGLE", "AMAZON", "TESLA", "MSFT", "AMD", "QCOMM", "EWW", "COFFEE", "CORN"):
        return 100.0
    return 10000.0


def fetchVwapCandlesHistory(
    symbol: str,
    timeframe: str = "15min",
    days: int = 60,
    limit: int = 3500,
) -> pd.DataFrame:
    from backend.services.microSniper import fetchSniperCandlesHistory
    return fetchSniperCandlesHistory(symbol=symbol, timeframe=timeframe, days=days, limitBars=limit)


def _computeVwapIndicators(
    df: pd.DataFrame,
    emaFast: int = 9,
    emaSlow: int = 21,
    adxPeriod: int = 14,
) -> Tuple[pd.Series, pd.Series, pd.Series, pd.Series, pd.Series]:
    h = df["high"].astype(float)
    l = df["low"].astype(float)
    c = df["close"].astype(float)

    ef = c.ewm(span=max(2, int(emaFast)), adjust=False).mean()
    es = c.ewm(span=max(3, int(emaSlow)), adjust=False).mean()

    # VWAP de sesión diaria (resetea cada día calendario)
    tp = (h + l + c) / 3.0
    if "volume" in df.columns:
        vol = pd.to_numeric(df["volume"], errors="coerce").fillna(1.0)
        vol = vol.where(vol > 0, 1.0)
    else:
        vol = pd.Series(1.0, index=df.index)

    try:
        dayKey = df.index.strftime("%Y-%m-%d")
    except Exception:
        dayKey = pd.to_datetime(df.index).strftime("%Y-%m-%d")

    cumPv = (tp * vol).groupby(dayKey).cumsum()
    cumVol = vol.groupby(dayKey).cumsum().replace(0.0, np.nan)
    vwap = (cumPv / cumVol).bfill().ffill()

    # ADX(adxPeriod) y ATR(adxPeriod)
    per = max(5, int(adxPeriod))
    up = h.diff()
    dn = -l.diff()
    plusDm = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=df.index)
    minusDm = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=df.index)
    tr = pd.concat([(h - l), (h - c.shift(1)).abs(), (l - c.shift(1)).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1.0 / per, adjust=False).mean()
    atrSafe = atr.replace(0.0, np.nan)
    plusDi = 100.0 * plusDm.ewm(alpha=1.0 / per, adjust=False).mean() / atrSafe
    minusDi = 100.0 * minusDm.ewm(alpha=1.0 / per, adjust=False).mean() / atrSafe
    diSum = (plusDi + minusDi).replace(0.0, np.nan)
    dx = 100.0 * (plusDi - minusDi).abs() / diSum
    adx = dx.ewm(alpha=1.0 / per, adjust=False).mean().fillna(0.0)
    atr = atr.bfill().ffill().fillna(0.0)

    return ef, es, vwap, adx, atr


def calculateVwapAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str = "15min",
    emaFast: int = 9,
    emaSlow: int = 21,
    adxPeriod: int = 14,
    minAdx: float = 20.0,
    minRr: float = 2.0,
    maxCrossAge: int = 12,
    usarBreakEven: bool = True,
    usarTSL: bool = False,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
) -> Dict[str, Any]:
    if df is None or df.empty or len(df) < max(40, emaSlow + 15):
        return {
            "indicators": {"emaFast": [], "emaSlow": [], "vwap": [], "adx": []},
            "signals": [],
            "backtestTrades": [],
            "backtestMetrics": {
                "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                "winRate": 0.0, "netProfit": 0.0, "profitFactor": 0.0,
                "maxDrawdownPct": 0.0, "totalReturnPct": 0.0,
            },
            "currentState": {"trendState": "Datos insuficientes", "adx": 0.0, "vwap": 0.0},
        }

    efS, esS, vwapS, adxS, atrS = _computeVwapIndicators(df, emaFast=emaFast, emaSlow=emaSlow, adxPeriod=adxPeriod)

    opens = df["open"].astype(float).values
    highs = df["high"].astype(float).values
    lows = df["low"].astype(float).values
    closes = df["close"].astype(float).values
    efArr = efS.values
    esArr = esS.values
    vwArr = vwapS.values
    adxArr = adxS.values
    atrArr = atrS.values
    idxList = df.index
    pipMult = _getPipMultiplier(symbol)

    signals: List[Dict[str, Any]] = []
    backtestTrades: List[Dict[str, Any]] = []

    equity = float(initialCapital if initialCapital > 0 else 1000.0)
    peakEquity = equity
    maxDdPct = 0.0
    riskMoneyBase = max(10.0, equity * (float(riskPct or 1.0) / 100.0))

    activeSim: Optional[Dict[str, Any]] = None
    crossUpAge = 999
    crossDnAge = 999
    pendingLong: Optional[Tuple[float, float, int]] = None   # (triggerHigh, slPrice, confirmIdx)
    pendingShort: Optional[Tuple[float, float, int]] = None  # (triggerLow, slPrice, confirmIdx)

    startIdx = max(emaSlow + 5, adxPeriod + 5)

    for i in range(startIdx, len(df)):
        hi = float(highs[i])
        lo = float(lows[i])
        cl = float(closes[i])
        op = float(opens[i])
        ef = float(efArr[i])
        es = float(esArr[i])
        vw = float(vwArr[i])
        adx = float(adxArr[i])
        atr = float(atrArr[i])
        pef = float(efArr[i - 1])
        pes = float(esArr[i - 1])

        if pef <= pes and ef > es:
            crossUpAge = 0
        else:
            crossUpAge += 1

        if pef >= pes and ef < es:
            crossDnAge = 0
        else:
            crossDnAge += 1

        tsStr = idxList[i].strftime("%Y-%m-%d %H:%M") if hasattr(idxList[i], "strftime") else str(idxList[i])

        # 1. Gestionar trade simulado activo
        if activeSim is not None:
            isL = activeSim["isLong"]
            ep = activeSim["entryPrice"]
            curSl = activeSim["sl"]
            tp = activeSim["tp"]
            exitPx = None
            exitReason = None

            if isL:
                if usarBreakEven and not activeSim["beDone"]:
                    beTrig = ep + (tp - ep) * 0.50
                    if hi >= beTrig:
                        curSl = max(curSl, ep)
                        activeSim["sl"] = curSl
                        activeSim["beDone"] = True
                if usarTSL and (activeSim["beDone"] or not usarBreakEven):
                    if es > curSl and es < tp:
                        curSl = es
                        activeSim["sl"] = curSl
                if lo <= curSl:
                    exitPx = curSl
                    exitReason = "BREAKEVEN" if (activeSim["beDone"] and abs(curSl - ep) < 1e-8) else ("TRAILING_SL" if curSl > activeSim["origSl"] else "STOP_LOSS")
                elif hi >= tp:
                    exitPx = tp
                    exitReason = "TAKE_PROFIT"
            else:
                if usarBreakEven and not activeSim["beDone"]:
                    beTrig = ep - (ep - tp) * 0.50
                    if lo <= beTrig:
                        curSl = min(curSl, ep)
                        activeSim["sl"] = curSl
                        activeSim["beDone"] = True
                if usarTSL and (activeSim["beDone"] or not usarBreakEven):
                    if es < curSl and es > tp:
                        curSl = es
                        activeSim["sl"] = curSl
                if hi >= curSl:
                    exitPx = curSl
                    exitReason = "BREAKEVEN" if (activeSim["beDone"] and abs(curSl - ep) < 1e-8) else ("TRAILING_SL" if curSl < activeSim["origSl"] else "STOP_LOSS")
                elif lo <= tp:
                    exitPx = tp
                    exitReason = "TAKE_PROFIT"

            if exitPx is not None:
                riskDist = max(1e-9, abs(ep - activeSim["origSl"]))
                rMult = ((exitPx - ep) / riskDist) if isL else ((ep - exitPx) / riskDist)
                pnlUsd = round(riskMoneyBase * rMult, 2)
                pips = round(((exitPx - ep) if isL else (ep - exitPx)) * pipMult, 1)
                equity += pnlUsd
                if equity > peakEquity:
                    peakEquity = equity
                dd = ((peakEquity - equity) / peakEquity * 100.0) if peakEquity > 0 else 0.0
                if dd > maxDdPct:
                    maxDdPct = dd

                backtestTrades.append({
                    "direction": "LARGO" if isL else "CORTO",
                    "entryDate": activeSim["entryDate"],
                    "exitDate": tsStr,
                    "entryPriceA": round(ep, 5),
                    "exitPriceA": round(exitPx, 5),
                    "stopLoss": round(activeSim["origSl"], 5),
                    "takeProfit": round(tp, 5),
                    "pipsA": pips,
                    "pnlUsd": pnlUsd,
                    "exitReason": exitReason,
                })
                activeSim = None
            continue

        # 2. Evaluar ruptura de la vela de confirmación (Paso 4)
        triggered = False
        if pendingLong is not None:
            trigHi, slLvl, confIdx = pendingLong
            pendingLong = None
            if hi > trigHi and trigHi > slLvl and (trigHi - slLvl) >= max(1e-6, 0.20 * atr):
                risk = trigHi - slLvl
                tpLvl = trigHi + risk * float(minRr)
                signals.append({
                    "datetime": tsStr,
                    "direction": "LARGO",
                    "entryPrice": round(trigHi, 5),
                    "stopLoss": round(slLvl, 5),
                    "takeProfit": round(tpLvl, 5),
                    "adx": round(adx, 2),
                    "vwap": round(vw, 5),
                })
                activeSim = {
                    "isLong": True, "entryDate": tsStr, "entryPrice": trigHi,
                    "sl": slLvl, "origSl": slLvl, "tp": tpLvl, "beDone": False,
                }
                triggered = True

        if not triggered and pendingShort is not None:
            trigLo, slLvl, confIdx = pendingShort
            pendingShort = None
            if lo < trigLo and slLvl > trigLo and (slLvl - trigLo) >= max(1e-6, 0.20 * atr):
                risk = slLvl - trigLo
                tpLvl = trigLo - risk * float(minRr)
                signals.append({
                    "datetime": tsStr,
                    "direction": "CORTO",
                    "entryPrice": round(trigLo, 5),
                    "stopLoss": round(slLvl, 5),
                    "takeProfit": round(tpLvl, 5),
                    "adx": round(adx, 2),
                    "vwap": round(vw, 5),
                })
                activeSim = {
                    "isLong": False, "entryDate": tsStr, "entryPrice": trigLo,
                    "sl": slLvl, "origSl": slLvl, "tp": tpLvl, "beDone": False,
                }
                triggered = True

        if triggered:
            continue

        # 3. Detectar vela de confirmación (Pasos 1 + 2 + 3)
        if crossUpAge <= int(maxCrossAge) and ef > es and cl > ef and cl > vw and adx >= float(minAdx) and cl > op:
            slCand = min(lo, es) - (0.15 * atr)
            pendingLong = (hi, slCand, i)
        elif crossDnAge <= int(maxCrossAge) and ef < es and cl < ef and cl < vw and adx >= float(minAdx) and cl < op:
            slCand = max(hi, es) + (0.15 * atr)
            pendingShort = (lo, slCand, i)

    totalTrades = len(backtestTrades)
    winTrades = sum(1 for t in backtestTrades if t["pnlUsd"] > 0)
    lossTrades = sum(1 for t in backtestTrades if t["pnlUsd"] < 0)
    grossProfit = sum(t["pnlUsd"] for t in backtestTrades if t["pnlUsd"] > 0)
    grossLoss = abs(sum(t["pnlUsd"] for t in backtestTrades if t["pnlUsd"] < 0))
    netProfit = round(sum(t["pnlUsd"] for t in backtestTrades), 2)
    winRate = round((winTrades / totalTrades) * 100.0, 2) if totalTrades > 0 else 0.0
    pf = round(grossProfit / grossLoss, 2) if grossLoss > 0 else (round(grossProfit, 2) if grossProfit > 0 else 0.0)
    retPct = round((netProfit / initialCapital) * 100.0, 2) if initialCapital > 0 else 0.0

    lastCl = float(closes[-1])
    lastEf = float(efArr[-1])
    lastEs = float(esArr[-1])
    lastVw = float(vwArr[-1])
    lastAdx = float(adxArr[-1])
    if lastEf > lastEs and lastCl > lastVw and lastAdx >= float(minAdx):
        trendLabel = f"Alcista Fuerte (ADX {lastAdx:.1f})"
    elif lastEf < lastEs and lastCl < lastVw and lastAdx >= float(minAdx):
        trendLabel = f"Bajista Fuerte (ADX {lastAdx:.1f})"
    elif lastAdx < float(minAdx):
        trendLabel = f"Lateral / Sin Momentum (ADX {lastAdx:.1f} < {minAdx:g})"
    else:
        trendLabel = f"En Transición (ADX {lastAdx:.1f})"

    return {
        "indicators": {
            "emaFast": [round(float(x), 5) if not np.isnan(x) else None for x in efArr],
            "emaSlow": [round(float(x), 5) if not np.isnan(x) else None for x in esArr],
            "vwap": [round(float(x), 5) if not np.isnan(x) else None for x in vwArr],
            "adx": [round(float(x), 2) if not np.isnan(x) else None for x in adxArr],
        },
        "signals": signals,
        "backtestTrades": backtestTrades,
        "backtestMetrics": {
            "totalTrades": totalTrades,
            "winningTrades": winTrades,
            "losingTrades": lossTrades,
            "winRate": winRate,
            "netProfit": netProfit,
            "profitFactor": pf,
            "maxDrawdownPct": round(maxDdPct, 2),
            "totalReturnPct": retPct,
        },
        "currentState": {
            "trendState": trendLabel,
            "emaFast": round(lastEf, 5),
            "emaSlow": round(lastEs, 5),
            "vwap": round(lastVw, 5),
            "adx": round(lastAdx, 2),
            "pendingSetup": "LARGO" if pendingLong else ("CORTO" if pendingShort else "NINGUNO"),
        },
    }


def _shouldLogVwap(idCuenta: int, symbol: str, interval: float = 60.0) -> bool:
    key = (idCuenta, symbol)
    now = time.time()
    if now - _vwapLogTimestamps.get(key, 0.0) >= interval:
        _vwapLogTimestamps[key] = now
        return True
    return False


def _getCachedVwapAnalysis(df: pd.DataFrame, symbol: str, timeframe: str, rec: Dict[str, Any]) -> Dict[str, Any]:
    lastTs = str(df.index[-1]) if len(df) > 0 else ""
    key = (
        symbol, timeframe,
        int(rec.get("emaFast") or 9),
        int(rec.get("emaSlow") or 21),
        int(rec.get("adxPeriod") or 14),
        round(float(rec.get("minAdx") or 20.0), 2),
        round(float(rec.get("minRr") or 2.0), 2),
        int(rec.get("maxCrossAge") or 12),
        bool(rec.get("usarBreakEven", True)),
        bool(rec.get("usarTSL", False)),
        lastTs,
    )
    now = time.time()
    with _vwapCacheLock:
        hit = _vwapAnalysisCache.get(key)
        if hit and (now - hit[0]) < 45.0:
            return hit[1]
    res = calculateVwapAnalysis(
        df=df, symbol=symbol, timeframe=timeframe,
        emaFast=int(rec.get("emaFast") or 9),
        emaSlow=int(rec.get("emaSlow") or 21),
        adxPeriod=int(rec.get("adxPeriod") or 14),
        minAdx=float(rec.get("minAdx") or 20.0),
        minRr=float(rec.get("minRr") or 2.0),
        maxCrossAge=int(rec.get("maxCrossAge") or 12),
        usarBreakEven=bool(rec.get("usarBreakEven", True)),
        usarTSL=bool(rec.get("usarTSL", False)),
    )
    with _vwapCacheLock:
        if len(_vwapAnalysisCache) > 250:
            _vwapAnalysisCache.clear()
        _vwapAnalysisCache[key] = (now, res)
    return res


def _reconcileBrokerClosedVwapTrades(dbSession, idCuenta: int, symbol: str, openTrades: list) -> list:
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
        import httpx as _httpx
        from backend.api.routes import _get_account_forex_config

        now_ts = time.time()
        cached = _FOREX_VWAP_OPEN_TICKETS_CACHE.get(int(idCuenta))
        open_set, sess_info = (cached[1], cached[2]) if (cached and (now_ts - cached[0]) < 45.0) else (None, None)
        if open_set is None:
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
                                _FOREX_VWAP_OPEN_TICKETS_CACHE[int(idCuenta)] = (now_ts, open_set, sess_info)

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
                    close_row = next(
                        (h for h in history if tk_int in (h.get("OpeningOrderIds") or []) and int(h.get("OrderId") or 0) != tk_int),
                        None,
                    )
                    if not close_row:
                        continue
                    exit_px = float(close_row.get("Price") or 0.0)
                    realised_pnl = float(close_row.get("RealisedPnl") or 0.0)
                    close_dt = now_dt
                    m_ms = re.search(r"/Date\((\d+)\)/", str(close_row.get("ExecutedDateTimeUtc") or ""))
                    if m_ms:
                        try:
                            utc_dt = datetime.fromtimestamp(int(m_ms.group(1)) / 1000.0, tz=pytz.UTC)
                            close_dt = utc_dt.astimezone(pytz.timezone("America/Mexico_City")).replace(tzinfo=None)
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
                        f"🔄 [VWAP SL-SYNC FOREX] Trade #{tr['idTrade']} ({symbol}, ticket={tk}) cerrado por bróker "
                        f"@ {exit_px} | PnL={realised_pnl:+.2f} USD | Cuenta #{idCuenta}"
                    )
    except Exception as ex:
        logger.debug(f"⚠️ [VWAP SL-SYNC FOREX] Error Cuenta #{idCuenta} {symbol}: {ex}")

    if closed_ids:
        return [tr for tr in openTrades if tr["idTrade"] not in closed_ids]
    return openTrades


def evaluateSingleVwap(dbSession, rec: Dict[str, Any]) -> None:
    from backend.services.microSniper import isMarketOpenForSymbol, isDividendShortRestricted
    from backend.services.microCart import isWeekendClosingWindow

    idCuenta = int(rec["idCuenta"])
    symbol = str(rec["symbol"]).strip()
    timeframe = str(rec.get("Temporalidad") or "15min").strip()
    operar = bool(rec.get("operar", False))
    usarBreakEven = bool(rec.get("usarBreakEven", True))
    usarTSL = bool(rec.get("usarTSL", False))

    openTrades = dbSession.execute(text("""
        SELECT idTrade, symbol, direction, entryPrice, stopLoss, takeProfit, size,
               isBreakEven, margin_used, strategy, ticketId, openTime, setup
        FROM trades
        WHERE idCuenta = :idc
          AND UPPER(strategy) LIKE '%%VWAP%%'
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()

    if openTrades:
        prevCount = len(openTrades)
        openTrades = _reconcileBrokerClosedVwapTrades(dbSession, idCuenta, symbol, list(openTrades))
        if len(openTrades) < prevCount and not openTrades:
            if str(rec.get("accionCierre") or "Continua").strip().lower() == "para":
                dbSession.execute(text("UPDATE userVWAP SET operar = 0 WHERE id = :vid"), {"vid": rec["id"]})
                dbSession.commit()
            return

    if not openTrades and not operar:
        return

    isIntradayTf = timeframe.lower() in ("1min", "5min", "15min", "30min", "1m", "5m", "15m", "30m")
    nowUtc = datetime.now(timezone.utc)
    isFridayPreClose = bool(openTrades and isIntradayTf and nowUtc.weekday() == 4 and nowUtc.hour == 21 and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession))
    if not isMarketOpenForSymbol(symbol) and not isFridayPreClose:
        return

    df = fetchVwapCandlesHistory(symbol=symbol, timeframe=timeframe, days=30, limit=1800)
    if df is None or df.empty or len(df) < 50:
        return

    currentPx = float(df["close"].iloc[-1])

    # 1. Gestión de posición abierta
    if openTrades:
        firstTr = openTrades[0]
        direction = str(firstTr["direction"]).upper()
        isLong = direction in ("LONG", "LARGO", "BUY")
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
            emaSlowPer = int(rec.get("emaSlow") or 21)
            emaSlowS = df["close"].astype(float).ewm(span=max(3, emaSlowPer), adjust=False).mean()
            cand = float(emaSlowS.iloc[-1]) if not pd.isna(emaSlowS.iloc[-1]) else slPx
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
                confirmPx = get_forex_live_price(symbol, idCuenta=idCuenta, db=dbSession) if usedBrokerPx else get_live_price_from_mt5(symbol, direction=direction)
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

        if not shouldClose and isIntradayTf and isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            shouldClose = True
            exitReason = "Cierre Preventivo Fin de Semana (Intradía)"
            exitFillPx = currentPx

        if shouldClose:
            logger.info(f"⚡ [VWAP] Cerrando #{firstTr['idTrade']} {symbol}: {exitReason}")
            for tr in openTrades:
                execute_single_asset_close(
                    dbSession=dbSession, idCuenta=idCuenta, tradeRow=dict(tr),
                    strategy=STRATEGY_NAME, exitPrice=exitFillPx,
                    closeReason=f"Cierre VWAP ({exitReason})",
                )
            _vwapCooldown[(idCuenta, symbol)] = time.time() + 180.0
            if str(rec.get("accionCierre") or "Continua").strip().lower() == "para":
                dbSession.execute(text("UPDATE userVWAP SET operar = 0 WHERE id = :vid"), {"vid": rec["id"]})
                dbSession.commit()
        return

    # 2. Evaluar nueva señal VWAP
    if operar:
        if isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            return
        from backend.services.holidayService import isHolidayEntryBlocked
        isHolBlocked, _ = isHolidayEntryBlocked()
        if isHolBlocked:
            return
        if time.time() < _vwapCooldown.get((idCuenta, symbol), 0.0):
            return

        resAnalysis = _getCachedVwapAnalysis(df, symbol, timeframe, rec)
        signals = resAnalysis.get("signals", [])
        if not signals:
            if _shouldLogVwap(idCuenta, symbol, 60.0):
                st = (resAnalysis.get("currentState") or {}).get("trendState", "Sin señal")
                logger.info(f"⚡ [VWAP] Cuenta {idCuenta} | {symbol} ({timeframe}) | Px={currentPx:.5f} | {st}")
            return

        lastSig = signals[-1]
        lastCandleTs = df.index[-1].strftime("%Y-%m-%d %H:%M") if hasattr(df.index[-1], "strftime") else str(df.index[-1])
        prevCandleTs = df.index[-2].strftime("%Y-%m-%d %H:%M") if len(df) >= 2 and hasattr(df.index[-2], "strftime") else ""
        if lastSig.get("datetime") not in (lastCandleTs, prevCandleTs):
            return

        directionStr = str(lastSig["direction"]).upper()
        if directionStr == "CORTO":
            isDivRestr, _ = isDividendShortRestricted(dbSession, symbol)
            if isDivRestr:
                return

        entryPx = float(lastSig["entryPrice"])
        slPrice = float(lastSig["stopLoss"])
        tpPrice = float(lastSig["takeProfit"])

        accRow = dbSession.execute(
            text("SELECT Capital, COALESCE(MargenMinimo, 300.0) AS mm, COALESCE(inversionPorPar, 3.0) AS inv, COALESCE(margenPorcentaje, 3.33) AS mp FROM cuenta WHERE idCuenta = :idc"),
            {"idc": idCuenta},
        ).mappings().first()
        if not accRow:
            return
        capital = float(accRow["Capital"] or 0.0)
        minMarginRequired = float(accRow["mm"] or 300.0)
        invPct = float(accRow["inv"] or 3.0)
        multRiesgo = float(rec.get("multiplicadorRiesgo") or 1.0)
        margenPct = float(accRow["mp"] or 3.33)

        health = check_account_margin_health(dbSession, idCuenta, strategy=STRATEGY_NAME)
        if not health.get("can_open", False):
            return
        equity = float(health.get("equity", capital) or capital)
        availableEquity = float(health.get("available_equity", 0.0) or 0.0)
        totalMargin = float(health.get("total_margin", 0.0) or 0.0)
        bucketCap = float(health.get("bucket_capital", equity) or equity)
        sizingBase = min(equity, bucketCap) if bucketCap > 0 else equity

        specRow = dbSession.execute(
            text("SELECT COALESCE(lotesMinimos, 0.01) AS lm FROM catalogo WHERE REPLACE(nombre, '/', '') = REPLACE(:sym, '/', '') OR nombre = :sym LIMIT 1"),
            {"sym": symbol},
        ).mappings().first()
        minLots = float(specRow["lm"]) if (specRow and specRow["lm"] and float(specRow["lm"]) > 0) else 0.01
        minMargen1Lot = calculate_margin(symbol, minLots, entryPx, margenPct, dbSession)
        if minMargen1Lot <= 0:
            return

        allocationRate = max(0.01, (invPct / 100.0) * multRiesgo)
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
        if units <= 0:
            return

        logger.info(f"⚡ [VWAP] DISPARO {directionStr} en {symbol} ({timeframe}) | Px={entryPx:.5f} | SL={slPrice:.5f} | TP={tpPrice:.5f} | Units={units:g} | Cuenta #{idCuenta}")
        resEntry = execute_single_asset_entry(
            dbSession=dbSession, idCuenta=idCuenta, strategy=STRATEGY_NAME,
            setup=symbol, symbol=symbol, direction=directionStr,
            timeframe=timeframe, size=units, price=entryPx,
            sl=slPrice, tp=tpPrice, margenPct=margenPct,
            comment=f"VWAP {directionStr} ({timeframe})",
            signalType="VWAP", candleDt=datetime.now(),
        )
        if not resEntry.get("success"):
            _vwapCooldown[(idCuenta, symbol)] = time.time() + 120.0
            logger.error(f"❌ [VWAP] Error ejecutando orden Cuenta #{idCuenta} {symbol}: {resEntry.get('error')}")


def processVwapForAccount(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        try:
            from backend.services.genericStrategyRuntime import enforce_pla_alert_auto_disable
            enforce_pla_alert_auto_disable(db, idCuenta, "VWAP", logger)
        except Exception:
            pass
        sql = text("""
            SELECT v.id, v.idUsuario, v.idCuenta, v.symbol, v.Temporalidad, v.periodo,
                   v.emaFast, v.emaSlow, v.adxPeriod, v.minAdx, v.minRr, v.maxCrossAge,
                   v.operar, v.accionCierre, v.tipoCierre, v.usarBreakEven, v.usarTSL,
                   v.multiplicadorRiesgo
            FROM userVWAP v
            JOIN cuenta c ON v.idCuenta = c.idCuenta
            WHERE v.idCuenta = :idc AND (v.borrado = 0 OR v.borrado IS NULL) AND c.Activo = 1
              AND (v.operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = v.idCuenta
                    AND UPPER(t.strategy) LIKE '%%VWAP%%'
                    AND (t.symbol = v.symbol OR t.setup = v.symbol)
                    AND t.status = 'OPEN'
              ))
            ORDER BY v.operar DESC, v.id ASC
        """)
        records = db.execute(sql, {"idc": idCuenta}).mappings().fetchall()
        for rec in records:
            try:
                evaluateSingleVwap(db, dict(rec))
            except Exception as exSingle:
                logger.error(f"❌ [VWAP] Error evaluando {rec.get('symbol')} (Cuenta {idCuenta}): {exSingle}", exc_info=True)
            time.sleep(0.3)
    except Exception as exAcc:
        logger.error(f"❌ [VWAP] Error procesando Cuenta #{idCuenta}: {exAcc}", exc_info=True)
    finally:
        db.close()


def main() -> None:
    import fcntl
    from concurrent.futures import ThreadPoolExecutor

    lock_file = open("/tmp/microVwap.lock", "w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (IOError, BlockingIOError):
        print("⚠️ Ya existe una instancia de microVwap en ejecución. Abortando.")
        sys.exit(0)

    logger.info("==========================================================")
    logger.info("🚀 Iniciando Microservicio VWAP (microVwap.py)")
    logger.info("⚡ Motor Institucional: EMA 9/21 + VWAP Sesión + ADX + Ruptura")
    logger.info("==========================================================")

    executor = ThreadPoolExecutor(max_workers=10, thread_name_prefix="VwapWorker")

    while True:
        db = SessionLocal()
        try:
            sqlAccounts = text("""
                SELECT DISTINCT v.idCuenta
                FROM userVWAP v
                JOIN cuenta c ON v.idCuenta = c.idCuenta
                WHERE (v.borrado = 0 OR v.borrado IS NULL) AND c.Activo = 1
                  AND (v.operar = 1 OR EXISTS (
                      SELECT 1 FROM trades t
                      WHERE t.idCuenta = v.idCuenta
                        AND UPPER(t.strategy) LIKE '%%VWAP%%'
                        AND (t.symbol = v.symbol OR t.setup = v.symbol)
                        AND t.status = 'OPEN'
                  ))
                ORDER BY v.idCuenta ASC
            """)
            activeAccountIds = [int(r[0]) for r in db.execute(sqlAccounts).fetchall()]
        except Exception as exMain:
            logger.error(f"❌ [VWAP] Error consultando cuentas activas: {exMain}", exc_info=True)
            activeAccountIds = []
        finally:
            db.close()

        if activeAccountIds:
            futures = [executor.submit(processVwapForAccount, accId) for accId in activeAccountIds]
            for f in futures:
                try:
                    f.result(timeout=120.0)
                except Exception as exFut:
                    logger.error(f"❌ [VWAP] Excepción en hilo de cuenta: {exFut}")

        time.sleep(6.0)


if __name__ == "__main__":
    main()
