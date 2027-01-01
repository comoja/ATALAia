#!/usr/bin/env python3
"""
===============================================================================
MICROSERVICIO FIBONACCI — Golden Zone Pullback (0.50 – 0.618) | Perfil MODERADO
===============================================================================
Estrategia institucional validada en walk-forward a ciegas (1H y 4H):
  1. Filtro de tendencia macro: EMA(50) > EMA(200) (LARGO) o EMA(50) < EMA(200) (CORTO)
     con confirmación de fuerza ADX(14) >= minAdx.
  2. Fractales 100% causales (confirmados estrictamente tras `pivotLen` velas cerradas,
     cero lookahead) para detectar piernas de impulso >= minImpAtr * ATR(14).
  3. Entrada en retroceso ordenado a la Golden Zone (0.50 – 0.618) con rechazo en cierre
     (sin romper 0.786).
  4. SL estructural debajo/encima de 0.786 ± 0.20 * ATR(14).
  5. TP en extremo previo (0.0, `swing0`) o extensión Fibonacci 1.272 (`ext1272`).
  6. BreakEven en +1.0R y TSL opcional siguiendo EMA(50).
===============================================================================
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from backend.services.microVwap import fetchVwapCandlesHistory
from backend.services.genericStrategyRuntime import (
    drop_unclosed_tail_candle,
    reconcile_broker_closed_trades,
    manage_open_trade_live,
    open_single_asset_trade_with_margin,
    run_strategy_daemon,
    sort_configs_by_entry_priority,
)

STRATEGY_NAME = "FIBONACCI"
TABLE_NAME = "userFIBONACCI"

logger = logging.getLogger("microFibonacci")
if not logger.handlers:
    os.makedirs(os.path.join(rootDir, "logs"), exist_ok=True)
    fh = logging.FileHandler(os.path.join(rootDir, "logs", "microFibonacci.log"), encoding="utf-8")
    fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
    logger.addHandler(fh)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
    logger.addHandler(sh)
    logger.setLevel(logging.INFO)


def _compute_atr_adx(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 14):
    n = len(closes)
    tr = np.zeros(n, dtype=float)
    plus_dm = np.zeros(n, dtype=float)
    minus_dm = np.zeros(n, dtype=float)
    for i in range(1, n):
        hl = highs[i] - lows[i]
        hc = abs(highs[i] - closes[i - 1])
        lc = abs(lows[i] - closes[i - 1])
        tr[i] = max(hl, hc, lc)
        up = highs[i] - highs[i - 1]
        dn = lows[i - 1] - lows[i]
        plus_dm[i] = up if (up > dn and up > 0) else 0.0
        minus_dm[i] = dn if (dn > up and dn > 0) else 0.0
    atr = pd.Series(tr).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(dtype=float)
    pdi = 100.0 * pd.Series(plus_dm).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(dtype=float) / np.maximum(atr, 1e-9)
    mdi = 100.0 * pd.Series(minus_dm).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(dtype=float) / np.maximum(atr, 1e-9)
    dx = 100.0 * np.abs(pdi - mdi) / np.maximum(pdi + mdi, 1e-9)
    adx = pd.Series(dx).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(dtype=float)
    return atr, adx


def calculateFibonacciAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str = "1h",
    pivotLen: int = 5,
    minImpAtr: float = 2.5,
    minAdx: float = 18.0,
    tpMode: str = "swing0",
    minRr: float = 1.3,
    usarBreakEven: bool = True,
    usarTSL: bool = False,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
) -> Dict[str, Any]:
    if df is None or df.empty or len(df) < 220:
        return {
            "indicators": {"ema50": [], "fib50": [], "fib618": [], "fib786": [], "atr14": []},
            "signals": [],
            "backtestTrades": [],
            "backtestMetrics": {
                "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                "winRate": 0.0, "netProfit": 0.0, "profitFactor": 0.0,
                "maxDrawdownPct": 0.0, "totalReturnPct": 0.0,
            },
            "currentState": {"momentum": "NEUTRAL", "atr": 0.0, "adx": 0.0},
        }

    opens = df["open"].astype(float).to_numpy()
    highs = df["high"].astype(float).to_numpy()
    lows = df["low"].astype(float).to_numpy()
    closes = df["close"].astype(float).to_numpy()
    idx_list = df.index.tolist()
    n = len(closes)

    s_c = pd.Series(closes, dtype=float)
    ema50 = s_c.ewm(span=50, adjust=False).mean().to_numpy(dtype=float)
    ema200 = s_c.ewm(span=200, adjust=False).mean().to_numpy(dtype=float)
    atr14, adx14 = _compute_atr_adx(highs, lows, closes, 14)

    piv = max(2, min(12, int(pivotLen or 5)))
    imp_mult = max(1.0, float(minImpAtr or 2.5))
    adx_min = max(5.0, float(minAdx or 18.0))
    rr_min = max(1.1, float(minRr or 1.3))
    tp_m = str(tpMode or "swing0").strip().lower()

    sym_u = symbol.upper()
    pip_mult = 100.0 if ("JPY" in sym_u or "XAG" in sym_u) else (
        1.0 if any(k in sym_u for k in ("BTC", "ETH", "XAU", "US30", "NAS", "SPX", "XTI", "XBR", "AMD", "NV", "TSLA", "TESLA", "APPLE", "AMAZON", "GOOGLE", "META", "MSFT")) else 10000.0
    )

    risk_money_base = max(1.0, float(initialCapital) * (float(riskPct) / 100.0))
    equity = float(initialCapital)
    peak_eq = equity
    max_dd = 0.0

    fib50_arr = np.full(n, np.nan, dtype=float)
    fib618_arr = np.full(n, np.nan, dtype=float)
    fib786_arr = np.full(n, np.nan, dtype=float)

    last_sh = None
    last_sl = None
    active_setup = None
    used_legs = set()
    active_sim = None
    signals: List[Dict[str, Any]] = []
    bt_trades: List[Dict[str, Any]] = []

    start_idx = max(205, piv * 2 + 2)
    for i in range(start_idx, n):
        k = i - piv
        win_h = highs[k - piv : k + piv + 1]
        win_l = lows[k - piv : k + piv + 1]
        if highs[k] == np.max(win_h):
            last_sh = (k, float(highs[k]))
            if last_sl is not None and last_sl[0] < k:
                leg = last_sh[1] - last_sl[1]
                if atr14[i] > 0 and leg >= imp_mult * atr14[i]:
                    lid = ("L", last_sl[0], last_sh[0])
                    if lid not in used_legs:
                        active_setup = {
                            "dir": "LARGO", "s_lo": last_sl[1], "s_hi": last_sh[1],
                            "leg": leg, "lid": lid, "ci": i,
                        }
        if lows[k] == np.min(win_l):
            last_sl = (k, float(lows[k]))
            if last_sh is not None and last_sh[0] < k:
                leg = last_sh[1] - last_sl[1]
                if atr14[i] > 0 and leg >= imp_mult * atr14[i]:
                    lid = ("S", last_sh[0], last_sl[0])
                    if lid not in used_legs:
                        active_setup = {
                            "dir": "CORTO", "s_lo": last_sl[1], "s_hi": last_sh[1],
                            "leg": leg, "lid": lid, "ci": i,
                        }

        if active_setup is not None:
            if active_setup["dir"] == "LARGO":
                fib50_arr[i] = active_setup["s_hi"] - 0.50 * active_setup["leg"]
                fib618_arr[i] = active_setup["s_hi"] - 0.618 * active_setup["leg"]
                fib786_arr[i] = active_setup["s_hi"] - 0.786 * active_setup["leg"]
            else:
                fib50_arr[i] = active_setup["s_lo"] + 0.50 * active_setup["leg"]
                fib618_arr[i] = active_setup["s_lo"] + 0.618 * active_setup["leg"]
                fib786_arr[i] = active_setup["s_lo"] + 0.786 * active_setup["leg"]

        hi, lo, cl, op = float(highs[i]), float(lows[i]), float(closes[i]), float(opens[i])
        av = float(atr14[i])
        ts_str = idx_list[i].strftime("%Y-%m-%d %H:%M") if hasattr(idx_list[i], "strftime") else str(idx_list[i])

        if active_sim is not None:
            is_l = active_sim["isLong"]
            ep = active_sim["entryPrice"]
            cur_sl = active_sim["sl"]
            tp = active_sim["tp"]
            orig_risk = active_sim["riskDist"]
            exit_px = None
            exit_reason = None

            if is_l:
                if lo <= cur_sl:
                    exit_px = cur_sl
                    exit_reason = "BREAKEVEN" if (active_sim["beDone"] and abs(cur_sl - ep) < 1e-8) else ("TRAILING_STOP" if cur_sl > active_sim["origSl"] else "STOP_LOSS")
                elif hi >= tp:
                    exit_px = tp
                    exit_reason = "TAKE_PROFIT"
                else:
                    if usarBreakEven and not active_sim["beDone"] and hi >= ep + orig_risk:
                        cur_sl = max(cur_sl, ep)
                        active_sim["sl"] = cur_sl
                        active_sim["beDone"] = True
                    if usarTSL and active_sim["beDone"] and ema50[i] > cur_sl and ema50[i] < tp:
                        active_sim["sl"] = float(ema50[i])
            else:
                if hi >= cur_sl:
                    exit_px = cur_sl
                    exit_reason = "BREAKEVEN" if (active_sim["beDone"] and abs(cur_sl - ep) < 1e-8) else ("TRAILING_STOP" if cur_sl < active_sim["origSl"] else "STOP_LOSS")
                elif lo <= tp:
                    exit_px = tp
                    exit_reason = "TAKE_PROFIT"
                else:
                    if usarBreakEven and not active_sim["beDone"] and lo <= ep - orig_risk:
                        cur_sl = min(cur_sl, ep)
                        active_sim["sl"] = cur_sl
                        active_sim["beDone"] = True
                    if usarTSL and active_sim["beDone"] and ema50[i] < cur_sl and ema50[i] > tp:
                        active_sim["sl"] = float(ema50[i])

            if exit_px is not None:
                r_mult = ((exit_px - ep) / orig_risk) if is_l else ((ep - exit_px) / orig_risk)
                pnl_usd = round(risk_money_base * r_mult, 2)
                pips = round(((exit_px - ep) if is_l else (ep - exit_px)) * pip_mult, 1)
                equity += pnl_usd
                if equity > peak_eq:
                    peak_eq = equity
                dd = ((peak_eq - equity) / peak_eq * 100.0) if peak_eq > 0 else 0.0
                if dd > max_dd:
                    max_dd = dd
                bt_trades.append({
                    "direction": "LARGO" if is_l else "CORTO",
                    "entryDate": active_sim["entryDate"],
                    "exitDate": ts_str,
                    "entryPriceA": round(ep, 5),
                    "exitPriceA": round(exit_px, 5),
                    "stopLoss": round(active_sim["origSl"], 5),
                    "takeProfit": round(tp, 5),
                    "pipsA": pips,
                    "pnlUsd": pnl_usd,
                    "exitReason": exit_reason,
                })
                active_sim = None
            continue

        if active_setup is None or av <= 0:
            continue
        if i - active_setup["ci"] > 45:
            active_setup = None
            continue

        d = active_setup["dir"]
        s_lo, s_hi, leg = active_setup["s_lo"], active_setup["s_hi"], active_setup["leg"]

        if d == "LARGO":
            f50 = s_hi - 0.50 * leg
            f618 = s_hi - 0.618 * leg
            f786 = s_hi - 0.786 * leg
            if cl < f786 or cl > s_hi:
                active_setup = None
                continue
            if ema50[i] > ema200[i] and adx14[i] >= adx_min and lo <= f50 and lo >= f786 and cl > op and cl >= f618:
                sl_px = f786 - 0.20 * av
                risk = cl - sl_px
                if risk <= 0.25 * av:
                    continue
                tp_px = (s_hi + 0.272 * leg) if tp_m == "ext1272" else s_hi
                if (tp_px - cl) / risk < rr_min:
                    continue
                signals.append({
                    "datetime": ts_str, "direction": "LARGO",
                    "entryPrice": round(cl, 5), "stopLoss": round(sl_px, 5),
                    "takeProfit": round(tp_px, 5), "adx": round(float(adx14[i]), 2),
                })
                active_sim = {
                    "isLong": True, "entryDate": ts_str, "entryPrice": cl,
                    "sl": sl_px, "origSl": sl_px, "tp": tp_px, "riskDist": risk, "beDone": False,
                }
                used_legs.add(active_setup["lid"])
                active_setup = None
        else:
            f50 = s_lo + 0.50 * leg
            f618 = s_lo + 0.618 * leg
            f786 = s_lo + 0.786 * leg
            if cl > f786 or cl < s_lo:
                active_setup = None
                continue
            if ema50[i] < ema200[i] and adx14[i] >= adx_min and hi >= f50 and hi <= f786 and cl < op and cl <= f618:
                sl_px = f786 + 0.20 * av
                risk = sl_px - cl
                if risk <= 0.25 * av:
                    continue
                tp_px = (s_lo - 0.272 * leg) if tp_m == "ext1272" else s_lo
                if (cl - tp_px) / risk < rr_min:
                    continue
                signals.append({
                    "datetime": ts_str, "direction": "CORTO",
                    "entryPrice": round(cl, 5), "stopLoss": round(sl_px, 5),
                    "takeProfit": round(tp_px, 5), "adx": round(float(adx14[i]), 2),
                })
                active_sim = {
                    "isLong": False, "entryDate": ts_str, "entryPrice": cl,
                    "sl": sl_px, "origSl": sl_px, "tp": tp_px, "riskDist": risk, "beDone": False,
                }
                used_legs.add(active_setup["lid"])
                active_setup = None

    total_t = len(bt_trades)
    wins = sum(1 for t in bt_trades if t["pnlUsd"] > 0)
    losses = sum(1 for t in bt_trades if t["pnlUsd"] < 0)
    gross_w = sum(t["pnlUsd"] for t in bt_trades if t["pnlUsd"] > 0)
    gross_l = abs(sum(t["pnlUsd"] for t in bt_trades if t["pnlUsd"] < 0))
    net_pnl = round(sum(t["pnlUsd"] for t in bt_trades), 2)
    pf = round((gross_w / gross_l), 2) if gross_l > 0 else (99.0 if gross_w > 0 else 0.0)
    wr = round((wins / total_t * 100.0), 2) if total_t > 0 else 0.0
    ret_pct = round((net_pnl / float(initialCapital) * 100.0), 2) if initialCapital > 0 else 0.0

    def _safe_list(arr):
        return [None if np.isnan(x) else round(float(x), 5) for x in arr]

    return {
        "indicators": {
            "ema50": _safe_list(ema50),
            "fib50": _safe_list(fib50_arr),
            "fib618": _safe_list(fib618_arr),
            "fib786": _safe_list(fib786_arr),
            "atr14": _safe_list(atr14),
        },
        "signals": signals[-50:],
        "backtestTrades": bt_trades[-100:],
        "backtestMetrics": {
            "totalTrades": total_t,
            "winningTrades": wins,
            "losingTrades": losses,
            "winRate": wr,
            "netProfit": net_pnl,
            "profitFactor": pf,
            "maxDrawdownPct": round(max_dd, 2),
            "totalReturnPct": ret_pct,
        },
        "currentState": {
            "momentum": "ALCISTA" if ema50[-1] >= ema200[-1] else "BAJISTA",
            "atr": round(float(atr14[-1]), 5),
            "adx": round(float(adx14[-1]), 2),
        },
    }


def evaluate_fibonacci_account(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        reconcile_broker_closed_trades(db, idCuenta, STRATEGY_NAME, logger)
        rows = db.execute(text(f"""
            SELECT id, symbol, Temporalidad, periodo, pivotLen, minImpAtr, minAdx, tpMode,
                   minRr, operar, usarBreakEven, usarTSL, multiplicadorRiesgo
            FROM `{TABLE_NAME}`
            WHERE idCuenta = :idc AND (borrado = 0 OR borrado IS NULL)
              AND (operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = :idc AND UPPER(t.strategy) LIKE '%FIBONACCI%'
                    AND (REPLACE(t.symbol, '/', '') = REPLACE(symbol, '/', '') OR t.setup = symbol)
                    AND t.status = 'OPEN'
              ))
        """), {"idc": idCuenta}).mappings().fetchall()
        rows = sort_configs_by_entry_priority(db, idCuenta, STRATEGY_NAME, rows)

        for rec in rows:
            sym = str(rec["symbol"])
            tf = str(rec["Temporalidad"] or "1h").lower()
            df = fetchVwapCandlesHistory(symbol=sym, timeframe=tf, days=max(90, int(rec["periodo"] or 180)), limit=3000)
            if df is None or df.empty or len(df) < 220:
                continue

            cur_px = float(df["close"].iloc[-1])
            df_closed = drop_unclosed_tail_candle(df, tf)
            if df_closed is None or df_closed.empty or len(df_closed) < 220:
                continue

            res = calculateFibonacciAnalysis(
                df=df_closed, symbol=sym, timeframe=tf,
                pivotLen=int(rec["pivotLen"] or 5),
                minImpAtr=float(rec["minImpAtr"] or 2.5),
                minAdx=float(rec["minAdx"] or 18.0),
                tpMode=str(rec["tpMode"] or "swing0"),
                minRr=float(rec["minRr"] or 1.3),
                usarBreakEven=bool(rec["usarBreakEven"]),
                usarTSL=bool(rec["usarTSL"]),
            )
            ema_list = res.get("indicators", {}).get("ema50") or []
            trail_ref = float(ema_list[-1]) if (ema_list and ema_list[-1] is not None) else None

            open_tr = db.execute(text("""
                SELECT idTrade, direction, entryPrice, stopLoss, takeProfit, isBreakEven
                FROM trades
                WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%FIBONACCI%'
                  AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                  AND status = 'OPEN'
                ORDER BY idTrade ASC LIMIT 1
            """), {"idc": idCuenta, "sym": sym}).mappings().first()

            if open_tr:
                manage_open_trade_live(
                    db=db, idCuenta=idCuenta, strategy_name=STRATEGY_NAME, symbol=sym,
                    open_trade=dict(open_tr), fallback_px=cur_px, trailing_ref=trail_ref,
                    usar_be=bool(rec["usarBreakEven"]), usar_tsl=bool(rec["usarTSL"]),
                    always_close_friday=False, timeframe=tf, logger=logger,
                )
                continue

            if not bool(rec["operar"]):
                continue

            sigs = res.get("signals") or []
            if not sigs:
                continue
            last_sig = sigs[-1]
            last_candle_ts = df_closed.index[-1].strftime("%Y-%m-%d %H:%M") if hasattr(df_closed.index[-1], "strftime") else str(df_closed.index[-1])
            if last_sig.get("datetime") != last_candle_ts:
                continue

            open_single_asset_trade_with_margin(
                db=db, idCuenta=idCuenta, strategy_name=STRATEGY_NAME, symbol=sym,
                direction=str(last_sig["direction"]), timeframe=tf,
                entry_px=float(last_sig["entryPrice"]), sl_px=float(last_sig["stopLoss"]),
                tp_px=float(last_sig["takeProfit"]), mult_riesgo=float(rec["multiplicadorRiesgo"] or 1.0),
                logger=logger,
            )
    finally:
        db.close()


def main() -> None:
    run_strategy_daemon(
        strategy_name=STRATEGY_NAME,
        table_name=TABLE_NAME,
        evaluate_account_fn=evaluate_fibonacci_account,
        lock_path="/tmp/microFibonacci.lock",
        logger=logger,
        poll_seconds=45,
    )


if __name__ == "__main__":
    main()
