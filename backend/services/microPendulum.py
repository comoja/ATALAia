"""
Estrategia 12 — PENDULUM (Reversión a la Media en Mercados Laterales · ADX Bajo + Bollinger + RSI + Rechazo).
Perfil: 🟡 Moderado | Opera exclusivamente en rangos (ADX < maxAdx), cierre estricto de viernes/festivos.
Reutiliza backend.services.genericStrategyRuntime y backend.services.microVwap.fetchVwapCandlesHistory.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List

import numpy as np
import pandas as pd
from sqlalchemy import text

from backend.database.models import SessionLocal
from backend.services.genericStrategyRuntime import (
    drop_unclosed_tail_candle,
    manage_open_trade_live,
    open_single_asset_trade_with_margin,
    reconcile_broker_closed_trades,
    run_strategy_daemon,
    sort_configs_by_entry_priority,
)
from backend.services.microVwap import fetchVwapCandlesHistory

STRATEGY_NAME = "PENDULUM"
TABLE_NAME = "userPENDULUM"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("microPendulum")


def _compute_pendulum_indicators(high: np.ndarray, low: np.ndarray, close: np.ndarray, bb_len: int = 20, bb_std: float = 2.0):
    s_h = pd.Series(high, dtype=float)
    s_l = pd.Series(low, dtype=float)
    s_c = pd.Series(close, dtype=float)

    bb_mid = s_c.rolling(bb_len).mean()
    bb_sd = s_c.rolling(bb_len).std(ddof=0)
    bb_up = bb_mid + float(bb_std) * bb_sd
    bb_lo = bb_mid - float(bb_std) * bb_sd

    prev_c = s_c.shift(1)
    tr = pd.concat([(s_h - s_l), (s_h - prev_c).abs(), (s_l - prev_c).abs()], axis=1).max(axis=1)
    atr14 = tr.ewm(alpha=1.0 / 14.0, adjust=False).mean()

    delta = s_c.diff()
    gain = delta.clip(lower=0.0).ewm(alpha=1.0 / 14.0, adjust=False).mean()
    loss = (-delta.clip(upper=0.0)).ewm(alpha=1.0 / 14.0, adjust=False).mean()
    rsi14 = (100.0 - (100.0 / (1.0 + gain / loss.replace(0, np.nan)))).fillna(50.0)

    up_m = s_h.diff()
    dn_m = -s_l.diff()
    p_dm = np.where((up_m > dn_m) & (up_m > 0), up_m, 0.0)
    m_dm = np.where((dn_m > up_m) & (dn_m > 0), dn_m, 0.0)
    atr_nz = atr14.replace(0, np.nan)
    p_di = 100.0 * pd.Series(p_dm).ewm(alpha=1.0 / 14.0, adjust=False).mean() / atr_nz
    m_di = 100.0 * pd.Series(m_dm).ewm(alpha=1.0 / 14.0, adjust=False).mean() / atr_nz
    dx = 100.0 * (p_di - m_di).abs() / (p_di + m_di).replace(0, np.nan)
    adx14 = dx.ewm(alpha=1.0 / 14.0, adjust=False).mean().fillna(0.0)

    return (
        bb_mid.to_numpy(dtype=float),
        bb_up.to_numpy(dtype=float),
        bb_lo.to_numpy(dtype=float),
        atr14.fillna(0.0).to_numpy(dtype=float),
        rsi14.to_numpy(dtype=float),
        adx14.to_numpy(dtype=float),
    )


def calculatePendulumAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str = "15min",
    maxAdx: float = 22.0,
    bbStd: float = 2.0,
    rsiLow: float = 34.0,
    slAtrMult: float = 1.5,
    minRr: float = 1.5,
    usarBreakEven: bool = True,
    usarTSL: bool = False,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
) -> Dict[str, Any]:
    """
    Algoritmo PENDULUM (Reversión a la Media en Rango):
      1. Filtro estricto de mercado lateral: ADX(14) < maxAdx.
      2. LARGO: low <= BB_lower, RSI(14) <= rsiLow y cierre de rechazo (close > open o close > BB_lower).
      3. CORTO: high >= BB_upper, RSI(14) >= (100 - rsiLow) y cierre de rechazo (close < open o close < BB_upper).
      4. SL = slAtrMult * ATR(14); TP = max(BB_mid, entry + minRr * risk) (o simétrico en corto).
      5. BreakEven al alcanzar +0.85R; time-stop en 24 velas.
    """
    if df is None or df.empty or len(df) < 40:
        return {
            "indicators": {"bbMid": [], "bbUpper": [], "bbLower": [], "atr14": [], "adx14": [], "rsi14": []},
            "signals": [],
            "backtestTrades": [],
            "backtestMetrics": {
                "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                "winRate": 0.0, "netProfit": 0.0, "profitFactor": 0.0,
                "maxDrawdownPct": 0.0, "totalReturnPct": 0.0,
            },
            "currentState": {"momentum": "RANGO", "atr": 0.0, "adx": 0.0, "rsi": 50.0},
        }

    opens = df["open"].astype(float).to_numpy()
    highs = df["high"].astype(float).to_numpy()
    lows = df["low"].astype(float).to_numpy()
    closes = df["close"].astype(float).to_numpy()
    idx_list = df.index.tolist()
    n = len(df)

    bb_mid, bb_up, bb_lo, atr14, rsi14, adx14 = _compute_pendulum_indicators(highs, lows, closes, 20, float(bbStd))
    rsi_hi = 100.0 - float(rsiLow)

    sym_u = symbol.upper()
    pip_mult = 100.0 if ("JPY" in sym_u or "XAG" in sym_u) else (
        1.0 if any(k in sym_u for k in ("BTC", "ETH", "XAU", "US30", "NAS", "SPX", "XTI", "XBR", "AMD", "NV", "TSLA", "TESLA", "APPLE", "AMAZON", "GOOGLE", "META", "MSFT")) else 10000.0
    )

    risk_money_base = max(1.0, float(initialCapital) * (float(riskPct) / 100.0))
    equity = float(initialCapital)
    peak_eq = equity
    max_dd = 0.0

    signals: List[Dict[str, Any]] = []
    bt_trades: List[Dict[str, Any]] = []
    active_sim = None

    for i in range(30, n):
        ts_str = idx_list[i].strftime("%Y-%m-%d %H:%M") if hasattr(idx_list[i], "strftime") else str(idx_list[i])
        hi, lo, cl, op = float(highs[i]), float(lows[i]), float(closes[i]), float(opens[i])
        av = float(atr14[i])

        if active_sim is not None:
            active_sim["bars"] += 1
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
                    exit_reason = "BREAKEVEN" if (active_sim["beDone"] and abs(cur_sl - ep) < 1e-8) else "STOP_LOSS"
                elif hi >= tp:
                    exit_px = tp
                    exit_reason = "TAKE_PROFIT"
                else:
                    if usarBreakEven and not active_sim["beDone"] and hi >= ep + 0.85 * orig_risk:
                        cur_sl = max(cur_sl, ep)
                        active_sim["sl"] = cur_sl
                        active_sim["beDone"] = True
                    if usarTSL and active_sim["beDone"] and not np.isnan(bb_mid[i]) and bb_mid[i] > cur_sl and bb_mid[i] < tp:
                        active_sim["sl"] = float(bb_mid[i])
                    if active_sim["bars"] >= 24:
                        exit_px = cl
                        exit_reason = "TIME_STOP"
            else:
                if hi >= cur_sl:
                    exit_px = cur_sl
                    exit_reason = "BREAKEVEN" if (active_sim["beDone"] and abs(cur_sl - ep) < 1e-8) else "STOP_LOSS"
                elif lo <= tp:
                    exit_px = tp
                    exit_reason = "TAKE_PROFIT"
                else:
                    if usarBreakEven and not active_sim["beDone"] and lo <= ep - 0.85 * orig_risk:
                        cur_sl = min(cur_sl, ep)
                        active_sim["sl"] = cur_sl
                        active_sim["beDone"] = True
                    if usarTSL and active_sim["beDone"] and not np.isnan(bb_mid[i]) and bb_mid[i] < cur_sl and bb_mid[i] > tp:
                        active_sim["sl"] = float(bb_mid[i])
                    if active_sim["bars"] >= 24:
                        exit_px = cl
                        exit_reason = "TIME_STOP"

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

        if av <= 0 or np.isnan(bb_mid[i]) or np.isnan(bb_lo[i]) or np.isnan(bb_up[i]):
            continue
        if float(adx14[i]) >= float(maxAdx):
            continue

        is_long = None
        if lo <= bb_lo[i] and float(rsi14[i]) <= float(rsiLow) and (cl > op or cl > bb_lo[i]):
            is_long = True
        elif hi >= bb_up[i] and float(rsi14[i]) >= rsi_hi and (cl < op or cl < bb_up[i]):
            is_long = False

        if is_long is None:
            continue

        risk_dist = float(slAtrMult) * av
        if risk_dist <= 1e-8:
            continue
        if is_long:
            sl_lvl = cl - risk_dist
            tp_lvl = max(float(bb_mid[i]), cl + risk_dist * float(minRr))
        else:
            sl_lvl = cl + risk_dist
            tp_lvl = min(float(bb_mid[i]), cl - risk_dist * float(minRr))

        signals.append({
            "datetime": ts_str,
            "direction": "LARGO" if is_long else "CORTO",
            "entryPrice": round(cl, 5),
            "stopLoss": round(sl_lvl, 5),
            "takeProfit": round(tp_lvl, 5),
            "adx": round(float(adx14[i]), 1),
            "rsi": round(float(rsi14[i]), 1),
        })
        active_sim = {
            "isLong": is_long,
            "entryDate": ts_str,
            "entryPrice": cl,
            "sl": sl_lvl,
            "origSl": sl_lvl,
            "riskDist": risk_dist,
            "tp": tp_lvl,
            "beDone": False,
            "bars": 0,
        }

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
            "bbMid": _safe_list(bb_mid),
            "bbUpper": _safe_list(bb_up),
            "bbLower": _safe_list(bb_lo),
            "atr14": _safe_list(atr14),
            "adx14": [round(float(x), 2) for x in adx14],
            "rsi14": [round(float(x), 2) for x in rsi14],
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
            "momentum": "RANGO" if float(adx14[-1]) < float(maxAdx) else "TENDENCIA",
            "atr": round(float(atr14[-1]), 5),
            "adx": round(float(adx14[-1]), 1),
            "rsi": round(float(rsi14[-1]), 1),
        },
    }


def evaluate_pendulum_account(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        reconcile_broker_closed_trades(db, idCuenta, STRATEGY_NAME, logger)
        rows = db.execute(text(f"""
            SELECT id, symbol, Temporalidad, periodo, maxAdx, bbStd, rsiLow,
                   slAtrMult, minRr, operar, usarBreakEven, usarTSL, multiplicadorRiesgo
            FROM `{TABLE_NAME}`
            WHERE idCuenta = :idc AND (borrado = 0 OR borrado IS NULL)
              AND (operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = :idc AND UPPER(t.strategy) LIKE '%PENDULUM%'
                    AND (REPLACE(t.symbol, '/', '') = REPLACE(symbol, '/', '') OR t.setup = symbol)
                    AND t.status = 'OPEN'
              ))
        """), {"idc": idCuenta}).mappings().fetchall()
        rows = sort_configs_by_entry_priority(db, idCuenta, STRATEGY_NAME, rows)

        for rec in rows:
            sym = str(rec["symbol"])
            tf = str(rec["Temporalidad"] or "15min").lower()
            df = fetchVwapCandlesHistory(symbol=sym, timeframe=tf, days=max(15, int(rec["periodo"] or 60)), limit=2000)
            if df is None or df.empty or len(df) < 40:
                continue

            cur_px = float(df["close"].iloc[-1])
            df_closed = drop_unclosed_tail_candle(df, tf)
            if df_closed is None or df_closed.empty or len(df_closed) < 40:
                continue

            res = calculatePendulumAnalysis(
                df=df_closed, symbol=sym, timeframe=tf,
                maxAdx=float(rec["maxAdx"] or 22.0),
                bbStd=float(rec["bbStd"] or 2.0),
                rsiLow=float(rec["rsiLow"] or 34.0),
                slAtrMult=float(rec["slAtrMult"] or 1.5),
                minRr=float(rec["minRr"] or 1.5),
                usarBreakEven=bool(rec["usarBreakEven"]),
                usarTSL=bool(rec["usarTSL"]),
            )
            mid_list = res.get("indicators", {}).get("bbMid") or []
            trail_ref = float(mid_list[-1]) if (mid_list and mid_list[-1] is not None) else None

            open_tr = db.execute(text("""
                SELECT idTrade, direction, entryPrice, stopLoss, takeProfit, isBreakEven
                FROM trades
                WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%PENDULUM%'
                  AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                  AND status = 'OPEN'
                ORDER BY idTrade ASC LIMIT 1
            """), {"idc": idCuenta, "sym": sym}).mappings().first()

            if open_tr:
                manage_open_trade_live(
                    db=db, idCuenta=idCuenta, strategy_name=STRATEGY_NAME, symbol=sym,
                    open_trade=dict(open_tr), fallback_px=cur_px, trailing_ref=trail_ref,
                    usar_be=bool(rec["usarBreakEven"]), usar_tsl=bool(rec["usarTSL"]),
                    always_close_friday=True, timeframe=tf, logger=logger,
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
        evaluate_account_fn=evaluate_pendulum_account,
        lock_path="/tmp/microPendulum.lock",
        logger=logger,
        poll_seconds=25,
    )


if __name__ == "__main__":
    main()
