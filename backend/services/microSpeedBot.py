"""
Estrategia 10 — SPEEDBOT (Impulso de Velas Institucionales · ATR + Body Ratio + Confirmación).
Perfil: 🔴 Agresivo | Cierre estricto de viernes 15:30 CDMX.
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
    manage_open_trade_live,
    open_single_asset_trade_with_margin,
    reconcile_broker_closed_trades,
    run_strategy_daemon,
)
from backend.services.microVwap import fetchVwapCandlesHistory

STRATEGY_NAME = "SPEEDBOT"
TABLE_NAME = "userSPEEDBOT"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("microSpeedBot")


def _compute_atr(high: np.ndarray, low: np.ndarray, close: np.ndarray, period: int = 14) -> np.ndarray:
    n = len(close)
    tr = np.zeros(n, dtype=float)
    tr[0] = high[0] - low[0]
    for i in range(1, n):
        tr[i] = max(high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
    return pd.Series(tr).rolling(period, min_periods=1).mean().to_numpy(dtype=float)


def calculateSpeedBotAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str = "15min",
    atrMult: float = 1.2,
    bodyRatio: float = 0.75,
    confirmRatio: float = 0.30,
    minRr: float = 2.0,
    usarBreakEven: bool = True,
    usarTSL: bool = False,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
) -> Dict[str, Any]:
    """
    Algoritmo SpeedBot de Sentinel:
      1. Vela i-1 explosiva: |close - open| > ATR14 * atrMult
      2. Vela i-1 sólida: cuerpo / rango > bodyRatio
      3. Vela i de confirmación en la misma dirección con cuerpo >= cuerpo(i-1) * confirmRatio
      4. SL en extremo de las 2 velas ± 0.1*ATR; TP = minRr * riesgo.
    """
    if df is None or df.empty or len(df) < 30:
        return {
            "indicators": {"ema9": [], "atr14": []},
            "signals": [],
            "backtestTrades": [],
            "backtestMetrics": {
                "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                "winRate": 0.0, "netProfit": 0.0, "profitFactor": 0.0,
                "maxDrawdownPct": 0.0, "totalReturnPct": 0.0,
            },
            "currentState": {"momentum": "NEUTRAL", "atr": 0.0},
        }

    opens = df["open"].astype(float).to_numpy()
    highs = df["high"].astype(float).to_numpy()
    lows = df["low"].astype(float).to_numpy()
    closes = df["close"].astype(float).to_numpy()
    idx_list = df.index.tolist()
    n = len(df)

    atr14 = _compute_atr(highs, lows, closes, 14)
    ema9 = pd.Series(closes).ewm(span=9, adjust=False).mean().to_numpy(dtype=float)

    pip_mult = 100.0 if ("JPY" in symbol.upper() or "XAG" in symbol.upper()) else (
        1.0 if any(k in symbol.upper() for k in ("BTC", "ETH", "XAU", "US30", "NAS", "SPX", "XTI", "XBR", "AMD", "NV", "TSLA", "TESLA")) else 10000.0
    )

    risk_money_base = max(1.0, float(initialCapital) * (float(riskPct) / 100.0))
    equity = float(initialCapital)
    peak_eq = equity
    max_dd = 0.0

    signals: List[Dict[str, Any]] = []
    bt_trades: List[Dict[str, Any]] = []
    active_sim = None

    for i in range(20, n):
        ts_str = idx_list[i].strftime("%Y-%m-%d %H:%M") if hasattr(idx_list[i], "strftime") else str(idx_list[i])
        hi, lo, cl = highs[i], lows[i], closes[i]

        if active_sim is not None:
            is_l = active_sim["isLong"]
            ep = active_sim["entryPrice"]
            cur_sl = active_sim["sl"]
            tp = active_sim["tp"]
            exit_px = None
            exit_reason = None

            if is_l:
                if usarBreakEven and not active_sim["beDone"] and hi >= ep + (tp - ep) * 0.50:
                    cur_sl = max(cur_sl, ep)
                    active_sim["sl"] = cur_sl
                    active_sim["beDone"] = True
                if usarTSL and (active_sim["beDone"] or not usarBreakEven) and ema9[i] > cur_sl and ema9[i] < tp:
                    cur_sl = float(ema9[i])
                    active_sim["sl"] = cur_sl
                if lo <= cur_sl:
                    exit_px = cur_sl
                    exit_reason = "BREAKEVEN" if (active_sim["beDone"] and abs(cur_sl - ep) < 1e-8) else "STOP_LOSS"
                elif hi >= tp:
                    exit_px = tp
                    exit_reason = "TAKE_PROFIT"
            else:
                if usarBreakEven and not active_sim["beDone"] and lo <= ep - (ep - tp) * 0.50:
                    cur_sl = min(cur_sl, ep)
                    active_sim["sl"] = cur_sl
                    active_sim["beDone"] = True
                if usarTSL and (active_sim["beDone"] or not usarBreakEven) and ema9[i] < cur_sl and ema9[i] > tp:
                    cur_sl = float(ema9[i])
                    active_sim["sl"] = cur_sl
                if hi >= cur_sl:
                    exit_px = cur_sl
                    exit_reason = "BREAKEVEN" if (active_sim["beDone"] and abs(cur_sl - ep) < 1e-8) else "STOP_LOSS"
                elif lo <= tp:
                    exit_px = tp
                    exit_reason = "TAKE_PROFIT"

            if exit_px is not None:
                risk_dist = max(1e-9, abs(ep - active_sim["origSl"]))
                r_mult = ((exit_px - ep) / risk_dist) if is_l else ((ep - exit_px) / risk_dist)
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

        av = float(atr14[i])
        if av <= 0:
            continue
        body_prev = abs(closes[i - 1] - opens[i - 1])
        range_prev = highs[i - 1] - lows[i - 1]
        body_last = abs(closes[i] - opens[i])

        is_explosive = body_prev > (av * float(atrMult))
        is_solid = (body_prev / range_prev) > float(bodyRatio) if range_prev > 0 else False
        same_dir = (closes[i] > opens[i]) == (closes[i - 1] > opens[i - 1])
        is_confirmed = same_dir and (body_last >= body_prev * float(confirmRatio))

        if not (is_explosive and is_solid and is_confirmed):
            continue

        is_long = closes[i] > opens[i]
        direction = "LARGO" if is_long else "CORTO"
        sl_lvl = (min(lows[i], lows[i - 1]) - av * 0.1) if is_long else (max(highs[i], highs[i - 1]) + av * 0.1)
        risk_dist = abs(cl - sl_lvl)
        if risk_dist <= 1e-8:
            continue
        tp_lvl = (cl + risk_dist * float(minRr)) if is_long else (cl - risk_dist * float(minRr))

        signals.append({
            "datetime": ts_str,
            "direction": direction,
            "entryPrice": round(cl, 5),
            "stopLoss": round(sl_lvl, 5),
            "takeProfit": round(tp_lvl, 5),
            "bodyRatio": round(body_prev / range_prev, 2),
        })
        active_sim = {
            "isLong": is_long,
            "entryDate": ts_str,
            "entryPrice": cl,
            "sl": sl_lvl,
            "origSl": sl_lvl,
            "tp": tp_lvl,
            "beDone": False,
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

    return {
        "indicators": {
            "ema9": [round(float(x), 5) for x in ema9],
            "atr14": [round(float(x), 5) for x in atr14],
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
            "momentum": "ALCISTA" if closes[-1] >= ema9[-1] else "BAJISTA",
            "atr": round(float(atr14[-1]), 5),
        },
    }


def evaluate_speedbot_account(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        reconcile_broker_closed_trades(db, idCuenta, STRATEGY_NAME, logger)
        rows = db.execute(text(f"""
            SELECT id, symbol, Temporalidad, periodo, atrMult, bodyRatio, confirmRatio,
                   minRr, operar, usarBreakEven, usarTSL, multiplicadorRiesgo
            FROM `{TABLE_NAME}`
            WHERE idCuenta = :idc AND (borrado = 0 OR borrado IS NULL)
              AND (operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = :idc AND UPPER(t.strategy) LIKE '%SPEEDBOT%'
                    AND (REPLACE(t.symbol, '/', '') = REPLACE(symbol, '/', '') OR t.setup = symbol)
                    AND t.status = 'OPEN'
              ))
        """), {"idc": idCuenta}).mappings().fetchall()
        from backend.services.genericStrategyRuntime import sort_configs_by_entry_priority
        rows = sort_configs_by_entry_priority(db, idCuenta, STRATEGY_NAME, rows)

        for rec in rows:
            sym = str(rec["symbol"])
            tf = str(rec["Temporalidad"] or "15min").lower()
            df = fetchVwapCandlesHistory(symbol=sym, timeframe=tf, days=max(15, int(rec["periodo"] or 60)), limit=2000)
            if df is None or df.empty or len(df) < 30:
                continue

            from backend.services.genericStrategyRuntime import drop_unclosed_tail_candle
            cur_px = float(df["close"].iloc[-1])
            df_closed = drop_unclosed_tail_candle(df, tf)
            if df_closed is None or df_closed.empty or len(df_closed) < 30:
                continue

            res = calculateSpeedBotAnalysis(
                df=df_closed, symbol=sym, timeframe=tf,
                atrMult=float(rec["atrMult"] or 1.2),
                bodyRatio=float(rec["bodyRatio"] or 0.75),
                confirmRatio=float(rec["confirmRatio"] or 0.30),
                minRr=float(rec["minRr"] or 2.0),
                usarBreakEven=bool(rec["usarBreakEven"]),
                usarTSL=bool(rec["usarTSL"]),
            )
            ema_list = res.get("indicators", {}).get("ema9") or []
            trail_ref = float(ema_list[-1]) if ema_list else None

            open_tr = db.execute(text("""
                SELECT idTrade, direction, entryPrice, stopLoss, takeProfit, isBreakEven
                FROM trades
                WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%SPEEDBOT%'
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
        evaluate_account_fn=evaluate_speedbot_account,
        lock_path="/tmp/microSpeedBot.lock",
        logger=logger,
        poll_seconds=20,
    )


if __name__ == "__main__":
    main()
