"""
Estrategia 9 — PATRON4H (Swing Institucional 4H · Desplazamiento + Fair Value Gap).
Perfil: 🟡 Moderado | Cierre de viernes híbrido (1h/4h/1d abiertas; intradía cierra 15:30 CDMX).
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

STRATEGY_NAME = "PATRON4H"
TABLE_NAME = "userPATRON4H"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("microPatron4h")


def _compute_atr(high: np.ndarray, low: np.ndarray, close: np.ndarray, period: int = 14) -> np.ndarray:
    n = len(close)
    tr = np.zeros(n, dtype=float)
    tr[0] = high[0] - low[0]
    for i in range(1, n):
        tr[i] = max(high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
    return pd.Series(tr).rolling(period, min_periods=1).mean().to_numpy(dtype=float)


def calculatePatron4hAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str = "4h",
    fvgMinPct: float = 0.0001,
    displacementPct: float = 0.0005,
    atrMult: float = 1.5,
    minRr: float = 1.5,
    usarBreakEven: bool = True,
    usarTSL: bool = False,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
) -> Dict[str, Any]:
    """
    Detecta patrones institucionales de Desplazamiento + Fair Value Gap (FVG) en la temporalidad
    (4h por defecto) con stop estructural ATR y R:R objetivo.
    """
    if df is None or df.empty or len(df) < 30:
        return {
            "indicators": {"ema21": [], "fvgZones": []},
            "signals": [],
            "backtestTrades": [],
            "backtestMetrics": {
                "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                "winRate": 0.0, "netProfit": 0.0, "profitFactor": 0.0,
                "maxDrawdownPct": 0.0, "totalReturnPct": 0.0,
            },
            "currentState": {"trend": "NEUTRAL", "lastFvg": None, "atr": 0.0},
        }

    opens = df["open"].astype(float).to_numpy()
    highs = df["high"].astype(float).to_numpy()
    lows = df["low"].astype(float).to_numpy()
    closes = df["close"].astype(float).to_numpy()
    idx_list = df.index.tolist()
    n = len(df)

    atr = _compute_atr(highs, lows, closes, 14)
    ema21 = pd.Series(closes).ewm(span=21, adjust=False).mean().to_numpy(dtype=float)

    pip_mult = 100.0 if ("JPY" in symbol.upper() or "XAG" in symbol.upper()) else (
        1.0 if any(k in symbol.upper() for k in ("BTC", "ETH", "XAU", "US30", "NAS", "SPX", "XTI", "XBR", "AMD", "NV", "TSLA", "TESLA")) else 10000.0
    )

    risk_money_base = max(1.0, float(initialCapital) * (float(riskPct) / 100.0))
    equity = float(initialCapital)
    peak_eq = equity
    max_dd = 0.0

    signals: List[Dict[str, Any]] = []
    fvg_zones: List[Dict[str, Any]] = []
    bt_trades: List[Dict[str, Any]] = []
    active_sim = None

    for i in range(20, n):
        ts_str = idx_list[i].strftime("%Y-%m-%d %H:%M") if hasattr(idx_list[i], "strftime") else str(idx_list[i])
        hi, lo, cl = highs[i], lows[i], closes[i]

        # 1. Gestionar trade simulado abierto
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
                if usarTSL and (active_sim["beDone"] or not usarBreakEven) and ema21[i] > cur_sl and ema21[i] < tp:
                    cur_sl = float(ema21[i])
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
                if usarTSL and (active_sim["beDone"] or not usarBreakEven) and ema21[i] < cur_sl and ema21[i] > tp:
                    cur_sl = float(ema21[i])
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

        # 2. Detectar Desplazamiento + FVG (vela i-2, vela impulso i-1, vela actual i)
        #    + Filtro suave anti-desaceleración (M1): evita entrar cuando la vela i ya muestra
        #    fuerte rechazo en contra (mecha contraria >55% del rango o cierre fuerte en contra).
        if atr[i] <= 0 or cl <= 0:
            continue
        op = opens[i]
        rng_cur = max(1e-9, hi - lo)
        upper_wick_cur = (hi - max(op, cl)) / rng_cur
        lower_wick_cur = (min(op, cl) - lo) / rng_cur
        disp_body = abs(closes[i - 1] - opens[i - 1]) / cl
        bull_gap = (lows[i] - highs[i - 2]) / cl
        bear_gap = (lows[i - 2] - highs[i]) / cl

        direction = None
        if bull_gap >= float(fvgMinPct) and disp_body >= float(displacementPct) and closes[i - 1] > opens[i - 1] and cl >= ema21[i]:
            if not (upper_wick_cur > 0.55 or (cl < op and abs(cl - op) > 0.5 * rng_cur)):
                direction = "LARGO"
                sl_lvl = cl - atr[i] * float(atrMult)
                tp_lvl = cl + abs(cl - sl_lvl) * float(minRr)
                fvg_zones.append({"datetime": ts_str, "type": "BULL", "top": round(lows[i], 5), "bottom": round(highs[i - 2], 5)})
        elif bear_gap >= float(fvgMinPct) and disp_body >= float(displacementPct) and closes[i - 1] < opens[i - 1] and cl <= ema21[i]:
            if not (lower_wick_cur > 0.55 or (cl > op and abs(cl - op) > 0.5 * rng_cur)):
                direction = "CORTO"
                sl_lvl = cl + atr[i] * float(atrMult)
                tp_lvl = cl - abs(cl - sl_lvl) * float(minRr)
                fvg_zones.append({"datetime": ts_str, "type": "BEAR", "top": round(lows[i - 2], 5), "bottom": round(highs[i], 5)})

        if direction is not None:
            signals.append({
                "datetime": ts_str,
                "direction": direction,
                "entryPrice": round(cl, 5),
                "stopLoss": round(sl_lvl, 5),
                "takeProfit": round(tp_lvl, 5),
                "atr": round(float(atr[i]), 5),
            })
            active_sim = {
                "isLong": (direction == "LARGO"),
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
            "ema21": [round(float(x), 5) for x in ema21],
            "fvgZones": fvg_zones[-30:],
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
            "trend": "ALCISTA" if closes[-1] >= ema21[-1] else "BAJISTA",
            "lastFvg": fvg_zones[-1] if fvg_zones else None,
            "atr": round(float(atr[-1]), 5),
        },
    }


def evaluate_patron4h_account(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        reconcile_broker_closed_trades(db, idCuenta, STRATEGY_NAME, logger)
        rows = db.execute(text(f"""
            SELECT id, symbol, Temporalidad, periodo, fvgMinPct, displacementPct,
                   atrMult, minRr, operar, usarBreakEven, usarTSL, multiplicadorRiesgo
            FROM `{TABLE_NAME}`
            WHERE idCuenta = :idc AND (borrado = 0 OR borrado IS NULL)
              AND (operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = :idc AND UPPER(t.strategy) LIKE '%PATRON4H%'
                    AND (REPLACE(t.symbol, '/', '') = REPLACE(symbol, '/', '') OR t.setup = symbol)
                    AND t.status = 'OPEN'
              ))
        """), {"idc": idCuenta}).mappings().fetchall()
        from backend.services.genericStrategyRuntime import drop_unclosed_tail_candle, sort_configs_by_entry_priority
        rows = sort_configs_by_entry_priority(db, idCuenta, STRATEGY_NAME, rows)

        for rec in rows:
            sym = str(rec["symbol"])
            tf = str(rec["Temporalidad"] or "4h").lower()
            df = fetchVwapCandlesHistory(symbol=sym, timeframe=tf, days=max(20, int(rec["periodo"] or 60)), limit=1200)
            if df is None or df.empty or len(df) < 30:
                continue

            cur_px = float(df["close"].iloc[-1])
            df_closed = drop_unclosed_tail_candle(df, tf)
            if df_closed is None or df_closed.empty or len(df_closed) < 30:
                continue

            res = calculatePatron4hAnalysis(
                df=df_closed, symbol=sym, timeframe=tf,
                fvgMinPct=float(rec["fvgMinPct"] or 0.0001),
                displacementPct=float(rec["displacementPct"] or 0.0005),
                atrMult=float(rec["atrMult"] or 1.5),
                minRr=float(rec["minRr"] or 1.5),
                usarBreakEven=bool(rec["usarBreakEven"]),
                usarTSL=bool(rec["usarTSL"]),
            )
            ema_list = res.get("indicators", {}).get("ema21") or []
            trail_ref = float(ema_list[-1]) if ema_list else None

            open_tr = db.execute(text("""
                SELECT idTrade, direction, entryPrice, stopLoss, takeProfit, isBreakEven
                FROM trades
                WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%PATRON4H%'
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
        evaluate_account_fn=evaluate_patron4h_account,
        lock_path="/tmp/microPatron4h.lock",
        logger=logger,
        poll_seconds=30,
    )


if __name__ == "__main__":
    main()
