"""
Estrategia 13 — SWEEP (Falsa Ruptura / Barrido de Liquidez · Turtle Soup).
Perfil: 🔴 Agresivo | Detecta barridos de máximos/mínimos de N velas con cierre de regreso al rango y mecha de rechazo.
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

STRATEGY_NAME = "SWEEP"
TABLE_NAME = "userSWEEP"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("microSweep")


def _compute_atr14(high: np.ndarray, low: np.ndarray, close: np.ndarray, period: int = 14) -> np.ndarray:
    s_h = pd.Series(high, dtype=float)
    s_l = pd.Series(low, dtype=float)
    s_c = pd.Series(close, dtype=float)
    prev_c = s_c.shift(1)
    tr = pd.concat([(s_h - s_l), (s_h - prev_c).abs(), (s_l - prev_c).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1.0 / period, adjust=False).mean().fillna(0.0).to_numpy(dtype=float)


def _compute_4h_trend_bias(
    df: pd.DataFrame,
    symbol: str,
    df4h: Optional[pd.DataFrame] = None,
) -> np.ndarray:
    """
    Calcula el sesgo macro 4H (EMA50 + pendiente de 3 velas) alineado causalmente
    (sin lookahead) a cada vela del dataframe `df`:
      +1 = ALCISTA (close_4h > EMA50_4h y EMA50_4h > EMA50_4h[-3])
      -1 = BAJISTA (close_4h < EMA50_4h y EMA50_4h < EMA50_4h[-3])
       0 = NEUTRAL (sin tendencia clara -> bloquear barridos contratendencia)
    """
    n = len(df)
    if n == 0:
        return np.zeros(0, dtype=int)

    def _get_ts_series(frame: pd.DataFrame) -> pd.Series:
        for col in ("datetime", "time", "date", "timestamp"):
            if col in frame.columns:
                return pd.to_datetime(frame[col])
        return pd.to_datetime(frame.index)

    try:
        ts_df = _get_ts_series(df)
        if df4h is None or df4h.empty:
            span_days = max(60, int((ts_df.max() - ts_df.min()).days) + 45)
            df4h = fetchVwapCandlesHistory(symbol=symbol, timeframe="4h", days=max(120, span_days), limit=1500)

        if df4h is not None and not df4h.empty and len(df4h) >= 55:
            c4 = df4h["close"].astype(float)
            ema50 = c4.ewm(span=50, adjust=False).mean()
            slope = ema50 - ema50.shift(3)
            b4 = np.where((c4 > ema50) & (slope > 0), 1, np.where((c4 < ema50) & (slope < 0), -1, 0))
            df_b4 = pd.DataFrame({"ts": _get_ts_series(df4h).values, "bias": b4}).sort_values("ts")
            df_left = pd.DataFrame({"ts": ts_df.values, "_ord": np.arange(n)}).sort_values("ts")
            merged = pd.merge_asof(df_left, df_b4, on="ts", direction="backward")
            merged = merged.sort_values("_ord")
            return merged["bias"].fillna(0).astype(int).to_numpy()
    except Exception as exc:
        logger.debug(f"[SWEEP] Fallback filtro 4H en {symbol}: {exc}")

    # Fallback local determinístico si MT5 no devuelve 4H (EMA200 equivalente en 1H)
    c_loc = df["close"].astype(float)
    ema200 = c_loc.ewm(span=200, adjust=False).mean()
    slope_loc = ema200 - ema200.shift(6)
    return np.where((c_loc > ema200) & (slope_loc > 0), 1, np.where((c_loc < ema200) & (slope_loc < 0), -1, 0)).astype(int)


def calculateSweepAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str = "1h",
    lookback: int = 20,
    minWickRatio: float = 0.35,
    slAtrBuffer: float = 0.30,
    minRr: float = 2.0,
    usarBreakEven: bool = True,
    usarTSL: bool = False,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
    use4hTrendFilter: bool = True,
    df4h: Optional[pd.DataFrame] = None,
) -> Dict[str, Any]:
    """
    Algoritmo SWEEP (Liquidity Sweep / Turtle Soup) con Filtro de Tendencia Macro 4H:
      1. Calcula el máximo y mínimo de las últimas `lookback` velas previas (shift 1).
      2. Filtro 4H (EMA50 + pendiente): LARGO solo con sesgo 4H alcista (+1); CORTO solo bajista (-1).
      3. LARGO: low < prevLow, cierre > prevLow y mecha inferior >= minWickRatio * rango de la vela.
      4. CORTO: high > prevHigh, cierre < prevHigh y mecha superior >= minWickRatio * rango de la vela.
      5. SL detrás de la mecha de barrido ± slAtrBuffer * ATR(14) (riesgo mínimo 0.5*ATR); TP = minRr * riesgo.
      6. BreakEven al alcanzar +0.85R; time-stop en 36 velas.
    """
    lb = max(8, int(lookback))
    if df is None or df.empty or len(df) < lb + 15:
        return {
            "indicators": {"rangeHigh": [], "rangeLow": [], "ema20": [], "atr14": []},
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

    s_h = pd.Series(highs, dtype=float)
    s_l = pd.Series(lows, dtype=float)
    s_c = pd.Series(closes, dtype=float)

    atr14 = _compute_atr14(highs, lows, closes, 14)
    ema20 = s_c.ewm(span=20, adjust=False).mean().to_numpy(dtype=float)
    prev_hi = s_h.shift(1).rolling(lb).max().to_numpy(dtype=float)
    prev_lo = s_l.shift(1).rolling(lb).min().to_numpy(dtype=float)
    bias_4h = _compute_4h_trend_bias(df, symbol, df4h=df4h) if use4hTrendFilter else np.zeros(n, dtype=int)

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

    for i in range(lb + 5, n):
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
                    if usarTSL and active_sim["beDone"] and ema20[i] > cur_sl and ema20[i] < tp:
                        active_sim["sl"] = float(ema20[i])
                    if active_sim["bars"] >= 36:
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
                    if usarTSL and active_sim["beDone"] and ema20[i] < cur_sl and ema20[i] > tp:
                        active_sim["sl"] = float(ema20[i])
                    if active_sim["bars"] >= 36:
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

        rng = hi - lo
        if av <= 0 or rng <= 0 or np.isnan(prev_hi[i]) or np.isnan(prev_lo[i]):
            continue

        lo_wick = (min(op, cl) - lo) / rng
        up_wick = (hi - max(op, cl)) / rng
        b4 = int(bias_4h[i]) if use4hTrendFilter else 0

        is_long = None
        sl_lvl = 0.0
        if lo < prev_lo[i] and cl > prev_lo[i] and lo_wick >= float(minWickRatio) and ((not use4hTrendFilter) or b4 == 1):
            sl_lvl = lo - float(slAtrBuffer) * av
            if (cl - sl_lvl) >= 0.5 * av:
                is_long = True
        elif hi > prev_hi[i] and cl < prev_hi[i] and up_wick >= float(minWickRatio) and ((not use4hTrendFilter) or b4 == -1):
            sl_lvl = hi + float(slAtrBuffer) * av
            if (sl_lvl - cl) >= 0.5 * av:
                is_long = False

        if is_long is None:
            continue

        risk_dist = abs(cl - sl_lvl)
        if risk_dist <= 1e-8:
            continue
        tp_lvl = (cl + risk_dist * float(minRr)) if is_long else (cl - risk_dist * float(minRr))

        signals.append({
            "datetime": ts_str,
            "direction": "LARGO" if is_long else "CORTO",
            "entryPrice": round(cl, 5),
            "stopLoss": round(sl_lvl, 5),
            "takeProfit": round(tp_lvl, 5),
            "wickRatio": round(lo_wick if is_long else up_wick, 2),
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
            "rangeHigh": _safe_list(prev_hi),
            "rangeLow": _safe_list(prev_lo),
            "ema20": _safe_list(ema20),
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
            "momentum": "ALCISTA" if closes[-1] >= ema20[-1] else "BAJISTA",
            "trend4h": ("ALCISTA" if int(bias_4h[-1]) == 1 else ("BAJISTA" if int(bias_4h[-1]) == -1 else "NEUTRAL")) if use4hTrendFilter else "OFF",
            "atr": round(float(atr14[-1]), 5),
        },
    }


def evaluate_sweep_account(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        reconcile_broker_closed_trades(db, idCuenta, STRATEGY_NAME, logger)
        rows = db.execute(text(f"""
            SELECT id, symbol, Temporalidad, periodo, lookback, minWickRatio, slAtrBuffer,
                   minRr, operar, usarBreakEven, usarTSL, multiplicadorRiesgo
            FROM `{TABLE_NAME}`
            WHERE idCuenta = :idc AND (borrado = 0 OR borrado IS NULL)
              AND (operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = :idc AND UPPER(t.strategy) LIKE '%SWEEP%'
                    AND (REPLACE(t.symbol, '/', '') = REPLACE(symbol, '/', '') OR t.setup = symbol)
                    AND t.status = 'OPEN'
              ))
        """), {"idc": idCuenta}).mappings().fetchall()
        rows = sort_configs_by_entry_priority(db, idCuenta, STRATEGY_NAME, rows)

        for rec in rows:
            sym = str(rec["symbol"])
            tf = str(rec["Temporalidad"] or "1h").lower()
            df = fetchVwapCandlesHistory(symbol=sym, timeframe=tf, days=max(30, int(rec["periodo"] or 90)), limit=2000)
            if df is None or df.empty or len(df) < 40:
                continue

            cur_px = float(df["close"].iloc[-1])
            df_closed = drop_unclosed_tail_candle(df, tf)
            if df_closed is None or df_closed.empty or len(df_closed) < 40:
                continue

            res = calculateSweepAnalysis(
                df=df_closed, symbol=sym, timeframe=tf,
                lookback=int(rec["lookback"] or 20),
                minWickRatio=float(rec["minWickRatio"] or 0.35),
                slAtrBuffer=float(rec["slAtrBuffer"] or 0.30),
                minRr=float(rec["minRr"] or 2.0),
                usarBreakEven=bool(rec["usarBreakEven"]),
                usarTSL=bool(rec["usarTSL"]),
            )
            ema_list = res.get("indicators", {}).get("ema20") or []
            trail_ref = float(ema_list[-1]) if (ema_list and ema_list[-1] is not None) else None

            open_tr = db.execute(text("""
                SELECT idTrade, direction, entryPrice, stopLoss, takeProfit, isBreakEven
                FROM trades
                WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%SWEEP%'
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
        evaluate_account_fn=evaluate_sweep_account,
        lock_path="/tmp/microSweep.lock",
        logger=logger,
        poll_seconds=30,
    )


if __name__ == "__main__":
    main()
