"""
Estrategia 11 — SWING4H (Swing Posicional 4H · Ruptura Canal Donchian + EMA50 + ADX + Trailing Stop ATR).
Perfil: 🟢 Conservador / 🟡 Moderado | Baja frecuencia, alta convicción, protección de fin de semana / festivos.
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

STRATEGY_NAME = "SWING4H"
TABLE_NAME = "userSWING4H"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("microSwing4h")


def _compute_atr_adx(high: np.ndarray, low: np.ndarray, close: np.ndarray, period: int = 14):
    s_h = pd.Series(high, dtype=float)
    s_l = pd.Series(low, dtype=float)
    s_c = pd.Series(close, dtype=float)
    prev_c = s_c.shift(1)
    tr = pd.concat([(s_h - s_l), (s_h - prev_c).abs(), (s_l - prev_c).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1.0 / period, adjust=False).mean()
    up_m = s_h.diff()
    dn_m = -s_l.diff()
    p_dm = np.where((up_m > dn_m) & (up_m > 0), up_m, 0.0)
    m_dm = np.where((dn_m > up_m) & (dn_m > 0), dn_m, 0.0)
    atr_nz = atr.replace(0, np.nan)
    p_di = 100.0 * pd.Series(p_dm).ewm(alpha=1.0 / period, adjust=False).mean() / atr_nz
    m_di = 100.0 * pd.Series(m_dm).ewm(alpha=1.0 / period, adjust=False).mean() / atr_nz
    dx = 100.0 * (p_di - m_di).abs() / (p_di + m_di).replace(0, np.nan)
    adx = dx.ewm(alpha=1.0 / period, adjust=False).mean().fillna(0.0)
    return atr.fillna(0.0).to_numpy(dtype=float), adx.to_numpy(dtype=float)


def calculateSwing4hAnalysis(
    df: pd.DataFrame,
    symbol: str,
    timeframe: str = "4h",
    donchianPeriod: int = 15,
    emaPeriod: int = 50,
    minAdx: float = 18.0,
    slAtrMult: float = 1.8,
    trailAtrMult: float = 1.5,
    minRr: float = 3.0,
    usarBreakEven: bool = True,
    usarTSL: bool = True,
    initialCapital: float = 1000.0,
    riskPct: float = 1.0,
) -> Dict[str, Any]:
    """
    Algoritmo SWING4H (validado walk-forward a ciegas):
      1. Canal Donchian de N velas (shift 1) + filtro de tendencia EMA(emaPeriod).
      2. Confirmación de fuerza direccional: ADX(14) >= minAdx.
      3. LARGO: cierre > DonchianHigh y cierre > EMA(emaPeriod).
         CORTO: cierre < DonchianLow y cierre < EMA(emaPeriod).
      4. SL inicial = slAtrMult * ATR(14); TP = minRr * riesgo.
      5. BreakEven al alcanzar +1.0R y Trailing Stop dinámico por trailAtrMult * ATR(14).
    """
    min_bars = max(int(emaPeriod), int(donchianPeriod), 30) + 5
    if df is None or df.empty or len(df) < min_bars:
        return {
            "indicators": {"ema50": [], "donchianHigh": [], "donchianLow": [], "atr14": [], "adx14": []},
            "signals": [],
            "backtestTrades": [],
            "backtestMetrics": {
                "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                "winRate": 0.0, "netProfit": 0.0, "profitFactor": 0.0,
                "maxDrawdownPct": 0.0, "totalReturnPct": 0.0,
            },
            "currentState": {"momentum": "NEUTRAL", "atr": 0.0, "adx": 0.0},
        }

    highs = df["high"].astype(float).to_numpy()
    lows = df["low"].astype(float).to_numpy()
    closes = df["close"].astype(float).to_numpy()
    idx_list = df.index.tolist()
    n = len(df)

    s_h = pd.Series(highs, dtype=float)
    s_l = pd.Series(lows, dtype=float)
    s_c = pd.Series(closes, dtype=float)

    don_n = max(5, int(donchianPeriod))
    ema_n = max(10, int(emaPeriod))

    atr14, adx14 = _compute_atr_adx(highs, lows, closes, 14)
    ema_trend = s_c.ewm(span=ema_n, adjust=False).mean().to_numpy(dtype=float)
    don_hi = s_h.shift(1).rolling(don_n).max().to_numpy(dtype=float)
    don_lo = s_l.shift(1).rolling(don_n).min().to_numpy(dtype=float)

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

    start_idx = max(ema_n, don_n) + 2
    for i in range(start_idx, n):
        ts_str = idx_list[i].strftime("%Y-%m-%d %H:%M") if hasattr(idx_list[i], "strftime") else str(idx_list[i])
        hi, lo, cl = float(highs[i]), float(lows[i]), float(closes[i])
        av = float(atr14[i])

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
                    exit_reason = "BREAKEVEN" if (active_sim["beDone"] and abs(cur_sl - ep) < 1e-8) else ("TRAILING_STOP" if active_sim["beDone"] and cur_sl > ep else "STOP_LOSS")
                elif hi >= tp:
                    exit_px = tp
                    exit_reason = "TAKE_PROFIT"
                else:
                    if usarBreakEven and not active_sim["beDone"] and hi >= ep + orig_risk:
                        cur_sl = max(cur_sl, ep)
                        active_sim["sl"] = cur_sl
                        active_sim["beDone"] = True
                    if usarTSL and (active_sim["beDone"] or not usarBreakEven) and av > 0:
                        cand_sl = cl - float(trailAtrMult) * av
                        if cand_sl > cur_sl and cand_sl < tp:
                            active_sim["sl"] = cand_sl
            else:
                if hi >= cur_sl:
                    exit_px = cur_sl
                    exit_reason = "BREAKEVEN" if (active_sim["beDone"] and abs(cur_sl - ep) < 1e-8) else ("TRAILING_STOP" if active_sim["beDone"] and cur_sl < ep else "STOP_LOSS")
                elif lo <= tp:
                    exit_px = tp
                    exit_reason = "TAKE_PROFIT"
                else:
                    if usarBreakEven and not active_sim["beDone"] and lo <= ep - orig_risk:
                        cur_sl = min(cur_sl, ep)
                        active_sim["sl"] = cur_sl
                        active_sim["beDone"] = True
                    if usarTSL and (active_sim["beDone"] or not usarBreakEven) and av > 0:
                        cand_sl = cl + float(trailAtrMult) * av
                        if cand_sl < cur_sl and cand_sl > tp:
                            active_sim["sl"] = cand_sl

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

        dh = don_hi[i]
        dl = don_lo[i]
        if av <= 0 or np.isnan(dh) or np.isnan(dl):
            continue
        if float(adx14[i]) < float(minAdx):
            continue

        is_long = None
        if cl > dh and cl > ema_trend[i]:
            is_long = True
        elif cl < dl and cl < ema_trend[i]:
            is_long = False

        if is_long is None:
            continue

        risk_dist = float(slAtrMult) * av
        if risk_dist <= 1e-8:
            continue
        sl_lvl = (cl - risk_dist) if is_long else (cl + risk_dist)
        tp_lvl = (cl + risk_dist * float(minRr)) if is_long else (cl - risk_dist * float(minRr))

        signals.append({
            "datetime": ts_str,
            "direction": "LARGO" if is_long else "CORTO",
            "entryPrice": round(cl, 5),
            "stopLoss": round(sl_lvl, 5),
            "takeProfit": round(tp_lvl, 5),
            "adx": round(float(adx14[i]), 1),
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
            "ema50": _safe_list(ema_trend),
            "donchianHigh": _safe_list(don_hi),
            "donchianLow": _safe_list(don_lo),
            "atr14": _safe_list(atr14),
            "adx14": [round(float(x), 2) for x in adx14],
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
            "momentum": "ALCISTA" if closes[-1] >= ema_trend[-1] else "BAJISTA",
            "atr": round(float(atr14[-1]), 5),
            "adx": round(float(adx14[-1]), 1),
        },
    }


def evaluate_swing4h_account(idCuenta: int) -> None:
    db = SessionLocal()
    try:
        reconcile_broker_closed_trades(db, idCuenta, STRATEGY_NAME, logger)
        rows = db.execute(text(f"""
            SELECT id, symbol, Temporalidad, periodo, donchianPeriod, emaPeriod, minAdx,
                   slAtrMult, trailAtrMult, minRr, operar, usarBreakEven, usarTSL, multiplicadorRiesgo
            FROM `{TABLE_NAME}`
            WHERE idCuenta = :idc AND (borrado = 0 OR borrado IS NULL)
              AND (operar = 1 OR EXISTS (
                  SELECT 1 FROM trades t
                  WHERE t.idCuenta = :idc AND UPPER(t.strategy) LIKE '%SWING4H%'
                    AND (REPLACE(t.symbol, '/', '') = REPLACE(symbol, '/', '') OR t.setup = symbol)
                    AND t.status = 'OPEN'
              ))
        """), {"idc": idCuenta}).mappings().fetchall()
        rows = sort_configs_by_entry_priority(db, idCuenta, STRATEGY_NAME, rows)

        for rec in rows:
            sym = str(rec["symbol"])
            tf = str(rec["Temporalidad"] or "4h").lower()
            df = fetchVwapCandlesHistory(symbol=sym, timeframe=tf, days=max(90, int(rec["periodo"] or 180)), limit=1500)
            if df is None or df.empty or len(df) < 60:
                continue

            cur_px = float(df["close"].iloc[-1])
            df_closed = drop_unclosed_tail_candle(df, tf)
            if df_closed is None or df_closed.empty or len(df_closed) < 60:
                continue

            res = calculateSwing4hAnalysis(
                df=df_closed, symbol=sym, timeframe=tf,
                donchianPeriod=int(rec["donchianPeriod"] or 15),
                emaPeriod=int(rec["emaPeriod"] or 50),
                minAdx=float(rec["minAdx"] or 18.0),
                slAtrMult=float(rec["slAtrMult"] or 1.8),
                trailAtrMult=float(rec["trailAtrMult"] or 1.5),
                minRr=float(rec["minRr"] or 3.0),
                usarBreakEven=bool(rec["usarBreakEven"]),
                usarTSL=bool(rec["usarTSL"]),
            )
            atr_list = res.get("indicators", {}).get("atr14") or []
            cur_atr = float(atr_list[-1]) if (atr_list and atr_list[-1] is not None) else 0.0
            trail_mult = float(rec["trailAtrMult"] or 1.5)

            open_tr = db.execute(text("""
                SELECT idTrade, direction, entryPrice, stopLoss, takeProfit, isBreakEven
                FROM trades
                WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%SWING4H%'
                  AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                  AND status = 'OPEN'
                ORDER BY idTrade ASC LIMIT 1
            """), {"idc": idCuenta, "sym": sym}).mappings().first()

            if open_tr:
                d_u = str(open_tr["direction"] or "").upper()
                is_long_open = d_u in ("LONG", "LARGO", "BUY")
                trail_ref = None
                if cur_atr > 0:
                    trail_ref = (cur_px - trail_mult * cur_atr) if is_long_open else (cur_px + trail_mult * cur_atr)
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
        evaluate_account_fn=evaluate_swing4h_account,
        lock_path="/tmp/microSwing4h.lock",
        logger=logger,
        poll_seconds=45,
    )


if __name__ == "__main__":
    main()
