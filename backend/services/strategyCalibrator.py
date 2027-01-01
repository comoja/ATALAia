"""
strategyCalibrator.py
Motor único, determinístico y paralelo (ProcessPoolExecutor) de calibración automática
para las 7 estrategias de ATALAia.

Reutilizado de forma idéntica por:
  1. El botón "Calibrar" en la Sección 2 de cada estrategia (POST /api/v1/calibrate/{strategy})
  2. El proceso sabatino (weekendOrchestrator.py -> run_saturday_calibration_for_strategy),
     garantizando resultados idénticos al botón independiente.

Paralelismo real sin GIL:
  - Usa un ProcessPoolExecutor persistente con contexto 'spawn' (5 workers sobre 12 núcleos),
    evaluando todas las temporalidades en paralelo real sin compartir conexiones MySQL ni locks.
  - La reducción de resultados se hace siempre en el orden fijo de temporalidades para mantener
    determinismo al 100%.

Criterio de selección acordado:
  - Mayor PnL neto (netProfit) con mínimo 3 trades en el periodo (sin restringir WR).
  - Fallback determinístico: si ninguna combinación alcanza 3 trades, gana el mayor netProfit
    con >= 1 trade.
"""

import os
import sys
import math
import time
import json
import atexit
import asyncio
import logging
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from typing import Dict, Any, List, Optional, Tuple

from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal

logger = logging.getLogger("strategyCalibrator")

MIN_TRADES_QUALITY = 3
CALIB_MAX_WORKERS = min(5, max(2, (os.cpu_count() or 4) // 2))

_CALIB_POOL: Optional[ProcessPoolExecutor] = None


def _get_calib_pool() -> ProcessPoolExecutor:
    """Pool persistente de procesos 'spawn' para evitar overhead de arranque entre calibraciones."""
    global _CALIB_POOL
    if _CALIB_POOL is None:
        ctx = multiprocessing.get_context("spawn")
        _CALIB_POOL = ProcessPoolExecutor(max_workers=CALIB_MAX_WORKERS, mp_context=ctx)
    return _CALIB_POOL


def _shutdown_calib_pool() -> None:
    global _CALIB_POOL
    if _CALIB_POOL is not None:
        try:
            _CALIB_POOL.shutdown(wait=False, cancel_futures=True)
        except Exception:
            pass
        _CALIB_POOL = None


atexit.register(_shutdown_calib_pool)


def _is_better_candidate(
    cand_pnl: float,
    cand_trades: int,
    cand_pf: float,
    best_pnl: Optional[float],
    best_trades: int,
    best_pf: float
) -> bool:
    if math.isnan(cand_pnl) or math.isinf(cand_pnl):
        return False
    if cand_trades <= 0:
        return False
    if best_pnl is None:
        return True

    cand_qual = cand_trades >= MIN_TRADES_QUALITY
    best_qual = best_trades >= MIN_TRADES_QUALITY
    if cand_qual and not best_qual:
        return True
    if not cand_qual and best_qual:
        return False

    if cand_pnl > best_pnl + 1e-6:
        return True
    if abs(cand_pnl - best_pnl) <= 1e-6 and cand_pf > best_pf + 1e-6:
        return True
    return False


def _compute_recency_weighted_pnl(trades_list: Any, fallback_pnl: float) -> float:
    """
    Pondera los trades simulados por recencia:
      - 50% últimos 14 días
      - 30% días 15–30
      - 20% días 31+
    Evita sobreajustar a 5 días mientras prioriza el régimen reciente del mercado.
    """
    if not isinstance(trades_list, list) or len(trades_list) < 3:
        return round(float(fallback_pnl or 0.0), 2)
    try:
        from datetime import datetime as _dt
        parsed = []
        for t in trades_list:
            if not isinstance(t, dict):
                continue
            pnl_v = float(t.get("pnl", t.get("netPnl", 0.0)) or 0.0)
            ts_raw = t.get("exitTime") or t.get("closeTime") or t.get("entryTime") or t.get("openTime") or t.get("time")
            ts_dt = None
            if isinstance(ts_raw, _dt):
                ts_dt = ts_raw.replace(tzinfo=None)
            elif ts_raw:
                s_ts = str(ts_raw).strip()[:19].replace("T", " ")
                for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                    try:
                        ts_dt = _dt.strptime(s_ts[:len(fmt) + 2 if fmt == "%Y-%m-%d" else 19], fmt)
                        break
                    except Exception:
                        pass
            if ts_dt is not None:
                parsed.append((ts_dt, pnl_v))
        if len(parsed) < 3:
            return round(float(fallback_pnl or 0.0), 2)
        max_dt = max(x[0] for x in parsed)
        b0 = sum(p for d, p in parsed if (max_dt - d).days <= 14)
        b1 = sum(p for d, p in parsed if 14 < (max_dt - d).days <= 30)
        b2 = sum(p for d, p in parsed if (max_dt - d).days > 30)
        w_pnl = 0.50 * b0 + 0.30 * b1 + 0.20 * b2
        return round(w_pnl * 3.0, 2)  # escala equivalente a 3 bloques
    except Exception:
        return round(float(fallback_pnl or 0.0), 2)


def _extract_metrics_summary(m: Dict[str, Any], initial_capital: float = 1000.0) -> Dict[str, Any]:
    net_pnl = float(m.get("netProfit", m.get("totalPnl", 0.0)) or 0.0)
    wr = float(m.get("winRate", 0.0) or 0.0)
    pf = float(m.get("profitFactor", 0.0) or 0.0)
    wr_usd = round((pf / (pf + 1.0)) * 100.0, 1) if pf > 0 else 0.0
    tr = int(m.get("totalTrades", 0) or 0)
    dd = float(m.get("maxDrawdownPct", m.get("maxDrawdown", 0.0)) or 0.0)
    ret_pct = m.get("totalReturnPct")
    if ret_pct is None:
        ret_pct = round((net_pnl / initial_capital * 100.0), 2) if initial_capital > 0 else 0.0
    else:
        ret_pct = float(ret_pct or 0.0)
    recency_pnl = _compute_recency_weighted_pnl(m.get("trades"), net_pnl)
    return {
        "netProfit": round(net_pnl, 2),
        "recencyWeightedPnl": recency_pnl,
        "winRate": round(wr, 2),
        "wrUsd": wr_usd,
        "profitFactor": round(pf, 2),
        "totalTrades": tr,
        "maxDrawdownPct": round(dd, 2),
        "totalReturnPct": round(ret_pct, 2),
    }


def _get_symbol_trading_specs(dbSession, symbol: str) -> Dict[str, float]:
    clean = (symbol or "").replace("/", "").replace("_", "").upper().strip()
    row = dbSession.execute(text("""
        SELECT min_lots, margen, pip
        FROM symbols
        WHERE UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :s
        LIMIT 1
    """), {"s": clean}).fetchone()
    min_lots = float(row[0]) if (row and row[0] is not None and float(row[0]) > 0) else 1000.0
    raw_m = float(row[1]) if (row and row[1] is not None and float(row[1]) > 0) else 3.33
    margen_pct = raw_m if raw_m >= 0.05 else raw_m * 100.0
    pip_sz = float(row[2]) if (row and row[2] is not None and float(row[2]) > 0) else (0.01 if "JPY" in clean else 0.0001)
    return {"minLots": min_lots, "margenPct": margen_pct, "pipSize": pip_sz}


def _reduce_tf_results(
    tf_outputs: List[Tuple[int, Optional[Dict[str, Any]]]]
) -> Tuple[int, Optional[Dict[str, Any]], Dict[str, Any]]:
    tested = 0
    best_pnl: Optional[float] = None
    best_trades = 0
    best_pf = 0.0
    best_cfg: Optional[Dict[str, Any]] = None
    best_metrics: Dict[str, Any] = {}
    for t_cnt, best_item in tf_outputs:
        tested += int(t_cnt or 0)
        if not best_item:
            continue
        if _is_better_candidate(
            best_item["pnl"], best_item["trades"], best_item["pf"],
            best_pnl, best_trades, best_pf
        ):
            best_pnl = best_item["pnl"]
            best_trades = best_item["trades"]
            best_pf = best_item["pf"]
            best_cfg = best_item["cfg"]
            best_metrics = best_item["metrics"]
    return tested, best_cfg, best_metrics


def _map_parallel(worker_fn, args_list: List[Tuple]) -> List[Tuple[int, Optional[Dict[str, Any]]]]:
    if len(args_list) <= 1:
        return [worker_fn(a) for a in args_list]
    try:
        pool = _get_calib_pool()
        return list(pool.map(worker_fn, args_list))
    except Exception as e:
        logger.warning(f"[strategyCalibrator] Fallback secuencial (pool error: {e})")
        return [worker_fn(a) for a in args_list]


# =============================================================================
# 1. RATIOS (Worker por temporalidad + Orquestador paralelo)
# =============================================================================
def _worker_ratio_tf(args: Tuple) -> Tuple[int, Optional[Dict[str, Any]]]:
    pairA, pairB, tf, use_days, idCuenta, emaRapida, emaLenta, capital = args
    from backend.api.routes import get_cruces_ema_pair_analysis

    entradas = ["Selectiva", "Exhaustiva"]
    cierres = ["Tolerante", "Reactivo", "Sincrono"]

    async def _run_tf() -> Tuple[int, Optional[Dict[str, Any]]]:
        tested = 0
        best_item: Optional[Dict[str, Any]] = None
        tol_best: Optional[Dict[str, Any]] = None

        async def _eval_one(ent: str, cie: str, umb: float) -> Optional[Dict[str, Any]]:
            nonlocal tested, best_item, tol_best
            tested += 1
            try:
                res = await get_cruces_ema_pair_analysis(
                    pairA=pairA,
                    pairB=pairB,
                    timeframe=tf,
                    days=use_days,
                    smaPeriod=emaRapida,
                    idCuenta=idCuenta,
                    tipoEntrada=ent,
                    tipoCierre=cie,
                    umbralDiferencia=umb,
                    cierreDivergencia=(cie == "Reactivo"),
                )
                if not isinstance(res, dict):
                    return None
                sb = res.get("signalBacktest") or {}
                m = sb.get("combined") or sb.get("metrics") or res.get("metrics") or {}
                if not isinstance(m, dict):
                    return None
                pnl = float(m.get("netProfit", m.get("totalPnl", 0.0)) or 0.0)
                tr = int(m.get("totalTrades", 0) or 0)
                pf = float(m.get("profitFactor", 0.0) or 0.0)
                init_cap = float(m.get("initialCapital") or capital or 10000.0)
                item = {
                    "pnl": pnl,
                    "trades": tr,
                    "pf": pf,
                    "metrics": _extract_metrics_summary(m, initial_capital=init_cap),
                    "cfg": {
                        "temporalidad": tf,
                        "periodo": use_days,
                        "emaRapida": emaRapida,
                        "emaLenta": emaLenta,
                        "tipoEntrada": ent,
                        "tipoCierre": cie,
                        "umbralDiferencia": umb,
                    },
                }
                if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                    best_item = item
                if cie == "Tolerante":
                    if tol_best is None or _is_better_candidate(pnl, tr, pf, tol_best["pnl"], tol_best["trades"], tol_best["pf"]):
                        tol_best = item
                return item
            except Exception:
                return None

        for ent in entradas:
            for cie in cierres:
                await _eval_one(ent, cie, 0.20)
        if tol_best is not None:
            for umb in (0.15, 0.25):
                await _eval_one(tol_best["cfg"]["tipoEntrada"], "Tolerante", umb)
        return tested, best_item

    return asyncio.run(_run_tf())


def calibrate_ratio(
    pairA: str,
    pairB: str,
    days: int = 180,
    idCuenta: Optional[int] = None,
    emaRapida: int = 2,
    emaLenta: int = 20,
    capital: float = 10000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    use_days = int(days) if (days is not None and int(days) > 0) else 180
    timeframes = ["15min", "30min", "1h", "4h", "1d"]
    tasks = [(pairA, pairB, tf, use_days, idCuenta, emaRapida, emaLenta, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_ratio_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)

    if not best_cfg:
        return {
            "status": "ERROR",
            "strategy": "RATIO",
            "symbol": f"{pairA} - {pairB}",
            "message": "No se encontraron combinaciones válidas con operaciones suficientes.",
            "testedCount": tested,
            "elapsedSec": round(time.time() - t0, 2),
        }

    return {
        "status": "success",
        "strategy": "RATIO",
        "symbol": f"{pairA} - {pairB}",
        "bestParams": best_cfg,
        "metrics": best_metrics,
        "testedCount": tested,
        "elapsedSec": round(time.time() - t0, 2),
    }


# =============================================================================
# 2. RIDER / CART (Worker por temporalidad + Orquestador paralelo)
# =============================================================================
def _worker_rider_tf(args: Tuple) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, horaInicio, horaFin, capital, specs = args
    from backend.services.microCart import fetchCartPriceHistory, runCartBacktest
    from backend.services.microRatio import calculateSymbolNATR

    lookback = 30 if tf == "15min" else (60 if tf == "30min" else (120 if tf == "1h" else 240))
    df = fetchCartPriceHistory(symbol, timeframe=tf, days=lookback)
    if df is None or df.empty or len(df) < 40:
        return 0, None

    natr_pct = None
    try:
        with SessionLocal() as db:
            natr_pct = calculateSymbolNATR(db, symbol, tf)
    except Exception:
        natr_pct = None

    windows = [14, 18, 20, 24, 28]
    multipliers = [0.5, 0.8, 1.0, 1.4]
    tested = 0
    best_item: Optional[Dict[str, Any]] = None
    top_pairs: List[Tuple[float, int, float]] = []

    for win in windows:
        for mult in multipliers:
            tested += 1
            res = runCartBacktest(
                df=df, symbol=symbol, smaPeriod=2, carWindow=win, carMultiplier=mult,
                initialCapital=capital, minLots=specs["minLots"], margenPct=specs["margenPct"],
                pipSize=specs["pipSize"], timeframe=tf, dbSession=None, natrPct=natr_pct,
                usarTSL=True, salirBreakeven=True, filtroHorario=True,
                horaInicio=horaInicio, horaFin=horaFin, esperarCierreVela=False,
            )
            m = res.get("metrics", {})
            pnl = float(m.get("netProfit", 0.0) or 0.0)
            tr = int(m.get("totalTrades", 0) or 0)
            pf = float(m.get("profitFactor", 0.0) or 0.0)
            top_pairs.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, win, mult))
            if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                best_item = {
                    "pnl": pnl, "trades": tr, "pf": pf,
                    "metrics": _extract_metrics_summary(m, initial_capital=capital),
                    "cfg": {
                        "temporalidad": tf, "periodo": lookback, "emaRapida": 2,
                        "emaLenta": win, "carWindow": win, "emaSugerida": win,
                        "carMultiplier": mult, "salirBreakeven": True, "usarTSL": True,
                        "filtroHorario": True, "horaInicio": horaInicio, "horaFin": horaFin,
                        "esperarCierreVela": False,
                    },
                }

    top_pairs.sort(key=lambda x: x[0], reverse=True)
    for _, win, mult in top_pairs[:2]:
        for be in (True, False):
            for tsl in (True, False):
                for ecv in (False, True):
                    for fh in (True, False):
                        if be and tsl and (not ecv) and fh:
                            continue
                        tested += 1
                        res = runCartBacktest(
                            df=df, symbol=symbol, smaPeriod=2, carWindow=win, carMultiplier=mult,
                            initialCapital=capital, minLots=specs["minLots"], margenPct=specs["margenPct"],
                            pipSize=specs["pipSize"], timeframe=tf, dbSession=None, natrPct=natr_pct,
                            usarTSL=tsl, salirBreakeven=be, filtroHorario=fh,
                            horaInicio=horaInicio, horaFin=horaFin, esperarCierreVela=ecv,
                        )
                        m = res.get("metrics", {})
                        pnl = float(m.get("netProfit", 0.0) or 0.0)
                        tr = int(m.get("totalTrades", 0) or 0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                            best_item = {
                                "pnl": pnl, "trades": tr, "pf": pf,
                                "metrics": _extract_metrics_summary(m, initial_capital=capital),
                                "cfg": {
                                    "temporalidad": tf, "periodo": lookback, "emaRapida": 2,
                                    "emaLenta": win, "carWindow": win, "emaSugerida": win,
                                    "carMultiplier": mult, "salirBreakeven": be, "usarTSL": tsl,
                                    "filtroHorario": fh, "horaInicio": horaInicio, "horaFin": horaFin,
                                    "esperarCierreVela": ecv,
                                },
                            }
    return tested, best_item


def calibrate_rider(
    symbol: str,
    days: int = 180,
    idCuenta: Optional[int] = None,
    horaInicio: str = "07:00",
    horaFin: str = "16:00",
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min", "1h", "4h"]
    with SessionLocal() as db:
        specs = _get_symbol_trading_specs(db, symbol)
    tasks = [(symbol, tf, horaInicio, horaFin, capital, specs) for tf in timeframes]
    outputs = _map_parallel(_worker_rider_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)

    if not best_cfg:
        return {
            "status": "ERROR",
            "strategy": "RIDER",
            "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar RIDER en {symbol}.",
            "testedCount": tested,
            "elapsedSec": round(time.time() - t0, 2),
        }

    return {
        "status": "success",
        "strategy": "RIDER",
        "symbol": symbol,
        "bestParams": best_cfg,
        "metrics": best_metrics,
        "testedCount": tested,
        "elapsedSec": round(time.time() - t0, 2),
    }


# =============================================================================
# 3. SNIPER (Worker por temporalidad + Orquestador paralelo)
# =============================================================================
def _worker_sniper_tf(args: Tuple) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, horaInicio, horaFin, capital, pip_size = args
    from backend.services.microSniper import fetchSniperCandlesHistory, runSniperBacktest
    from Sentinel.ml import model as mlModel
    from Sentinel.analysis import technical

    lookback = 30 if tf == "5min" else (60 if tf == "15min" else (90 if tf == "30min" else 120))
    df = fetchSniperCandlesHistory(symbol, timeframe=tf, days=lookback)
    if df is None or df.empty or len(df) < 120:
        return 0, None

    pre_df = None
    pre_probas = None
    try:
        df_op = df.copy()
        col_map = {"openPrice": "open", "highPrice": "high", "lowPrice": "low", "closePrice": "close", "volume": "volume"}
        df_op = df_op.rename(columns={k: v for k, v in col_map.items() if k in df_op.columns})
        df_op = technical.add_indicators(df_op)
        model_obj = mlModel.load_model(symbol, tf)
        if model_obj is not None:
            feats = getattr(mlModel, "FEATURE_COLS", None)
            if feats and all(c in df_op.columns for c in feats):
                X = df_op[feats].fillna(0.0)
                pre_probas = model_obj.predict_proba(X)
                pre_df = df_op
    except Exception:
        pre_df = None
        pre_probas = None

    confidences = [55.0, 60.0, 65.0, 70.0]
    rrs = [1.2, 1.5, 2.0, 2.5]
    tested = 0
    best_item: Optional[Dict[str, Any]] = None

    for conf in confidences:
        for rr in rrs:
            for be in (True, False):
                for tsl in (True, False):
                    for fh in (False, True):
                        tested += 1
                        res = runSniperBacktest(
                            df=df, symbol=symbol, minConfidence=conf, minRr=rr,
                            maxRr=max(2.5, rr + 1.0), initialCapital=capital,
                            usarBreakEven=be, usarTSL=tsl, pipSize=pip_size, timeframe=tf,
                            precomputedProbas=pre_probas, precomputedDfOp=pre_df,
                            filtroHorario=fh, horaInicio=horaInicio, horaFin=horaFin,
                        )
                        m = res.get("metrics", {})
                        pnl = float(m.get("netProfit", 0.0) or 0.0)
                        tr = int(m.get("totalTrades", 0) or 0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                            best_item = {
                                "pnl": pnl, "trades": tr, "pf": pf,
                                "metrics": _extract_metrics_summary(m, initial_capital=capital),
                                "cfg": {
                                    "temporalidad": tf, "periodo": lookback,
                                    "minConfidence": conf, "minRr": rr, "maxRr": max(2.5, rr + 1.0),
                                    "usarBreakEven": be, "usarTSL": tsl,
                                    "filtroHorario": fh, "horaInicio": horaInicio, "horaFin": horaFin,
                                },
                            }
    return tested, best_item


def calibrate_sniper(
    symbol: str,
    days: int = 90,
    idCuenta: Optional[int] = None,
    horaInicio: str = "07:00",
    horaFin: str = "16:00",
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min", "1h"]
    with SessionLocal() as db:
        specs = _get_symbol_trading_specs(db, symbol)
    tasks = [(symbol, tf, horaInicio, horaFin, capital, specs["pipSize"]) for tf in timeframes]
    outputs = _map_parallel(_worker_sniper_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)

    if not best_cfg:
        return {
            "status": "ERROR",
            "strategy": "SNIPER",
            "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar SNIPER en {symbol}.",
            "testedCount": tested,
            "elapsedSec": round(time.time() - t0, 2),
        }

    return {
        "status": "success",
        "strategy": "SNIPER",
        "symbol": symbol,
        "bestParams": best_cfg,
        "metrics": best_metrics,
        "testedCount": tested,
        "elapsedSec": round(time.time() - t0, 2),
    }


# =============================================================================
# 4. BREAKOUT (Worker por temporalidad + Orquestador paralelo)
# =============================================================================
def _worker_breakout_tf(args: Tuple) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = args
    from backend.services.microBreakout import (
        fetchBreakoutCandlesHistory,
        calculateBreakoutRangeAndSignals,
        is_directional_tsl_asset,
    )
    from backend.services.microBreakoutOptimizer import classifyBreakoutAsset
    auto_tsl = is_directional_tsl_asset(symbol)

    df = fetchBreakoutCandlesHistory(symbol, timeframe=tf, days=days, limit=3000)
    if df is None or df.empty or len(df) < 50:
        return 0, None

    asset_class = classifyBreakoutAsset(symbol)
    if asset_class == "US_EQUITY_INDEX":
        schedules = [("NY", "09:30", ["11:30", "12:00", "13:00"])]
    elif asset_class == "METAL_ENERGY":
        schedules = [
            ("NY", "08:30", ["11:00", "12:00"]),
            ("NY", "09:30", ["11:30", "12:00"]),
            ("LONDRES", "08:00", ["10:30", "11:30"]),
        ]
    elif asset_class == "CRYPTO":
        schedules = [
            ("NY", "09:30", ["11:30", "12:30"]),
            ("LONDRES", "08:00", ["10:30", "11:30"]),
        ]
    else:
        schedules = [
            ("LONDRES", "08:00", ["10:30", "11:30", "12:00"]),
            ("NY", "08:00", ["10:30", "11:30"]),
            ("NY", "08:30", ["11:00", "12:00"]),
        ]

    durations = [15, 30]
    rrs = [1.0, 1.2, 1.5, 2.0]
    modos = ["OB_RETEST", "RANGE_RETEST", "DIRECTA"]
    tested = 0
    best_item: Optional[Dict[str, Any]] = None
    top_cores: List[Tuple[float, str, str, str, int, float, str]] = []

    for ses, h_ini, cutoffs in schedules:
        for h_fin in cutoffs:
            for dur in durations:
                for rr in rrs:
                    for modo in modos:
                        tested += 1
                        res = calculateBreakoutRangeAndSignals(
                            df=df, symbol=symbol, sesion=ses, horaInicio=h_ini,
                            duracionRangoMin=dur, horaFin=h_fin, minRr=rr,
                            usarEma200=True, usarImpulseMacd=True, cuerpoVelaMin=0.60,
                            modoEntrada=modo, usarTSL=auto_tsl,
                        )
                        m = res.get("metrics", {})
                        pnl = float(m.get("netProfit", 0.0) or 0.0)
                        tr = int(m.get("totalTrades", 0) or 0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        top_cores.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, ses, h_ini, h_fin, dur, rr, modo))
                        if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                            best_item = {
                                "pnl": pnl, "trades": tr, "pf": pf,
                                "metrics": _extract_metrics_summary(m, initial_capital=capital),
                                "cfg": {
                                    "temporalidad": tf, "periodo": days, "sesion": ses,
                                    "horaInicio": h_ini, "duracionRangoMin": dur, "horaFin": h_fin,
                                    "minRr": rr, "usarEma200": True, "usarImpulseMacd": True,
                                    "cuerpoVelaMin": 0.60, "modoEntrada": modo, "usarTSL": auto_tsl,
                                },
                            }

    top_cores.sort(key=lambda x: x[0], reverse=True)
    tsl_opts = (True,) if auto_tsl else (False, True)
    for _, ses, h_ini, h_fin, dur, rr, modo in top_cores[:6]:
        for ema in (True, False):
            for imp in (True, False):
                for tsl in tsl_opts:
                    if ema and imp and tsl == auto_tsl:
                        continue
                    tested += 1
                    res = calculateBreakoutRangeAndSignals(
                        df=df, symbol=symbol, sesion=ses, horaInicio=h_ini,
                        duracionRangoMin=dur, horaFin=h_fin, minRr=rr,
                        usarEma200=ema, usarImpulseMacd=imp, cuerpoVelaMin=0.60,
                        modoEntrada=modo, usarTSL=tsl,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                        best_item = {
                            "pnl": pnl, "trades": tr, "pf": pf,
                            "metrics": _extract_metrics_summary(m, initial_capital=capital),
                            "cfg": {
                                "temporalidad": tf, "periodo": days, "sesion": ses,
                                "horaInicio": h_ini, "duracionRangoMin": dur, "horaFin": h_fin,
                                "minRr": rr, "usarEma200": ema, "usarImpulseMacd": imp,
                                "cuerpoVelaMin": 0.60, "modoEntrada": modo, "usarTSL": tsl,
                            },
                        }
    return tested, best_item


def calibrate_breakout(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min"]
    tasks = [(symbol, tf, days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_breakout_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)

    if not best_cfg:
        return {
            "status": "ERROR",
            "strategy": "BREAKOUT",
            "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar BREAKOUT en {symbol}.",
            "testedCount": tested,
            "elapsedSec": round(time.time() - t0, 2),
        }

    return {
        "status": "success",
        "strategy": "BREAKOUT",
        "symbol": symbol,
        "bestParams": best_cfg,
        "metrics": best_metrics,
        "testedCount": tested,
        "elapsedSec": round(time.time() - t0, 2),
    }


# =============================================================================
# 5. SILVER BULLET (Worker por temporalidad + Orquestador paralelo)
# =============================================================================
def _worker_silverbullet_tf(args: Tuple) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = args
    from backend.services.microSilverBullet import fetchSilverBulletCandlesHistory, calculateSilverBulletAnalysis

    df = fetchSilverBulletCandlesHistory(symbol, timeframe=tf, days=days, limit=3500)
    if df is None or df.empty or len(df) < 100:
        return 0, None

    ventanas = ["ALL", "NY_AM", "NY_PM", "NY_OPENING", "LONDON_OPEN"]
    fvg_pcts = [0.00005, 0.0001, 0.00015]
    adx_list = [15.0, 20.0, 25.0]
    rr_list = [1.2, 1.5, 2.0]
    tested = 0
    best_item: Optional[Dict[str, Any]] = None
    top_cores: List[Tuple[float, str, float, float, float]] = []

    for vent in ventanas:
        for fvg_p in fvg_pcts:
            for adx_v in adx_list:
                for rr_v in rr_list:
                    tested += 1
                    res = calculateSilverBulletAnalysis(
                        df=df, symbol=symbol, ventana=vent, fvgMinPct=fvg_p,
                        minAdx=adx_v, minRr=rr_v, maxRr=max(3.0, rr_v + 1.0),
                        usarFiltroHtf=False, usarBreakEven=True,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    top_cores.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, vent, fvg_p, adx_v, rr_v))
                    if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                        best_item = {
                            "pnl": pnl, "trades": tr, "pf": pf,
                            "metrics": _extract_metrics_summary(m, initial_capital=capital),
                            "cfg": {
                                "temporalidad": tf, "periodo": days, "ventana": vent,
                                "fvgMinPct": fvg_p, "minAdx": adx_v, "minRr": rr_v,
                                "maxRr": max(3.0, rr_v + 1.0), "usarFiltroHtf": False, "usarBreakEven": True,
                            },
                        }

    top_cores.sort(key=lambda x: x[0], reverse=True)
    for _, vent, fvg_p, adx_v, rr_v in top_cores[:6]:
        for modo_e in ("SILVER_BULLET", "IMBALANCE_SESION", "AMBOS"):
            for htf in (False, True):
                for be in (True, False):
                    if modo_e == "SILVER_BULLET" and (not htf) and be:
                        continue
                    tested += 1
                    res = calculateSilverBulletAnalysis(
                        df=df, symbol=symbol, ventana=vent, fvgMinPct=fvg_p,
                        minAdx=adx_v, minRr=rr_v, maxRr=max(3.0, rr_v + 1.0),
                        usarFiltroHtf=htf, usarBreakEven=be, modoEntrada=modo_e,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                        best_item = {
                            "pnl": pnl, "trades": tr, "pf": pf,
                            "metrics": _extract_metrics_summary(m, initial_capital=capital),
                            "cfg": {
                                "temporalidad": tf, "periodo": days, "ventana": vent,
                                "fvgMinPct": fvg_p, "minAdx": adx_v, "minRr": rr_v,
                                "maxRr": max(3.0, rr_v + 1.0), "usarFiltroHtf": htf, "usarBreakEven": be,
                                "modoEntrada": modo_e,
                            },
                        }
    return tested, best_item


def calibrate_silverbullet(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min"]
    tasks = [(symbol, tf, days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_silverbullet_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)

    if not best_cfg:
        return {
            "status": "ERROR",
            "strategy": "SILVERBULLET",
            "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar SILVER BULLET en {symbol}.",
            "testedCount": tested,
            "elapsedSec": round(time.time() - t0, 2),
        }

    return {
        "status": "success",
        "strategy": "SILVERBULLET",
        "symbol": symbol,
        "bestParams": best_cfg,
        "metrics": best_metrics,
        "testedCount": tested,
        "elapsedSec": round(time.time() - t0, 2),
    }


# =============================================================================
# 6. QTREND (Worker por temporalidad + Orquestador paralelo)
# =============================================================================
def _worker_qtrend_tf(args: Tuple) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = args
    from backend.services.microQTrend import fetchQTrendCandlesHistory, calculateQTrendAnalysis

    df = fetchQTrendCandlesHistory(symbol, timeframe=tf, days=days, limit=3500)
    if df is None or df.empty or len(df) < 100:
        return 0, None

    st_periods = [8, 10, 14]
    st_mults = [2.0, 3.0, 3.5]
    ema_pairs = [(7, 21), (11, 26), (11, 30), (14, 30)]
    rr_list = [1.2, 1.5, 2.0, 2.5]
    tested = 0
    best_item: Optional[Dict[str, Any]] = None
    top_cores: List[Tuple[float, int, float, int, int, float]] = []

    for st_p in st_periods:
        for st_m in st_mults:
            for q_f, q_s in ema_pairs:
                for rr_v in rr_list:
                    tested += 1
                    res = calculateQTrendAnalysis(
                        df=df, symbol=symbol, supertrendPeriod=st_p, supertrendMultiplier=st_m,
                        qtrendFast=q_f, qtrendSlow=q_s, minRr=rr_v, maxCrossAge=3,
                        usarFiltroAtr=True, usarBreakEven=True,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    top_cores.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, st_p, st_m, q_f, q_s, rr_v))
                    if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                        best_item = {
                            "pnl": pnl, "trades": tr, "pf": pf,
                            "metrics": _extract_metrics_summary(m, initial_capital=capital),
                            "cfg": {
                                "temporalidad": tf, "periodo": days,
                                "supertrendPeriod": st_p, "supertrendMultiplier": st_m,
                                "qtrendFast": q_f, "qtrendSlow": q_s, "minRr": rr_v,
                                "maxCrossAge": 3, "usarFiltroAtr": True, "usarBreakEven": True,
                            },
                        }

    top_cores.sort(key=lambda x: x[0], reverse=True)
    for _, st_p, st_m, q_f, q_s, rr_v in top_cores[:5]:
        for f_atr in (True, False):
            for be in (True, False):
                if f_atr and be:
                    continue
                tested += 1
                res = calculateQTrendAnalysis(
                    df=df, symbol=symbol, supertrendPeriod=st_p, supertrendMultiplier=st_m,
                    qtrendFast=q_f, qtrendSlow=q_s, minRr=rr_v, maxCrossAge=3,
                    usarFiltroAtr=f_atr, usarBreakEven=be,
                )
                m = res.get("metrics", {})
                pnl = float(m.get("netProfit", 0.0) or 0.0)
                tr = int(m.get("totalTrades", 0) or 0)
                pf = float(m.get("profitFactor", 0.0) or 0.0)
                if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                    best_item = {
                        "pnl": pnl, "trades": tr, "pf": pf,
                        "metrics": _extract_metrics_summary(m, initial_capital=capital),
                        "cfg": {
                            "temporalidad": tf, "periodo": days,
                            "supertrendPeriod": st_p, "supertrendMultiplier": st_m,
                            "qtrendFast": q_f, "qtrendSlow": q_s, "minRr": rr_v,
                            "maxCrossAge": 3, "usarFiltroAtr": f_atr, "usarBreakEven": be,
                        },
                    }
    return tested, best_item


def calibrate_qtrend(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min", "1h"]
    tasks = [(symbol, tf, days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_qtrend_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)

    if not best_cfg:
        return {
            "status": "ERROR",
            "strategy": "QTREND",
            "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar QTREND en {symbol}.",
            "testedCount": tested,
            "elapsedSec": round(time.time() - t0, 2),
        }

    return {
        "status": "success",
        "strategy": "QTREND",
        "symbol": symbol,
        "bestParams": best_cfg,
        "metrics": best_metrics,
        "testedCount": tested,
        "elapsedSec": round(time.time() - t0, 2),
    }


# =============================================================================
# 7. ICHIMOKU (Worker por temporalidad + Orquestador paralelo)
# =============================================================================
def _worker_ichimoku_tf(args: Tuple) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = args
    from backend.services.microIchimoku import fetchIchimokuCandlesHistory, calculateIchimokuAnalysis

    df = fetchIchimokuCandlesHistory(symbol, timeframe=tf, days=days, limit=3500)
    if df is None or df.empty or len(df) < 120:
        return 0, None

    tenkan_list = [7, 9, 12]
    kijun_list = [22, 26, 30]
    senkou_list = [44, 52, 60]
    rr_list = [1.2, 1.5, 1.8, 2.0, 2.5]
    tested = 0
    best_item: Optional[Dict[str, Any]] = None
    top_cores: List[Tuple[float, int, int, int, float]] = []

    for t_p in tenkan_list:
        for k_p in kijun_list:
            for s_p in senkou_list:
                for rr_v in rr_list:
                    tested += 1
                    res = calculateIchimokuAnalysis(
                        df=df, symbol=symbol, timeframe=tf, tenkanPeriod=t_p, kijunPeriod=k_p,
                        senkouPeriod=s_p, displacement=26, minRr=rr_v,
                        usarFiltroHtf=True, usarFiltroBb=False, usarBreakEven=True, usarTSL=False,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    top_cores.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, t_p, k_p, s_p, rr_v))
                    if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                        best_item = {
                            "pnl": pnl, "trades": tr, "pf": pf,
                            "metrics": _extract_metrics_summary(m, initial_capital=capital),
                            "cfg": {
                                "temporalidad": tf, "periodo": days,
                                "tenkanPeriod": t_p, "kijunPeriod": k_p, "senkouPeriod": s_p,
                                "displacement": 26, "minRr": rr_v,
                                "usarFiltroHtf": True, "usarFiltroBb": False,
                                "usarBreakEven": True, "usarTSL": False,
                            },
                        }

    top_cores.sort(key=lambda x: x[0], reverse=True)
    for _, t_p, k_p, s_p, rr_v in top_cores[:4]:
        for htf in (True, False):
            for bb in (False, True):
                for be in (True, False):
                    for tsl in (False, True):
                        if htf and (not bb) and be and (not tsl):
                            continue
                        tested += 1
                        res = calculateIchimokuAnalysis(
                            df=df, symbol=symbol, timeframe=tf, tenkanPeriod=t_p, kijunPeriod=k_p,
                            senkouPeriod=s_p, displacement=26, minRr=rr_v,
                            usarFiltroHtf=htf, usarFiltroBb=bb, usarBreakEven=be, usarTSL=tsl,
                        )
                        m = res.get("metrics", {})
                        pnl = float(m.get("netProfit", 0.0) or 0.0)
                        tr = int(m.get("totalTrades", 0) or 0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        if best_item is None or _is_better_candidate(pnl, tr, pf, best_item["pnl"], best_item["trades"], best_item["pf"]):
                            best_item = {
                                "pnl": pnl, "trades": tr, "pf": pf,
                                "metrics": _extract_metrics_summary(m, initial_capital=capital),
                                "cfg": {
                                    "temporalidad": tf, "periodo": days,
                                    "tenkanPeriod": t_p, "kijunPeriod": k_p, "senkouPeriod": s_p,
                                    "displacement": 26, "minRr": rr_v,
                                    "usarFiltroHtf": htf, "usarFiltroBb": bb,
                                    "usarBreakEven": be, "usarTSL": tsl,
                                },
                            }
    return tested, best_item


def calibrate_ichimoku(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min", "1h", "4h"]
    tasks = [(symbol, tf, days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_ichimoku_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)

    if not best_cfg:
        return {
            "status": "ERROR",
            "strategy": "ICHIMOKU",
            "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar ICHIMOKU en {symbol}.",
            "testedCount": tested,
            "elapsedSec": round(time.time() - t0, 2),
        }

    return {
        "status": "success",
        "strategy": "ICHIMOKU",
        "symbol": symbol,
        "bestParams": best_cfg,
        "metrics": best_metrics,
        "testedCount": tested,
        "elapsedSec": round(time.time() - t0, 2),
    }


def _worker_vwap_tf(task: Tuple[str, str, int, float]) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = task
    from backend.services.microVwap import fetchVwapCandlesHistory, calculateVwapAnalysis

    df = fetchVwapCandlesHistory(symbol=symbol, timeframe=tf, days=days, limit=3500)
    if df is None or df.empty or len(df) < 60:
        return 0, None

    tested = 0
    best_item = None
    top_cores = []
    for ef, es in ((7, 18), (9, 21), (12, 26)):
        for min_adx in (18.0, 20.0, 25.0):
            for min_rr in (1.5, 2.0, 2.5):
                for use_be in (True, False):
                    for use_tsl in (False, True):
                        tested += 1
                        res = calculateVwapAnalysis(
                            df=df, symbol=symbol, timeframe=tf,
                            emaFast=ef, emaSlow=es, adxPeriod=14,
                            minAdx=min_adx, minRr=min_rr, maxCrossAge=4,
                            usarBreakEven=use_be, usarTSL=use_tsl,
                            initialCapital=capital, riskPct=1.0,
                        )
                        m = res.get("backtestMetrics") or {}
                        trades = int(m.get("totalTrades") or 0)
                        if trades < 3:
                            continue
                        pnl = float(m.get("netProfit") or 0.0)
                        pf = float(m.get("profitFactor") or 0.0)
                        top_cores.append((pnl, pf, trades, ef, es, min_adx, min_rr, use_be, use_tsl))
                        if best_item is None or _is_better_candidate(
                            pnl, trades, pf, best_item["pnl"], best_item["trades"], best_item["pf"]
                        ):
                            best_item = {
                                "pnl": pnl,
                                "trades": trades,
                                "pf": pf,
                                "metrics": _extract_metrics_summary(m, initial_capital=capital),
                                "cfg": {
                                    "temporalidad": tf,
                                    "periodo": days,
                                    "emaFast": ef,
                                    "emaSlow": es,
                                    "adxPeriod": 14,
                                    "minAdx": min_adx,
                                    "minRr": min_rr,
                                    "maxCrossAge": 4,
                                    "usarBreakEven": use_be,
                                    "usarTSL": use_tsl,
                                },
                            }

    # Fase 2: refinar ventana de cruce fresca (2, 3, 4, 6 velas) sobre los 6 mejores núcleos
    top_cores.sort(key=lambda x: (x[0], x[1]), reverse=True)
    for _, _, _, ef, es, min_adx, min_rr, use_be, use_tsl in top_cores[:6]:
        for mca in (2, 3, 4, 6):
            tested += 1
            res = calculateVwapAnalysis(
                df=df, symbol=symbol, timeframe=tf,
                emaFast=ef, emaSlow=es, adxPeriod=14,
                minAdx=min_adx, minRr=min_rr, maxCrossAge=mca,
                usarBreakEven=use_be, usarTSL=use_tsl,
                initialCapital=capital, riskPct=1.0,
            )
            m = res.get("backtestMetrics") or {}
            trades = int(m.get("totalTrades") or 0)
            if trades < 3:
                continue
            pnl = float(m.get("netProfit") or 0.0)
            pf = float(m.get("profitFactor") or 0.0)
            if best_item is None or _is_better_candidate(
                pnl, trades, pf, best_item["pnl"], best_item["trades"], best_item["pf"]
            ):
                best_item = {
                    "pnl": pnl,
                    "trades": trades,
                    "pf": pf,
                    "metrics": _extract_metrics_summary(m, initial_capital=capital),
                    "cfg": {
                        "temporalidad": tf,
                        "periodo": days,
                        "emaFast": ef,
                        "emaSlow": es,
                        "adxPeriod": 14,
                        "minAdx": min_adx,
                        "minRr": min_rr,
                        "maxCrossAge": mca,
                        "usarBreakEven": use_be,
                        "usarTSL": use_tsl,
                    },
                }
    return tested, best_item


def calibrate_vwap(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min", "1h", "4h"]
    tasks = [(symbol, tf, days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_vwap_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)

    if not best_cfg:
        return {
            "status": "ERROR",
            "strategy": "VWAP",
            "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar VWAP en {symbol}.",
            "testedCount": tested,
            "elapsedSec": round(time.time() - t0, 2),
        }

    best_metrics = _recompute_realistic_metrics_for_winner("VWAP", symbol, best_cfg, best_metrics, idCuenta=idCuenta, fallback_capital=capital)
    return {
        "status": "success",
        "strategy": "VWAP",
        "symbol": symbol,
        "bestParams": best_cfg,
        "metrics": best_metrics,
        "testedCount": tested,
        "elapsedSec": round(time.time() - t0, 2),
    }


def calibrate_strategy(strategy: str, **kwargs) -> Dict[str, Any]:
    s = (strategy or "").strip().upper().replace(" ", "").replace("_", "")
    if s in ("RATIO", "RATIOS"):
        return calibrate_ratio(**kwargs)
    if s in ("RIDER", "CART"):
        return calibrate_rider(**kwargs)
    if s == "SNIPER":
        return calibrate_sniper(**kwargs)
    if s == "BREAKOUT":
        return calibrate_breakout(**kwargs)
    if s in ("SILVERBULLET", "SB"):
        return calibrate_silverbullet(**kwargs)
    if s in ("QTREND", "QT"):
        return calibrate_qtrend(**kwargs)
    if s in ("ICHIMOKU", "ICHI"):
        return calibrate_ichimoku(**kwargs)
    if s in ("VWAP", "VWAPPULSE"):
        return calibrate_vwap(**kwargs)
    if s in ("PATRON4H", "PATRON"):
        return calibrate_patron4h(**kwargs)
    if s in ("SPEEDBOT", "SPEED"):
        return calibrate_speedbot(**kwargs)
    if s in ("SWING4H", "SWING"):
        return calibrate_swing4h(**kwargs)
    if s in ("PENDULUM", "RANGO", "REVERSION"):
        return calibrate_pendulum(**kwargs)
    if s in ("SWEEP", "TURTLESOUP"):
        return calibrate_sweep(**kwargs)
    if s in ("FIBONACCI", "FIBO", "GOLDEN"):
        return calibrate_fibonacci(**kwargs)
    return {"status": "ERROR", "message": f"Estrategia no soportada: {strategy}"}


def _worker_patron4h_tf(task: Tuple[str, str, int, float]) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = task
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microPatron4h import calculatePatron4hAnalysis

    df = fetchVwapCandlesHistory(symbol=symbol, timeframe=tf, days=days, limit=2500)
    if df is None or df.empty or len(df) < 35:
        return 0, None

    tested = 0
    best_item = None
    for fvg_pct in (0.00005, 0.0001, 0.0002):
        for disp_pct in (0.0003, 0.0005, 0.001):
            for atr_m in (1.2, 1.5, 2.0):
                for min_rr in (1.2, 1.5, 2.0, 2.5):
                    for use_be in (True, False):
                        tested += 1
                        res = calculatePatron4hAnalysis(
                            df=df, symbol=symbol, timeframe=tf,
                            fvgMinPct=fvg_pct, displacementPct=disp_pct,
                            atrMult=atr_m, minRr=min_rr,
                            usarBreakEven=use_be, usarTSL=False,
                            initialCapital=capital, riskPct=1.0,
                        )
                        m = res.get("backtestMetrics") or {}
                        trades = int(m.get("totalTrades") or 0)
                        if trades < 3:
                            continue
                        pnl = float(m.get("netProfit") or 0.0)
                        pf = float(m.get("profitFactor") or 0.0)
                        if best_item is None or _is_better_candidate(
                            pnl, trades, pf, best_item["pnl"], best_item["trades"], best_item["pf"]
                        ):
                            best_item = {
                                "pnl": pnl, "trades": trades, "pf": pf,
                                "metrics": _extract_metrics_summary(m, initial_capital=capital),
                                "cfg": {
                                    "temporalidad": tf, "periodo": days,
                                    "fvgMinPct": fvg_pct, "displacementPct": disp_pct,
                                    "atrMult": atr_m, "minRr": min_rr,
                                    "usarBreakEven": use_be, "usarTSL": False,
                                },
                            }
    return tested, best_item


def calibrate_patron4h(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["30min", "1h", "4h"]
    tasks = [(symbol, tf, days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_patron4h_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)
    if not best_cfg:
        return {
            "status": "ERROR", "strategy": "PATRON4H", "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar PATRON4H en {symbol}.",
            "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
        }
    best_metrics = _recompute_realistic_metrics_for_winner("PATRON4H", symbol, best_cfg, best_metrics, idCuenta=idCuenta, fallback_capital=capital)
    return {
        "status": "success", "strategy": "PATRON4H", "symbol": symbol,
        "bestParams": best_cfg, "metrics": best_metrics,
        "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
    }


def _worker_speedbot_tf(task: Tuple[str, str, int, float]) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = task
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microSpeedBot import calculateSpeedBotAnalysis

    df = fetchVwapCandlesHistory(symbol=symbol, timeframe=tf, days=days, limit=3000)
    if df is None or df.empty or len(df) < 50:
        return 0, None

    tested = 0
    best_item = None
    for atr_m in (1.0, 1.2, 1.5, 1.8):
        for body_r in (0.65, 0.75, 0.80):
            for conf_r in (0.30, 0.45, 0.60):
                for min_rr in (1.5, 2.0, 2.5):
                    for use_be in (True, False):
                        tested += 1
                        res = calculateSpeedBotAnalysis(
                            df=df, symbol=symbol, timeframe=tf,
                            atrMult=atr_m, bodyRatio=body_r, confirmRatio=conf_r,
                            minRr=min_rr, usarBreakEven=use_be, usarTSL=False,
                            initialCapital=capital, riskPct=1.0,
                        )
                        m = res.get("backtestMetrics") or {}
                        trades = int(m.get("totalTrades") or 0)
                        if trades < 3:
                            continue
                        pnl = float(m.get("netProfit") or 0.0)
                        pf = float(m.get("profitFactor") or 0.0)
                        if best_item is None or _is_better_candidate(
                            pnl, trades, pf, best_item["pnl"], best_item["trades"], best_item["pf"]
                        ):
                            best_item = {
                                "pnl": pnl, "trades": trades, "pf": pf,
                                "metrics": _extract_metrics_summary(m, initial_capital=capital),
                                "cfg": {
                                    "temporalidad": tf, "periodo": days,
                                    "atrMult": atr_m, "bodyRatio": body_r,
                                    "confirmRatio": conf_r, "minRr": min_rr,
                                    "usarBreakEven": use_be, "usarTSL": False,
                                },
                            }
    return tested, best_item


def calibrate_speedbot(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min", "1h"]
    tasks = [(symbol, tf, days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_speedbot_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)
    if not best_cfg:
        return {
            "status": "ERROR", "strategy": "SPEEDBOT", "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar SPEEDBOT en {symbol}.",
            "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
        }
    best_metrics = _recompute_realistic_metrics_for_winner("SPEEDBOT", symbol, best_cfg, best_metrics, idCuenta=idCuenta, fallback_capital=capital)
    return {
        "status": "success", "strategy": "SPEEDBOT", "symbol": symbol,
        "bestParams": best_cfg, "metrics": best_metrics,
        "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
    }


def _worker_swing4h_tf(task: Tuple[str, str, int, float]) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = task
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microSwing4h import calculateSwing4hAnalysis

    df = fetchVwapCandlesHistory(symbol=symbol, timeframe=tf, days=max(120, days), limit=1500)
    if df is None or df.empty or len(df) < 65:
        return 0, None

    tested = 0
    best_item = None
    for don_p in (15, 20):
        for min_adx in (18.0, 20.0):
            for min_rr in (2.5, 3.0):
                tested += 1
                res = calculateSwing4hAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    donchianPeriod=don_p, emaPeriod=50, minAdx=min_adx,
                    slAtrMult=1.8, trailAtrMult=1.5, minRr=min_rr,
                    usarBreakEven=True, usarTSL=True,
                    initialCapital=capital, riskPct=1.0,
                )
                m = res.get("backtestMetrics") or {}
                trades = int(m.get("totalTrades") or 0)
                if trades < 4:
                    continue
                pnl = float(m.get("netProfit") or 0.0)
                pf = float(m.get("profitFactor") or 0.0)
                if best_item is None or _is_better_candidate(
                    pnl, trades, pf, best_item["pnl"], best_item["trades"], best_item["pf"]
                ):
                    best_item = {
                        "pnl": pnl, "trades": trades, "pf": pf,
                        "metrics": _extract_metrics_summary(m, initial_capital=capital),
                        "cfg": {
                            "temporalidad": tf, "periodo": max(120, days),
                            "donchianPeriod": don_p, "emaPeriod": 50,
                            "minAdx": min_adx, "slAtrMult": 1.8,
                            "trailAtrMult": 1.5, "minRr": min_rr,
                            "usarBreakEven": True, "usarTSL": True,
                        },
                    }
    return tested, best_item


def calibrate_swing4h(
    symbol: str,
    days: int = 180,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    eff_days = max(120, int(days or 180))
    timeframes = ["4h"]
    tasks = [(symbol, tf, eff_days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_swing4h_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)
    if not best_cfg:
        return {
            "status": "ERROR", "strategy": "SWING4H", "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar SWING4H en {symbol}.",
            "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
        }
    best_metrics = _recompute_realistic_metrics_for_winner("SWING4H", symbol, best_cfg, best_metrics, idCuenta=idCuenta, fallback_capital=capital)
    return {
        "status": "success", "strategy": "SWING4H", "symbol": symbol,
        "bestParams": best_cfg, "metrics": best_metrics,
        "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
    }


def _worker_pendulum_tf(task: Tuple[str, str, int, float]) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = task
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microPendulum import calculatePendulumAnalysis

    df = fetchVwapCandlesHistory(symbol=symbol, timeframe=tf, days=days, limit=2500)
    if df is None or df.empty or len(df) < 50:
        return 0, None

    tested = 0
    best_item = None
    for max_adx in (20.0, 24.0):
        for bb_std in (2.0, 2.2):
            for rsi_l in (32.0, 36.0):
                for min_rr in (1.2, 1.5, 2.0):
                    tested += 1
                    res = calculatePendulumAnalysis(
                        df=df, symbol=symbol, timeframe=tf,
                        maxAdx=max_adx, bbStd=bb_std, rsiLow=rsi_l,
                        slAtrMult=1.5, minRr=min_rr,
                        usarBreakEven=True, usarTSL=False,
                        initialCapital=capital, riskPct=1.0,
                    )
                    m = res.get("backtestMetrics") or {}
                    trades = int(m.get("totalTrades") or 0)
                    if trades < 4:
                        continue
                    pnl = float(m.get("netProfit") or 0.0)
                    pf = float(m.get("profitFactor") or 0.0)
                    if best_item is None or _is_better_candidate(
                        pnl, trades, pf, best_item["pnl"], best_item["trades"], best_item["pf"]
                    ):
                        best_item = {
                            "pnl": pnl, "trades": trades, "pf": pf,
                            "metrics": _extract_metrics_summary(m, initial_capital=capital),
                            "cfg": {
                                "temporalidad": tf, "periodo": days,
                                "maxAdx": max_adx, "bbStd": bb_std, "rsiLow": rsi_l,
                                "slAtrMult": 1.5, "minRr": min_rr,
                                "usarBreakEven": True, "usarTSL": False,
                            },
                        }
    return tested, best_item


def calibrate_pendulum(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    timeframes = ["15min", "30min", "1h"]
    tasks = [(symbol, tf, int(days or 60), capital) for tf in timeframes]
    outputs = _map_parallel(_worker_pendulum_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)
    if not best_cfg:
        return {
            "status": "ERROR", "strategy": "PENDULUM", "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar PENDULUM en {symbol}.",
            "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
        }
    best_metrics = _recompute_realistic_metrics_for_winner("PENDULUM", symbol, best_cfg, best_metrics, idCuenta=idCuenta, fallback_capital=capital)
    return {
        "status": "success", "strategy": "PENDULUM", "symbol": symbol,
        "bestParams": best_cfg, "metrics": best_metrics,
        "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
    }


def _worker_sweep_tf(task: Tuple[str, str, int, float]) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = task
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microSweep import calculateSweepAnalysis

    df = fetchVwapCandlesHistory(symbol=symbol, timeframe=tf, days=max(45, days), limit=2500)
    if df is None or df.empty or len(df) < 50:
        return 0, None

    df4h = fetchVwapCandlesHistory(symbol=symbol, timeframe="4h", days=max(120, days + 45), limit=1500)

    tested = 0
    best_item = None
    for lb in (15, 20):
        for min_w in (0.30, 0.35, 0.45):
            for min_rr in (1.8, 2.0, 2.5):
                tested += 1
                res = calculateSweepAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    lookback=lb, minWickRatio=min_w, slAtrBuffer=0.30,
                    minRr=min_rr, usarBreakEven=True, usarTSL=False,
                    initialCapital=capital, riskPct=1.0,
                    use4hTrendFilter=True, df4h=df4h,
                )
                m = res.get("backtestMetrics") or {}
                trades = int(m.get("totalTrades") or 0)
                if trades < 4:
                    continue
                pnl = float(m.get("netProfit") or 0.0)
                pf = float(m.get("profitFactor") or 0.0)
                if best_item is None or _is_better_candidate(
                    pnl, trades, pf, best_item["pnl"], best_item["trades"], best_item["pf"]
                ):
                    best_item = {
                        "pnl": pnl, "trades": trades, "pf": pf,
                        "metrics": _extract_metrics_summary(m, initial_capital=capital),
                        "cfg": {
                            "temporalidad": tf, "periodo": max(45, days),
                            "lookback": lb, "minWickRatio": min_w,
                            "slAtrBuffer": 0.30, "minRr": min_rr,
                            "usarBreakEven": True, "usarTSL": False,
                        },
                    }
    return tested, best_item


def calibrate_sweep(
    symbol: str,
    days: int = 90,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    eff_days = max(45, int(days or 90))
    timeframes = ["30min", "1h"]
    tasks = [(symbol, tf, eff_days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_sweep_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)
    if not best_cfg:
        return {
            "status": "ERROR", "strategy": "SWEEP", "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar SWEEP en {symbol}.",
            "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
        }
    best_metrics = _recompute_realistic_metrics_for_winner("SWEEP", symbol, best_cfg, best_metrics, idCuenta=idCuenta, fallback_capital=capital)
    return {
        "status": "success", "strategy": "SWEEP", "symbol": symbol,
        "bestParams": best_cfg, "metrics": best_metrics,
        "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
    }


def _worker_fibonacci_tf(task: Tuple[str, str, int, float]) -> Tuple[int, Optional[Dict[str, Any]]]:
    symbol, tf, days, capital = task
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microFibonacci import calculateFibonacciAnalysis

    df = fetchVwapCandlesHistory(symbol=symbol, timeframe=tf, days=max(120, days), limit=3000)
    if df is None or df.empty or len(df) < 220:
        return 0, None

    tested = 0
    best_item = None
    for piv in (4, 5):
        for tp_m in ("swing0", "ext1272"):
            for imp_m in (2.0, 2.5):
                tested += 1
                res = calculateFibonacciAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    pivotLen=piv, minImpAtr=imp_m, minAdx=18.0, tpMode=tp_m,
                    minRr=1.3, usarBreakEven=True, usarTSL=False,
                    initialCapital=capital, riskPct=1.0,
                )
                m = res.get("backtestMetrics") or {}
                trades = int(m.get("totalTrades") or 0)
                if trades < 4:
                    continue
                pnl = float(m.get("netProfit") or 0.0)
                pf = float(m.get("profitFactor") or 0.0)
                if best_item is None or _is_better_candidate(
                    pnl, trades, pf, best_item["pnl"], best_item["trades"], best_item["pf"]
                ):
                    best_item = {
                        "pnl": pnl, "trades": trades, "pf": pf,
                        "metrics": _extract_metrics_summary(m, initial_capital=capital),
                        "cfg": {
                            "temporalidad": tf, "periodo": max(120, days),
                            "pivotLen": piv, "minImpAtr": imp_m, "minAdx": 18.0,
                            "tpMode": tp_m, "minRr": 1.3,
                            "usarBreakEven": True, "usarTSL": False,
                        },
                    }
    return tested, best_item


def calibrate_fibonacci(
    symbol: str,
    days: int = 180,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    t0 = time.time()
    eff_days = max(120, int(days or 180))
    timeframes = ["1h", "4h"]
    tasks = [(symbol, tf, eff_days, capital) for tf in timeframes]
    outputs = _map_parallel(_worker_fibonacci_tf, tasks)
    tested, best_cfg, best_metrics = _reduce_tf_results(outputs)
    if not best_cfg:
        return {
            "status": "ERROR", "strategy": "FIBONACCI", "symbol": symbol,
            "message": f"Datos insuficientes o sin operaciones para calibrar FIBONACCI en {symbol}.",
            "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
        }
    best_metrics = _recompute_realistic_metrics_for_winner("FIBONACCI", symbol, best_cfg, best_metrics, idCuenta=idCuenta, fallback_capital=capital)
    return {
        "status": "success", "strategy": "FIBONACCI", "symbol": symbol,
        "bestParams": best_cfg, "metrics": best_metrics,
        "testedCount": tested, "elapsedSec": round(time.time() - t0, 2),
    }


def _recompute_realistic_metrics_for_winner(
    strategy_tag: str,
    symbol: str,
    best_cfg: Dict[str, Any],
    best_metrics: Dict[str, Any],
    idCuenta: Optional[int] = None,
    fallback_capital: float = 1000.0,
) -> Dict[str, Any]:
    """
    Recalcula las métricas finales del ganador de calibración (VWAP, PATRON4H, SPEEDBOT)
    usando exactamente el mismo `_enrich_backtest_metrics` + capital asignado a la estrategia
    que muestra Sección 2, eliminando cualquier brecha entre calibrador y pantalla.
    """
    try:
        from backend.database.models import SessionLocal
        from backend.api.routes import _enrich_backtest_metrics, _get_strategy_allocated_capital
        from backend.services.microVwap import fetchVwapCandlesHistory, calculateVwapAnalysis
        from backend.services.microPatron4h import calculatePatron4hAnalysis
        from backend.services.microSpeedBot import calculateSpeedBotAnalysis
        from backend.services.microSwing4h import calculateSwing4hAnalysis
        from backend.services.microPendulum import calculatePendulumAnalysis
        from backend.services.microSweep import calculateSweepAnalysis
        from backend.services.microFibonacci import calculateFibonacciAnalysis

        tf = str(best_cfg.get("temporalidad") or ("4h" if strategy_tag == "SWING4H" else ("1h" if strategy_tag == "FIBONACCI" else "15min"))).strip().lower()
        days = max(120 if strategy_tag in ("SWING4H", "FIBONACCI") else 15, int(best_cfg.get("periodo") or (180 if strategy_tag in ("SWING4H", "FIBONACCI") else 60)))
        df = fetchVwapCandlesHistory(symbol=symbol, timeframe=tf, days=days, limit=3000 if strategy_tag == "FIBONACCI" else 2500)
        if df is None or df.empty:
            return best_metrics

        db = SessionLocal()
        try:
            cap = _get_strategy_allocated_capital(db, idCuenta, strategy_tag, float(fallback_capital or 1000.0))
            if strategy_tag == "VWAP":
                calc = calculateVwapAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    emaFast=int(best_cfg.get("emaFast") or 9),
                    emaSlow=int(best_cfg.get("emaSlow") or 21),
                    adxPeriod=int(best_cfg.get("adxPeriod") or 14),
                    minAdx=float(best_cfg.get("minAdx") or 20.0),
                    minRr=float(best_cfg.get("minRr") or 2.0),
                    maxCrossAge=int(best_cfg.get("maxCrossAge") or 12),
                    usarBreakEven=bool(best_cfg.get("usarBreakEven", True)),
                    usarTSL=bool(best_cfg.get("usarTSL", False)),
                    initialCapital=cap, riskPct=1.0,
                )
            elif strategy_tag == "PATRON4H":
                calc = calculatePatron4hAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    fvgMinPct=float(best_cfg.get("fvgMinPct") or 0.001),
                    displacementPct=float(best_cfg.get("displacementPct") or 0.003),
                    atrMult=float(best_cfg.get("atrMult") or 1.2),
                    minRr=float(best_cfg.get("minRr") or 2.0),
                    usarBreakEven=bool(best_cfg.get("usarBreakEven", True)),
                    usarTSL=bool(best_cfg.get("usarTSL", False)),
                    initialCapital=cap, riskPct=1.0,
                )
            elif strategy_tag == "SPEEDBOT":
                calc = calculateSpeedBotAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    atrMult=float(best_cfg.get("atrMult") or 1.2),
                    bodyRatio=float(best_cfg.get("bodyRatio") or 0.65),
                    confirmRatio=float(best_cfg.get("confirmRatio") or 0.30),
                    minRr=float(best_cfg.get("minRr") or 2.0),
                    usarBreakEven=bool(best_cfg.get("usarBreakEven", True)),
                    usarTSL=bool(best_cfg.get("usarTSL", False)),
                    initialCapital=cap, riskPct=1.0,
                )
            elif strategy_tag == "SWING4H":
                calc = calculateSwing4hAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    donchianPeriod=int(best_cfg.get("donchianPeriod") or 15),
                    emaPeriod=int(best_cfg.get("emaPeriod") or 50),
                    minAdx=float(best_cfg.get("minAdx") or 18.0),
                    slAtrMult=float(best_cfg.get("slAtrMult") or 1.8),
                    trailAtrMult=float(best_cfg.get("trailAtrMult") or 1.5),
                    minRr=float(best_cfg.get("minRr") or 3.0),
                    usarBreakEven=bool(best_cfg.get("usarBreakEven", True)),
                    usarTSL=bool(best_cfg.get("usarTSL", True)),
                    initialCapital=cap, riskPct=1.0,
                )
            elif strategy_tag == "PENDULUM":
                calc = calculatePendulumAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    maxAdx=float(best_cfg.get("maxAdx") or 22.0),
                    bbStd=float(best_cfg.get("bbStd") or 2.0),
                    rsiLow=float(best_cfg.get("rsiLow") or 34.0),
                    slAtrMult=float(best_cfg.get("slAtrMult") or 1.5),
                    minRr=float(best_cfg.get("minRr") or 1.5),
                    usarBreakEven=bool(best_cfg.get("usarBreakEven", True)),
                    usarTSL=bool(best_cfg.get("usarTSL", False)),
                    initialCapital=cap, riskPct=1.0,
                )
            elif strategy_tag == "SWEEP":
                calc = calculateSweepAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    lookback=int(best_cfg.get("lookback") or 20),
                    minWickRatio=float(best_cfg.get("minWickRatio") or 0.35),
                    slAtrBuffer=float(best_cfg.get("slAtrBuffer") or 0.30),
                    minRr=float(best_cfg.get("minRr") or 2.0),
                    usarBreakEven=bool(best_cfg.get("usarBreakEven", True)),
                    usarTSL=bool(best_cfg.get("usarTSL", False)),
                    initialCapital=cap, riskPct=1.0,
                )
            elif strategy_tag == "FIBONACCI":
                calc = calculateFibonacciAnalysis(
                    df=df, symbol=symbol, timeframe=tf,
                    pivotLen=int(best_cfg.get("pivotLen") or 5),
                    minImpAtr=float(best_cfg.get("minImpAtr") or 2.5),
                    minAdx=float(best_cfg.get("minAdx") or 18.0),
                    tpMode=str(best_cfg.get("tpMode") or "swing0"),
                    minRr=float(best_cfg.get("minRr") or 1.3),
                    usarBreakEven=bool(best_cfg.get("usarBreakEven", True)),
                    usarTSL=bool(best_cfg.get("usarTSL", False)),
                    initialCapital=cap, riskPct=1.0,
                )
            else:
                return best_metrics

            enr = _enrich_backtest_metrics(
                calc.get("backtestMetrics", {}),
                calc.get("backtestTrades", []),
                cap,
                db=db,
                idCuenta=idCuenta,
                symbol=symbol,
            )
            pf_e = float(enr.get("profitFactor") or 0.0)
            wr_usd_e = round((pf_e / (pf_e + 1.0)) * 100.0, 1) if pf_e > 0 else 0.0
            merged = dict(best_metrics or {})
            merged.update({
                "netProfit": round(float(enr.get("netProfit") or 0.0), 2),
                "totalReturnPct": round(float(enr.get("totalReturnPct") or 0.0), 2),
                "winRate": round(float(enr.get("winRate") or 0.0), 2),
                "wrUsd": wr_usd_e,
                "profitFactor": round(pf_e, 2),
                "totalTrades": int(enr.get("totalTrades") or 0),
                "maxDrawdownPct": round(float(enr.get("maxDrawdownPct") or 0.0), 2),
            })
            return merged
        finally:
            db.close()
    except Exception as exc:
        logger.debug(f"_recompute_realistic_metrics_for_winner omitido para {strategy_tag} {symbol}: {exc}")
        return best_metrics


def has_missing_wr_or_rend(calib_res: Optional[Dict[str, Any]]) -> Tuple[bool, str]:
    """
    Regla 6 de desactivación automática:
    Detecta cuando una calibración produce guion (—) en WR y/o Rendimiento
    (status != 'success', totalTrades <= 0, winRate is None o totalReturnPct/netProfit is None).
    """
    if not calib_res or calib_res.get("status") != "success":
        return True, "Calibración sin señal/datos (WR/Rend = —)"
    m = calib_res.get("metrics") or {}
    tr = m.get("totalTrades")
    wr = m.get("winRate")
    ret = m.get("totalReturnPct")
    pnl = m.get("netProfit")
    if tr is None or int(tr) <= 0:
        return True, "0 operaciones en calibración (WR/Rend = —)"
    if wr is None or (ret is None and pnl is None):
        return True, "WR o Rendimiento sin dato tras calibración (—)"
    if float(wr) <= 0.0:
        return True, f"WR <= 0% ({float(wr):.1f}%)"
    if ret is not None and float(ret) < 1.0:
        return True, f"Rendimiento < 1% ({float(ret):.2f}%)"
    return False, ""


def run_saturday_calibration_for_strategy(strategy_key: str, account_ids: Optional[List[int]] = None) -> Dict[str, Any]:
    """
    Proceso sabatino unificado: recorre todas las emisoras/pares de una estrategia
    (o solo las de `account_ids` si se especifica) y las calibra con exactamente
    la misma función paralela `calibrate_strategy(...)` que usa el botón independiente de Sección 2.
    """
    s_raw = (strategy_key or "").strip().upper().replace("MICRO", "").replace(" ", "").replace("_", "")
    alias_map = {
        "RATIO": "RATIO", "RATIOS": "RATIO",
        "CART": "RIDER", "RIDER": "RIDER",
        "SNIPER": "SNIPER",
        "BREAKOUT": "BREAKOUT",
        "SILVERBULLET": "SILVERBULLET", "SB": "SILVERBULLET",
        "QTREND": "QTREND", "QT": "QTREND",
        "ICHIMOKU": "ICHIMOKU", "ICHI": "ICHIMOKU",
        "VWAP": "VWAP", "VWAPPULSE": "VWAP",
        "PATRON4H": "PATRON4H", "PATRON": "PATRON4H",
        "SPEEDBOT": "SPEEDBOT", "SPEED": "SPEEDBOT",
        "SWING4H": "SWING4H", "SWING": "SWING4H",
        "PENDULUM": "PENDULUM", "RANGO": "PENDULUM", "REVERSION": "PENDULUM",
        "SWEEP": "SWEEP", "TURTLESOUP": "SWEEP",
        "FIBONACCI": "FIBONACCI", "FIBO": "FIBONACCI", "GOLDEN": "FIBONACCI",
    }
    strat = alias_map.get(s_raw, s_raw)
    t0 = time.time()
    calibrated_count = 0
    updated_rows = 0
    skipped_open = 0

    acc_filter_sql = ""
    acc_params: Dict[str, Any] = {}
    if account_ids:
        clean_ids = [int(x) for x in account_ids]
        acc_filter_sql = f" AND idCuenta IN ({','.join(str(x) for x in clean_ids)})"

    with SessionLocal() as db:
        if strat == "RATIO":
            rows = db.execute(text(f"""
                SELECT id, idCuenta, numerador, denominador, periodo, EMARapida, EMALenta
                FROM user_ratios
                WHERE (borrado = 0 OR borrado IS NULL){acc_filter_sql}
            """)).mappings().all()
            unique_pairs: Dict[Tuple[str, str, int], List[Any]] = {}
            for r in rows:
                per = int(r["periodo"] or 180)
                if per <= 0:
                    per = 180
                key = (r["numerador"], r["denominador"], per)
                unique_pairs.setdefault(key, []).append(r)

            for (pA, pB, per), recs in unique_pairs.items():
                # Omitir si TODOS los registros de este par ya tienen posición abierta
                eligible_recs = []
                for r in recs:
                    open_cnt = db.execute(text("""
                        SELECT COUNT(*) FROM trades
                        WHERE idCuenta = :idc AND status = 'OPEN'
                          AND TRIM(REPLACE(COALESCE(setup, ''), ' Cobertura', '')) IN (:ab, :ba)
                    """), {"idc": r["idCuenta"], "ab": f"{pA} - {pB}", "ba": f"{pB} - {pA}"}).scalar() or 0
                    if int(open_cnt) > 0:
                        skipped_open += 1
                    else:
                        eligible_recs.append(r)
                if not eligible_recs:
                    continue
                res = calibrate_ratio(pairA=pA, pairB=pB, days=per)
                if res.get("status") != "success":
                    continue
                calibrated_count += 1
                best = res["bestParams"]
                for r in eligible_recs:
                    db.execute(text("""
                        UPDATE user_ratios
                        SET Temporalidad = :tf, tipoEntrada = :te, tipoCierre = :tc,
                            cierreDivergencia = :cd, umbralDiferencia = :ud, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "te": best["tipoEntrada"], "tc": best["tipoCierre"],
                        "cd": 1 if best["tipoCierre"] == "Reactivo" else 0,
                        "ud": float(best.get("umbralDiferencia", 0.20)),
                        "rid": r["id"],
                    })
                    updated_rows += 1
            db.commit()
            return {"strategy": strat, "calibrated": calibrated_count, "updated": updated_rows, "skippedOpen": skipped_open, "elapsedSec": round(time.time() - t0, 2)}

        tbl_info = {
            "RIDER": ("userCART", "RIDER", "%CART%"),
            "SNIPER": ("userSNIPER", "SNIPER", "%SNIPER%"),
            "BREAKOUT": ("userBREAKOUT", "Breakout", "%BREAKOUT%"),
            "SILVERBULLET": ("userSILVERBULLET", "SilverBullet", "%SILVER%"),
            "QTREND": ("userQTREND", "QTrend", "%QTREND%"),
            "ICHIMOKU": ("userICHIMOKU", "Ichimoku", "%ICHIMOKU%"),
            "VWAP": ("userVWAP", "VWAP", "%VWAP%"),
            "PATRON4H": ("userPATRON4H", "PATRON4H", "%PATRON4H%"),
            "SPEEDBOT": ("userSPEEDBOT", "SPEEDBOT", "%SPEEDBOT%"),
            "SWING4H": ("userSWING4H", "SWING4H", "%SWING4H%"),
            "PENDULUM": ("userPENDULUM", "PENDULUM", "%PENDULUM%"),
            "SWEEP": ("userSWEEP", "SWEEP", "%SWEEP%"),
            "FIBONACCI": ("userFIBONACCI", "FIBONACCI", "%FIBONACCI%"),
        }.get(strat)
        if not tbl_info:
            return {"strategy": strat, "calibrated": 0, "updated": 0, "skippedOpen": 0}

        tbl, ssc_strat, trade_like = tbl_info
        rows = db.execute(text(f"SELECT * FROM {tbl} WHERE (borrado = 0 OR borrado IS NULL){acc_filter_sql}")).mappings().all()
        by_sym: Dict[str, List[Dict[str, Any]]] = {}
        for r in rows:
            by_sym.setdefault(r["symbol"], []).append(dict(r))

        for sym, recs in by_sym.items():
            clean = sym.replace("/", "").replace("_", "").upper()
            eligible_recs = []
            for r in recs:
                open_cnt = db.execute(text("""
                    SELECT COUNT(*) FROM trades
                    WHERE idCuenta = :idc AND status = 'OPEN'
                      AND (UPPER(strategy) LIKE :tl OR UPPER(strategy) LIKE :st_like)
                      AND (symbol = :sym OR setup = :sym OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :cs)
                """), {"idc": r["idCuenta"], "tl": trade_like, "st_like": f"%{strat}%", "sym": sym, "cs": clean}).scalar() or 0
                if int(open_cnt) > 0:
                    skipped_open += 1
                else:
                    eligible_recs.append(r)
            if not eligible_recs:
                continue

            res = calibrate_strategy(strat, symbol=sym)
            missing_wr_rend, missing_rsn = has_missing_wr_or_rend(res)
            if missing_wr_rend:
                try:
                    pj_empty = json.dumps({"totalTrades": 0, "winRate": None, "totalReturnPct": None, "netProfit": None, "recommendation": "SIN_WR_REND"})
                    ex = db.execute(text("SELECT COUNT(*) FROM symbolstrategyconfig WHERE strategy = :st AND symbol = :sym"), {"st": ssc_strat, "sym": sym}).scalar()
                    if ex:
                        db.execute(text("UPDATE symbolstrategyconfig SET enabled = 0, parametersJson = :pj, updatedAt = NOW() WHERE strategy = :st AND symbol = :sym"),
                                   {"pj": pj_empty, "st": ssc_strat, "sym": sym})
                    else:
                        db.execute(text("INSERT INTO symbolstrategyconfig (strategy, symbol, enabled, parametersJson, updatedAt) VALUES (:st, :sym, 0, :pj, NOW())"),
                                   {"st": ssc_strat, "sym": sym, "pj": pj_empty})
                except Exception as eSsc0:
                    logger.warning(f"[SaturdayCalib] Error guardando SIN_WR_REND {strat}/{sym}: {eSsc0}")
                for r in eligible_recs:
                    db.execute(
                        text(f"UPDATE `{tbl}` SET operar = 0, fechaRecomendacion = NOW() WHERE id = :rid AND operar = 1"),
                        {"rid": r["id"]},
                    )
                logger.info(f"🔴 [NoWrRendGuard] {strat} {sym}: {len(eligible_recs)} fila(s) desactivadas automáticamente ({missing_rsn})")
                continue
            calibrated_count += 1
            best = res["bestParams"]
            m = res.get("metrics") or {}

            try:
                rec_lbl = "RECOMENDADA" if (m.get("totalTrades", 0) >= MIN_TRADES_QUALITY and m.get("netProfit", 0) > 0) else "NEUTRAL"
                pj = json.dumps({**best, **m, "recommendation": rec_lbl})
                ex = db.execute(text("SELECT COUNT(*) FROM symbolstrategyconfig WHERE strategy = :st AND symbol = :sym"), {"st": ssc_strat, "sym": sym}).scalar()
                if ex:
                    db.execute(text("UPDATE symbolstrategyconfig SET enabled = :en, parametersJson = :pj, updatedAt = NOW() WHERE strategy = :st AND symbol = :sym"),
                               {"en": 1 if rec_lbl == "RECOMENDADA" else 0, "pj": pj, "st": ssc_strat, "sym": sym})
                else:
                    db.execute(text("INSERT INTO symbolstrategyconfig (strategy, symbol, enabled, parametersJson, updatedAt) VALUES (:st, :sym, :en, :pj, NOW())"),
                               {"st": ssc_strat, "sym": sym, "en": 1 if rec_lbl == "RECOMENDADA" else 0, "pj": pj})
            except Exception as eSsc:
                logger.warning(f"[SaturdayCalib] Error guardando symbolstrategyconfig {strat}/{sym}: {eSsc}")

            for r in eligible_recs:

                if strat == "RIDER":
                    db.execute(text("""
                        UPDATE userCART SET Temporalidad = :tf, periodo = :per, EMALenta = :cw, carWindow = :cw,
                            emaSugerida = :cw, carMultiplier = :cm, salirBreakeven = :be, usarTSL = :tsl,
                            filtroHorario = :fh, esperarCierreVela = :ecv, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "cw": int(best["carWindow"]), "cm": float(best["carMultiplier"]),
                        "be": 1 if best.get("salirBreakeven") else 0, "tsl": 1 if best.get("usarTSL") else 0,
                        "fh": 1 if best.get("filtroHorario") else 0, "ecv": 1 if best.get("esperarCierreVela") else 0,
                        "rid": r["id"],
                    })
                elif strat == "SNIPER":
                    db.execute(text("""
                        UPDATE userSNIPER SET Temporalidad = :tf, periodo = :per, minConfidence = :mc, minRr = :rr,
                            maxRr = :mrr, usarBreakEven = :be, usarTSL = :tsl, filtroHorario = :fh, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "mc": float(best["minConfidence"]), "rr": float(best["minRr"]), "mrr": float(best["maxRr"]),
                        "be": 1 if best.get("usarBreakEven") else 0, "tsl": 1 if best.get("usarTSL") else 0,
                        "fh": 1 if best.get("filtroHorario") else 0, "rid": r["id"],
                    })
                elif strat == "BREAKOUT":
                    db.execute(text("""
                        UPDATE userBREAKOUT SET Temporalidad = :tf, periodo = :per, sesion = :ses, horaInicio = :hi,
                            duracionRangoMin = :dur, horaFin = :hf, minRr = :rr, usarEma200 = :ema,
                            usarImpulseMacd = :imp, modoEntrada = :me, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "ses": best["sesion"], "hi": best["horaInicio"], "dur": int(best["duracionRangoMin"]),
                        "hf": best["horaFin"], "rr": float(best["minRr"]),
                        "ema": 1 if best.get("usarEma200") else 0, "imp": 1 if best.get("usarImpulseMacd") else 0,
                        "me": str(best.get("modoEntrada") or "OB_RETEST").upper(),
                        "tsl": 1 if best.get("usarTSL") else 0,
                        "rid": r["id"],
                    })
                elif strat == "SILVERBULLET":
                    db.execute(text("""
                        UPDATE userSILVERBULLET SET Temporalidad = :tf, periodo = :per, ventana = :vent,
                            fvgMinPct = :fvg, minAdx = :adx, minRr = :rr, maxRr = :mrr,
                            usarFiltroHtf = :htf, usarBreakEven = :be, modoEntrada = :me, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "vent": best["ventana"], "fvg": float(best["fvgMinPct"]), "adx": float(best["minAdx"]),
                        "rr": float(best["minRr"]), "mrr": float(best["maxRr"]),
                        "htf": 1 if best.get("usarFiltroHtf") else 0, "be": 1 if best.get("usarBreakEven") else 0,
                        "me": str(best.get("modoEntrada") or "SILVER_BULLET").upper(),
                        "rid": r["id"],
                    })
                elif strat == "QTREND":
                    db.execute(text("""
                        UPDATE userQTREND SET Temporalidad = :tf, periodo = :per, supertrendPeriod = :stp,
                            supertrendMultiplier = :stm, qtrendFast = :qf, qtrendSlow = :qs, minRr = :rr,
                            usarFiltroAtr = :fatr, usarBreakEven = :be, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "stp": int(best["supertrendPeriod"]), "stm": float(best["supertrendMultiplier"]),
                        "qf": int(best["qtrendFast"]), "qs": int(best["qtrendSlow"]), "rr": float(best["minRr"]),
                        "fatr": 1 if best.get("usarFiltroAtr") else 0, "be": 1 if best.get("usarBreakEven") else 0,
                        "rid": r["id"],
                    })
                elif strat == "ICHIMOKU":
                    db.execute(text("""
                        UPDATE userICHIMOKU SET Temporalidad = :tf, periodo = :per, tenkanPeriod = :tp,
                            kijunPeriod = :kp, senkouPeriod = :sp, minRr = :rr, usarFiltroHtf = :htf,
                            usarFiltroBb = :bb, usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "tp": int(best["tenkanPeriod"]), "kp": int(best["kijunPeriod"]), "sp": int(best["senkouPeriod"]),
                        "rr": float(best["minRr"]), "htf": 1 if best.get("usarFiltroHtf") else 0,
                        "bb": 1 if best.get("usarFiltroBb") else 0, "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "rid": r["id"],
                    })
                elif strat == "VWAP":
                    db.execute(text("""
                        UPDATE userVWAP SET Temporalidad = :tf, periodo = :per, emaFast = :ef,
                            emaSlow = :es, adxPeriod = :ap, minAdx = :ma, minRr = :rr,
                            maxCrossAge = :mca, usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "ef": int(best["emaFast"]), "es": int(best["emaSlow"]),
                        "ap": int(best.get("adxPeriod", 14)), "ma": float(best["minAdx"]),
                        "rr": float(best["minRr"]), "mca": int(best.get("maxCrossAge", 12)),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "rid": r["id"],
                    })
                elif strat == "PATRON4H":
                    db.execute(text("""
                        UPDATE userPATRON4H SET Temporalidad = :tf, periodo = :per, fvgMinPct = :fvg,
                            displacementPct = :disp, atrMult = :am, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "fvg": float(best["fvgMinPct"]), "disp": float(best["displacementPct"]),
                        "am": float(best["atrMult"]), "rr": float(best["minRr"]),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "rid": r["id"],
                    })
                elif strat == "SPEEDBOT":
                    db.execute(text("""
                        UPDATE userSPEEDBOT SET Temporalidad = :tf, periodo = :per, atrMult = :am,
                            bodyRatio = :br, confirmRatio = :cr, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "am": float(best["atrMult"]), "br": float(best["bodyRatio"]),
                        "cr": float(best["confirmRatio"]), "rr": float(best["minRr"]),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "rid": r["id"],
                    })
                elif strat == "SWING4H":
                    db.execute(text("""
                        UPDATE userSWING4H SET Temporalidad = :tf, periodo = :per,
                            donchianPeriod = :dp, emaPeriod = :ep, minAdx = :adx,
                            slAtrMult = :slm, trailAtrMult = :trm, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "dp": int(best.get("donchianPeriod", 15)), "ep": int(best.get("emaPeriod", 50)),
                        "adx": float(best.get("minAdx", 18.0)), "slm": float(best.get("slAtrMult", 1.8)),
                        "trm": float(best.get("trailAtrMult", 1.5)), "rr": float(best.get("minRr", 3.0)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", True) else 0, "rid": r["id"],
                    })
                elif strat == "PENDULUM":
                    db.execute(text("""
                        UPDATE userPENDULUM SET Temporalidad = :tf, periodo = :per,
                            maxAdx = :adx, bbStd = :bbs, rsiLow = :rsil, slAtrMult = :slm, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "adx": float(best.get("maxAdx", 22.0)), "bbs": float(best.get("bbStd", 2.0)),
                        "rsil": float(best.get("rsiLow", 34.0)), "slm": float(best.get("slAtrMult", 1.5)),
                        "rr": float(best.get("minRr", 1.5)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "rid": r["id"],
                    })
                elif strat == "SWEEP":
                    db.execute(text("""
                        UPDATE userSWEEP SET Temporalidad = :tf, periodo = :per,
                            lookback = :lb, minWickRatio = :mwr, slAtrBuffer = :slb, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 90)),
                        "lb": int(best.get("lookback", 20)), "mwr": float(best.get("minWickRatio", 0.35)),
                        "slb": float(best.get("slAtrBuffer", 0.30)), "rr": float(best.get("minRr", 2.0)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "rid": r["id"],
                    })
                elif strat == "FIBONACCI":
                    db.execute(text("""
                        UPDATE userFIBONACCI SET Temporalidad = :tf, periodo = :per,
                            pivotLen = :pl, minImpAtr = :mia, minAdx = :ma, tpMode = :tpm, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "pl": int(best.get("pivotLen", 5)), "mia": float(best.get("minImpAtr", 2.5)),
                        "ma": float(best.get("minAdx", 18.0)), "tpm": str(best.get("tpMode", "swing0")),
                        "rr": float(best.get("minRr", 1.3)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "rid": r["id"],
                    })
                q_ok_row, q_rsn_row = meets_quality_activation_gate(res.get("metrics") or {}, best, strat)
                if not q_ok_row:
                    db.execute(
                        text(f"UPDATE `{tbl}` SET operar = 0 WHERE id = :rid AND operar = 1"),
                        {"rid": r["id"]},
                    )
                    logger.info(f"🔴 [QualityGate] {strat} {sym} (id={r['id']}) desactivado tras calibrar: {q_rsn_row}")
                updated_rows += 1
        db.commit()

    logger.info(f"🏆 [SaturdayCalib] {strat}: {calibrated_count} emisoras calibradas | {updated_rows} registros actualizados | {skipped_open} omitidos por trade abierto ({time.time()-t0:.1f}s)")

    # Fase de descubrimiento sabatino: evaluar emisoras faltantes del universo FOREX.com
    # y agregar automáticamente las ganadoras en TODAS las cuentas activas no concentradoras
    # (con operar=0 en cuentas de Raúl idUsuario=3 y operar=1 en el resto).
    discovered_added = 0
    if account_ids is None and strat in ("RIDER", "SNIPER", "BREAKOUT", "SILVERBULLET", "QTREND", "ICHIMOKU", "VWAP", "PATRON4H", "SPEEDBOT", "SWING4H", "PENDULUM", "SWEEP", "FIBONACCI"):
        try:
            disc_res = discover_and_add_winning_symbols_for_accounts(
                strategy_key=strat,
                target_account_ids=None,
                activate=True,
            )
            discovered_added = int(disc_res.get("added", 0))
        except Exception as exDisc:
            logger.warning(f"⚠️ [SaturdayDiscover] Error en descubrimiento {strat}: {exDisc}")

    return {
        "strategy": strat,
        "calibrated": calibrated_count,
        "updated": updated_rows,
        "skippedOpen": skipped_open,
        "discoveredAdded": discovered_added,
        "elapsedSec": round(time.time() - t0, 2),
    }


AUTO_DISCOVER_ACCOUNT_IDS: Optional[List[int]] = None  # None => todas las cuentas activas no concentradoras
DISCOVER_MIN_TRADES: int = 6
DISCOVER_MIN_WINRATE: float = 50.0
DISCOVER_MIN_PF: float = 1.30
DISCOVER_MIN_PNL: float = 50.0


def meets_quality_activation_gate(
    metrics: Dict[str, Any],
    best_params: Optional[Dict[str, Any]] = None,
    strategy: str = "",
) -> Tuple[bool, str]:
    """
    Puerta de calidad para activar (operar=1) una emisora calibrada:
      - Profit Factor >= 1.30
      - Win Rate >= WR_equilibrio + 5% (donde WR_eq = 100 / (1 + minRr), o 45% en RIDER sin R:R fijo)
      - Net Profit > 0
    """
    m = metrics or {}
    bp = best_params or {}
    pf = float(m.get("profitFactor") or 0.0)
    wr = float(m.get("winRate") or 0.0)
    pnl = float(m.get("netProfit") or 0.0)
    strat_u = str(strategy or "").strip().upper()
    is_trend_no_rr = strat_u in ("RIDER", "CART")
    if is_trend_no_rr:
        wr_req = 45.0
    else:
        rr = float(bp.get("minRr") or m.get("minRr") or 1.5)
        if rr <= 0.2:
            rr = 1.5
        wr_req = round((100.0 / (1.0 + rr)) + 5.0, 1)
    wr_usd = float(m.get("wrUsd") or (round((pf / (pf + 1.0)) * 100.0, 1) if pf > 0 else 0.0))
    wr_usd_min = 55.0
    try:
        from backend.services.riskGuardService import getSeasonalRegimeMode
        if getSeasonalRegimeMode().get("mode") in ("LOW_LIQ", "TRANSITION"):
            wr_usd_min = 58.0
    except Exception:
        pass
    ret_pct = m.get("totalReturnPct")
    if ret_pct is None:
        init_cap = float(m.get("initialCapital") or 1000.0)
        if init_cap > 0 and pnl != 0.0:
            ret_pct = round((pnl / init_cap) * 100.0, 2)
    tr_cnt = m.get("totalTrades")
    rend_min = 3.0 if wr_usd_min >= 58.0 else 2.0
    if wr <= 0.0:
        return False, f"WR <= 0% ({wr:.1f}%)"
    if tr_cnt is not None and int(tr_cnt) < 4:
        return False, f"Muestra baja ({int(tr_cnt)} ops < 4)"
    if ret_pct is None or float(ret_pct) < rend_min:
        return False, f"Rendimiento {float(ret_pct or 0.0):.2f}% < {rend_min:.1f}%"
    if pnl <= 0.0:
        return False, f"PnL <= 0 (${pnl:,.2f})"
    if wr_usd < wr_usd_min:
        return False, f"WR$ {wr_usd:.1f}% < {wr_usd_min:.1f}% (objetivo por dinero)"
    if pf < DISCOVER_MIN_PF:
        return False, f"PF {pf:.2f} < {DISCOVER_MIN_PF:.2f}"
    return True, f"OK (Rend>={rend_min:.0f}%, WR$={wr_usd:.1f}% >= {wr_usd_min:.1f}%, PF={pf:.2f}, WR={wr:.1f}%)"


def discover_and_add_winning_symbols_for_accounts(
    strategy_key: str,
    target_account_ids: Optional[List[int]] = None,
    activate: bool = True,
) -> Dict[str, Any]:
    """
    Evalúa todas las emisoras operables del catálogo (FOREX.com internacional) que aún no estén
    activas en `target_account_ids` para la estrategia dada. Si una emisora cumple los criterios
    de calidad (totalTrades >= 10, winRate >= 50%, netProfit >= $500), la agrega (o reactiva si
    estaba borrada) con sus parámetros óptimos, `operar = 1` (si activate=True),
    `origen = 'OPTIMIZADOR'` y `estadoRecomendacion = 'NUEVA'`.
    """
    t0 = time.time()
    strat = (strategy_key or "").strip().upper().replace("MICRO", "").replace(" ", "").replace("_", "")
    alias_map = {
        "RIDER": "RIDER", "CART": "RIDER",
        "SNIPER": "SNIPER",
        "BREAKOUT": "BREAKOUT", "BREAKOUTNY": "BREAKOUT",
        "SILVERBULLET": "SILVERBULLET", "SB": "SILVERBULLET",
        "QTREND": "QTREND", "QT": "QTREND",
        "ICHIMOKU": "ICHIMOKU", "ICHI": "ICHIMOKU",
        "VWAP": "VWAP", "VWAPPULSE": "VWAP",
        "PATRON4H": "PATRON4H", "PATRON": "PATRON4H",
        "SPEEDBOT": "SPEEDBOT", "SPEED": "SPEEDBOT",
        "SWING4H": "SWING4H", "SWING": "SWING4H",
        "PENDULUM": "PENDULUM", "RANGO": "PENDULUM", "REVERSION": "PENDULUM",
        "SWEEP": "SWEEP", "TURTLESOUP": "SWEEP",
        "FIBONACCI": "FIBONACCI", "FIBO": "FIBONACCI", "GOLDEN": "FIBONACCI",
    }
    strat = alias_map.get(strat, strat)
    tbl_map = {
        "RIDER": "userCART",
        "SNIPER": "userSNIPER",
        "BREAKOUT": "userBREAKOUT",
        "SILVERBULLET": "userSILVERBULLET",
        "QTREND": "userQTREND",
        "ICHIMOKU": "userICHIMOKU",
        "VWAP": "userVWAP",
        "PATRON4H": "userPATRON4H",
        "SPEEDBOT": "userSPEEDBOT",
        "SWING4H": "userSWING4H",
        "PENDULUM": "userPENDULUM",
        "SWEEP": "userSWEEP",
        "FIBONACCI": "userFIBONACCI",
    }
    tbl = tbl_map.get(strat)
    if not tbl:
        return {"strategy": strat, "evaluated": 0, "added": 0, "symbols": []}

    db = SessionLocal()
    evaluated = 0
    added_rows = 0
    added_syms: List[str] = []
    try:
        if target_account_ids is not None:
            acc_ids = [int(a) for a in target_account_ids]
        elif AUTO_DISCOVER_ACCOUNT_IDS:
            acc_ids = [int(a) for a in AUTO_DISCOVER_ACCOUNT_IDS]
        else:
            acc_ids = [
                int(r[0])
                for r in db.execute(text("""
                    SELECT idCuenta FROM cuenta
                    WHERE Activo = 1 AND COALESCE(Concentradora, 0) = 0 AND idCuenta > 1
                    ORDER BY idCuenta ASC
                """)).fetchall()
            ]
        if not acc_ids:
            return {"strategy": strat, "evaluated": 0, "added": 0, "symbols": []}

        # Propietario (idUsuario) de cada cuenta objetivo
        acc_list_str = ",".join(str(a) for a in acc_ids)
        owner_rows = db.execute(text(
            f"SELECT idCuenta, idUsuario FROM usuarioCuenta WHERE idCuenta IN ({acc_list_str})"
        )).fetchall()
        owner_map = {int(r[0]): int(r[1]) for r in owner_rows}

        # Universo operable en FOREX.com (excluye acciones BMV MXN y alias XAGUSD01)
        univ_syms = [
            str(r[0]).strip()
            for r in db.execute(text("""
                SELECT symbol FROM symbols
                WHERE idForex IS NOT NULL AND idForex > 0
                  AND (activoSentinel = 1 OR activoRatio = 1)
                  AND COALESCE(quote_currency, '') != 'MXN'
                  AND symbol != 'XAGUSD01'
                ORDER BY symbol ASC
            """)).fetchall()
        ]

        # Mapa de símbolos ya presentes (activos vs borrados) por cuenta
        existing_rows = db.execute(text(
            f"SELECT id, idCuenta, symbol, borrado FROM `{tbl}` WHERE idCuenta IN ({acc_list_str})"
        )).mappings().all()

        active_by_acc: Dict[int, set] = {a: set() for a in acc_ids}
        deleted_by_acc: Dict[int, Dict[str, int]] = {a: {} for a in acc_ids}
        for er in existing_rows:
            cid = int(er["idCuenta"])
            sk = str(er["symbol"] or "").strip().upper()
            if not er["borrado"]:
                active_by_acc.setdefault(cid, set()).add(sk)
            elif sk not in active_by_acc.get(cid, set()):
                deleted_by_acc.setdefault(cid, {})[sk] = int(er["id"])

        # Solo evaluar símbolos que falten en al menos una cuenta objetivo
        candidates = [
            sym for sym in univ_syms
            if any(sym.upper() not in active_by_acc[a] for a in acc_ids)
        ]
    finally:
        try:
            db.close()
        except Exception:
            pass

    if not candidates:
        return {"strategy": strat, "evaluated": 0, "added": 0, "symbols": []}

    op_val = 1 if activate else 0
    for sym in candidates:
        evaluated += 1
        res = calibrate_strategy(strat, symbol=sym)
        if res.get("status") != "success":
            continue
        m = res.get("metrics") or {}
        best = res.get("bestParams") or {}
        trades_cnt = int(m.get("totalTrades") or 0)
        wr_val = float(m.get("winRate") or 0.0)
        pnl_val = float(m.get("netProfit") or 0.0)
        q_ok, q_reason = meets_quality_activation_gate(m, best, strat)
        if not q_ok:
            continue
        sym_added_any = False
        db_w = SessionLocal()
        try:
            from backend.api.routes import check_account_capital_for_symbol, annotate_strategy_list_compatibility
            _compat_chk = [{"symbol": sym}]
            annotate_strategy_list_compatibility(db_w, strat, _compat_chk)
            if _compat_chk[0].get("incompatibleStrategy"):
                continue
            for cid in acc_ids:
                if sym.upper() in active_by_acc[cid]:
                    continue
                can_aff, cap_rsn, _ = check_account_capital_for_symbol(db_w, cid, sym, strategy=strat)
                if not can_aff:
                    logger.info(f"⛔ [SaturdayDiscover] {strat} omitió {sym} en Cuenta #{cid}: {cap_rsn}")
                    continue
                # Validar la puerta estricta con el capital real asignado a ESTA cuenta (evita falsos positivos por lotaje/capital)
                if strat in ("VWAP", "PATRON4H", "SPEEDBOT", "SWING4H", "PENDULUM", "SWEEP", "FIBONACCI"):
                    m_acc = _recompute_realistic_metrics_for_winner(strat, sym, best, m, idCuenta=cid)
                    q_ok_acc, q_rsn_acc = meets_quality_activation_gate(m_acc, best, strat)
                    if not q_ok_acc:
                        logger.info(f"🔴 [SaturdayDiscover] {strat} omitió {sym} en Cuenta #{cid} (capital real): {q_rsn_acc}")
                        continue
                uid = owner_map.get(cid, 1)
                acc_op_val = op_val  # Todas las cuentas activas se gestionan de forma homogénea bajo reglas estrictas
                del_id = deleted_by_acc.get(cid, {}).get(sym.upper())
                db = db_w

                if strat == "RIDER":
                    cw = int(best["carWindow"])
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "cw": cw, "cm": float(best["carMultiplier"]),
                        "be": 1 if best.get("salirBreakeven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0,
                        "fh": 1 if best.get("filtroHorario") else 0,
                        "ecv": 1 if best.get("esperarCierreVela") else 0,
                        "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db.execute(text("""
                            UPDATE userCART SET Temporalidad=:tf, periodo=:per, EMALenta=:cw, carWindow=:cw,
                                emaSugerida=:cw, carMultiplier=:cm, salirBreakeven=:be, usarTSL=:tsl,
                                filtroHorario=:fh, esperarCierreVela=:ecv, operar=:op, borrado=0,
                                origen='OPTIMIZADOR', estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db.execute(text("""
                            INSERT INTO userCART (idUsuario, idCuenta, symbol, Temporalidad, periodo, EMARapida, EMALenta,
                                carWindow, emaSugerida, carMultiplier, salirBreakeven, usarTSL, filtroHorario,
                                horaInicio, horaFin, esperarCierreVela, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, 2, :cw, :cw, :cw, :cm, :be, :tsl, :fh,
                                '08:00', '16:00', :ecv, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "SNIPER":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "mc": float(best["minConfidence"]), "rr": float(best["minRr"]), "mrr": float(best["maxRr"]),
                        "be": 1 if best.get("usarBreakEven") else 0, "tsl": 1 if best.get("usarTSL") else 0,
                        "fh": 1 if best.get("filtroHorario") else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db.execute(text("""
                            UPDATE userSNIPER SET Temporalidad=:tf, periodo=:per, minConfidence=:mc, minRr=:rr,
                                maxRr=:mrr, usarBreakEven=:be, usarTSL=:tsl, filtroHorario=:fh, operar=:op,
                                borrado=0, origen='OPTIMIZADOR', estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db.execute(text("""
                            INSERT INTO userSNIPER (idUsuario, idCuenta, symbol, Temporalidad, periodo, minConfidence,
                                minRr, maxRr, usarBreakEven, usarTSL, filtroHorario, horaInicio, horaFin,
                                multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :mc, :rr, :mrr, :be, :tsl, :fh, '08:00', '16:00',
                                1.0, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "BREAKOUT":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "ses": best["sesion"], "hi": best["horaInicio"], "dur": int(best["duracionRangoMin"]),
                        "hf": best["horaFin"], "rr": float(best["minRr"]),
                        "ema": 1 if best.get("usarEma200") else 0, "imp": 1 if best.get("usarImpulseMacd") else 0,
                        "me": str(best.get("modoEntrada") or "OB_RETEST").upper(), "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db.execute(text("""
                            UPDATE userBREAKOUT SET Temporalidad=:tf, periodo=:per, sesion=:ses, horaInicio=:hi,
                                duracionRangoMin=:dur, horaFin=:hf, minRr=:rr, usarEma200=:ema, usarImpulseMacd=:imp,
                                modoEntrada=:me, operar=:op, borrado=0, origen='OPTIMIZADOR',
                                estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db.execute(text("""
                            INSERT INTO userBREAKOUT (idUsuario, idCuenta, symbol, Temporalidad, periodo, sesion,
                                horaInicio, duracionRangoMin, horaFin, minRr, maxRr, usarEma200, usarImpulseMacd,
                                modoEntrada, usarBreakEven, usarTSL, cuerpoVelaMin, multiplicadorRiesgo,
                                operar, borrado, accionCierre, tipoCierre, origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :ses, :hi, :dur, :hf, :rr, 3.0, :ema, :imp,
                                :me, 1, 0, 0.4, 1.0, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "SILVERBULLET":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "vent": best["ventana"], "fvg": float(best["fvgMinPct"]), "adx": float(best["minAdx"]),
                        "rr": float(best["minRr"]), "mrr": float(best["maxRr"]),
                        "htf": 1 if best.get("usarFiltroHtf") else 0, "be": 1 if best.get("usarBreakEven") else 0,
                        "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db.execute(text("""
                            UPDATE userSILVERBULLET SET Temporalidad=:tf, periodo=:per, ventana=:vent, fvgMinPct=:fvg,
                                minAdx=:adx, minRr=:rr, maxRr=:mrr, usarFiltroHtf=:htf, usarBreakEven=:be,
                                operar=:op, borrado=0, origen='OPTIMIZADOR', estadoRecomendacion='NUEVA',
                                fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db.execute(text("""
                            INSERT INTO userSILVERBULLET (idUsuario, idCuenta, symbol, Temporalidad, periodo, ventana,
                                fvgMinPct, minAdx, minRr, maxRr, usarFiltroHtf, usarBreakEven, usarTSL,
                                multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :vent, :fvg, :adx, :rr, :mrr, :htf, :be, 0,
                                1.0, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "QTREND":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "stp": int(best["supertrendPeriod"]), "stm": float(best["supertrendMultiplier"]),
                        "qf": int(best["qtrendFast"]), "qs": int(best["qtrendSlow"]), "rr": float(best["minRr"]),
                        "fatr": 1 if best.get("usarFiltroAtr") else 0, "be": 1 if best.get("usarBreakEven") else 0,
                        "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db.execute(text("""
                            UPDATE userQTREND SET Temporalidad=:tf, periodo=:per, supertrendPeriod=:stp,
                                supertrendMultiplier=:stm, qtrendFast=:qf, qtrendSlow=:qs, minRr=:rr,
                                usarFiltroAtr=:fatr, usarBreakEven=:be, operar=:op, borrado=0,
                                origen='OPTIMIZADOR', estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db.execute(text("""
                            INSERT INTO userQTREND (idUsuario, idCuenta, symbol, Temporalidad, periodo, supertrendPeriod,
                                supertrendMultiplier, qtrendFast, qtrendSlow, minRr, maxCrossAge, usarFiltroAtr,
                                usarBreakEven, usarTSL, multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :stp, :stm, :qf, :qs, :rr, 6, :fatr, :be, 0,
                                1.0, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "ICHIMOKU":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "tp": int(best["tenkanPeriod"]), "kp": int(best["kijunPeriod"]), "sp": int(best["senkouPeriod"]),
                        "rr": float(best["minRr"]), "htf": 1 if best.get("usarFiltroHtf") else 0,
                        "bb": 1 if best.get("usarFiltroBb") else 0, "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db.execute(text("""
                            UPDATE userICHIMOKU SET Temporalidad=:tf, periodo=:per, tenkanPeriod=:tp, kijunPeriod=:kp,
                                senkouPeriod=:sp, minRr=:rr, usarFiltroHtf=:htf, usarFiltroBb=:bb, usarBreakEven=:be,
                                usarTSL=:tsl, operar=:op, borrado=0, origen='OPTIMIZADOR', estadoRecomendacion='NUEVA',
                                fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db.execute(text("""
                            INSERT INTO userICHIMOKU (idUsuario, idCuenta, symbol, Temporalidad, periodo, tenkanPeriod,
                                kijunPeriod, senkouPeriod, displacement, minRr, usarFiltroHtf, usarFiltroBb,
                                usarBreakEven, usarTSL, multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :tp, :kp, :sp, 26, :rr, :htf, :bb, :be, :tsl,
                                1.0, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "VWAP":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "ef": int(best["emaFast"]), "es": int(best["emaSlow"]),
                        "ap": int(best.get("adxPeriod", 14)), "ma": float(best["minAdx"]),
                        "rr": float(best["minRr"]), "mca": int(best.get("maxCrossAge", 12)),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db.execute(text("""
                            UPDATE userVWAP SET Temporalidad=:tf, periodo=:per, emaFast=:ef, emaSlow=:es,
                                adxPeriod=:ap, minAdx=:ma, minRr=:rr, maxCrossAge=:mca, usarBreakEven=:be,
                                usarTSL=:tsl, operar=:op, borrado=0, origen='OPTIMIZADOR',
                                estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db.execute(text("""
                            INSERT INTO userVWAP (idUsuario, idCuenta, symbol, Temporalidad, periodo, emaFast,
                                emaSlow, adxPeriod, minAdx, minRr, maxCrossAge, usarBreakEven, usarTSL,
                                multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :ef, :es, :ap, :ma, :rr, :mca, :be, :tsl,
                                1.0, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "PATRON4H":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "fvg": float(best["fvgMinPct"]), "disp": float(best["displacementPct"]),
                        "am": float(best["atrMult"]), "rr": float(best["minRr"]),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db_w.execute(text("""
                            UPDATE userPATRON4H SET Temporalidad=:tf, periodo=:per, fvgMinPct=:fvg,
                                displacementPct=:disp, atrMult=:am, minRr=:rr, usarBreakEven=:be,
                                usarTSL=:tsl, operar=:op, borrado=0, origen='OPTIMIZADOR',
                                estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db_w.execute(text("""
                            INSERT INTO userPATRON4H (idUsuario, idCuenta, symbol, Temporalidad, periodo,
                                fvgMinPct, displacementPct, atrMult, minRr, usarBreakEven, usarTSL,
                                multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :fvg, :disp, :am, :rr, :be, :tsl,
                                1.0, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "SPEEDBOT":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "am": float(best["atrMult"]), "br": float(best["bodyRatio"]),
                        "cr": float(best["confirmRatio"]), "rr": float(best["minRr"]),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db_w.execute(text("""
                            UPDATE userSPEEDBOT SET Temporalidad=:tf, periodo=:per, atrMult=:am,
                                bodyRatio=:br, confirmRatio=:cr, minRr=:rr, usarBreakEven=:be,
                                usarTSL=:tsl, operar=:op, borrado=0, origen='OPTIMIZADOR',
                                estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db_w.execute(text("""
                            INSERT INTO userSPEEDBOT (idUsuario, idCuenta, symbol, Temporalidad, periodo,
                                atrMult, bodyRatio, confirmRatio, minRr, usarBreakEven, usarTSL,
                                multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :am, :br, :cr, :rr, :be, :tsl,
                                1.0, :op, 0, 'Continua', 'Estructural', 'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "SWING4H":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "dp": int(best.get("donchianPeriod", 15)), "ep": int(best.get("emaPeriod", 50)),
                        "adx": float(best.get("minAdx", 18.0)), "slm": float(best.get("slAtrMult", 1.8)),
                        "trm": float(best.get("trailAtrMult", 1.5)), "rr": float(best.get("minRr", 3.0)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", True) else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db_w.execute(text("""
                            UPDATE userSWING4H SET Temporalidad=:tf, periodo=:per,
                                donchianPeriod=:dp, emaPeriod=:ep, minAdx=:adx,
                                slAtrMult=:slm, trailAtrMult=:trm, minRr=:rr,
                                usarBreakEven=:be, usarTSL=:tsl, operar=:op, borrado=0,
                                origen='OPTIMIZADOR', estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db_w.execute(text("""
                            INSERT INTO userSWING4H (idUsuario, idCuenta, symbol, Temporalidad, periodo,
                                donchianPeriod, emaPeriod, minAdx, slAtrMult, trailAtrMult, minRr,
                                usarBreakEven, usarTSL, multiplicadorRiesgo, operar, borrado,
                                accionCierre, tipoCierre, origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :dp, :ep, :adx, :slm, :trm, :rr,
                                :be, :tsl, 1.0, :op, 0, 'Continua', 'Estructural',
                                'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "PENDULUM":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "adx": float(best.get("maxAdx", 22.0)), "bbs": float(best.get("bbStd", 2.0)),
                        "rsil": float(best.get("rsiLow", 34.0)), "slm": float(best.get("slAtrMult", 1.5)),
                        "rr": float(best.get("minRr", 1.5)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db_w.execute(text("""
                            UPDATE userPENDULUM SET Temporalidad=:tf, periodo=:per,
                                maxAdx=:adx, bbStd=:bbs, rsiLow=:rsil, slAtrMult=:slm, minRr=:rr,
                                usarBreakEven=:be, usarTSL=:tsl, operar=:op, borrado=0,
                                origen='OPTIMIZADOR', estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db_w.execute(text("""
                            INSERT INTO userPENDULUM (idUsuario, idCuenta, symbol, Temporalidad, periodo,
                                maxAdx, bbStd, rsiLow, slAtrMult, minRr, usarBreakEven, usarTSL,
                                multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :adx, :bbs, :rsil, :slm, :rr,
                                :be, :tsl, 1.0, :op, 0, 'Continua', 'Estructural',
                                'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "SWEEP":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 90)),
                        "lb": int(best.get("lookback", 20)), "mwr": float(best.get("minWickRatio", 0.35)),
                        "slb": float(best.get("slAtrBuffer", 0.30)), "rr": float(best.get("minRr", 2.0)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db_w.execute(text("""
                            UPDATE userSWEEP SET Temporalidad=:tf, periodo=:per,
                                lookback=:lb, minWickRatio=:mwr, slAtrBuffer=:slb, minRr=:rr,
                                usarBreakEven=:be, usarTSL=:tsl, operar=:op, borrado=0,
                                origen='OPTIMIZADOR', estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db_w.execute(text("""
                            INSERT INTO userSWEEP (idUsuario, idCuenta, symbol, Temporalidad, periodo,
                                lookback, minWickRatio, slAtrBuffer, minRr, usarBreakEven, usarTSL,
                                multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :lb, :mwr, :slb, :rr,
                                :be, :tsl, 1.0, :op, 0, 'Continua', 'Estructural',
                                'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                elif strat == "FIBONACCI":
                    p = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "pl": int(best.get("pivotLen", 5)), "mia": float(best.get("minImpAtr", 2.5)),
                        "ma": float(best.get("minAdx", 18.0)), "tpm": str(best.get("tpMode", "swing0")),
                        "rr": float(best.get("minRr", 1.3)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "op": acc_op_val,
                    }
                    if del_id:
                        p["rid"] = del_id
                        db_w.execute(text("""
                            UPDATE userFIBONACCI SET Temporalidad=:tf, periodo=:per,
                                pivotLen=:pl, minImpAtr=:mia, minAdx=:ma, tpMode=:tpm, minRr=:rr,
                                usarBreakEven=:be, usarTSL=:tsl, operar=:op, borrado=0,
                                origen='OPTIMIZADOR', estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()
                            WHERE id=:rid
                        """), p)
                    else:
                        p.update({"uid": uid, "cid": cid, "sym": sym})
                        db_w.execute(text("""
                            INSERT INTO userFIBONACCI (idUsuario, idCuenta, symbol, Temporalidad, periodo,
                                pivotLen, minImpAtr, minAdx, tpMode, minRr, usarBreakEven, usarTSL,
                                multiplicadorRiesgo, operar, borrado, accionCierre, tipoCierre,
                                origen, estadoRecomendacion, fechaRecomendacion)
                            VALUES (:uid, :cid, :sym, :tf, :per, :pl, :mia, :ma, :tpm, :rr,
                                :be, :tsl, 1.0, :op, 0, 'Continua', 'Estructural',
                                'OPTIMIZADOR', 'NUEVA', NOW())
                        """), p)

                added_rows += 1
                sym_added_any = True
            if sym_added_any:
                added_syms.append(f"{sym} (WR={wr_val:.0f}%, PnL=${pnl_val:,.0f})")
                db_w.commit()
        finally:
            try:
                db_w.close()
            except Exception:
                pass

    logger.info(
        f"✨ [SaturdayDiscover] {strat}: {evaluated} candidatas evaluadas | "
        f"{len(added_syms)} ganadoras agregadas ({added_rows} filas, operar={op_val}) en cuentas {acc_ids} "
        f"({time.time()-t0:.1f}s) -> {added_syms}"
    )
    return {"strategy": strat, "evaluated": evaluated, "added": added_rows, "symbols": added_syms, "elapsedSec": round(time.time() - t0, 2)}


def apply_weekly_performance_matrix_activations(
    target_account_ids: Optional[List[int]] = None,
    dry_run: bool = False,
    lookback_weeks: int = 3,
) -> Dict[str, Any]:
    """
    Fase final del proceso sabatino basada en la Matriz de Rendimiento PONDERADA de 3 semanas
    (50% semana actual S0 + 30% semana anterior S-1 + 20% hace 2 semanas S-2),
    excluyendo cualquier operación con temporalidad <= 5 min (1m, 2m, 3m, 5m):
      - Aplica VETO (`operar = 0`) a las combinaciones (estrategia, activo) en ROJO INTENSO
        (usando las mismas reglas de la Matriz de Rendimiento):
          1) PnL ponderado <= -$50  O  (ops >= 5 y PnL ponderado <= -$20)
          2) Excede `% pérdida` del capital de la cuenta (PnL ponderado <= -Capital * pctPerdida / 100)
          3) Muestra alta con WR bajo: ops >= 10 y WR <= 25%
          4) Racha 0% WR: >= 5 operaciones perdidas sin ninguna ganada
          5) Bajo equilibrio: ops >= 5, PF < 1.0 y WR < 40%
      - TODAS las demás combinaciones —incluidas las que NO tienen dato/operaciones (`ops == 0`)—
        SÍ entran en operación (`operar = 1`), respetando siempre:
          * Excluye RATIOS (método propio).
          * Excluye filas de `idUsuario = 3` (Raúl - dinero real) y filas `borrado = 1`.
          * Respeta uña roja (incompatibilidad), uña naranja (capital insuficiente) y Regla 6 (WR/Rend = —).
          * Nunca cierra posiciones abiertas.
    """
    t0 = time.time()
    from datetime import datetime, timedelta
    now = datetime.now()
    days_since_sunday = (now.weekday() + 1) % 7
    w0_start = (now - timedelta(days=days_since_sunday)).replace(hour=0, minute=0, second=0, microsecond=0)
    w1_start = w0_start - timedelta(days=7)
    w2_start = w0_start - timedelta(days=14)
    week_start = w2_start

    strat_tables = [
        ("RIDER", "userCART", ("RIDER", "CART")),
        ("SILVERBULLET", "userSILVERBULLET", ("SILVERBULLET", "SILVER BULLET")),
        ("QTREND", "userQTREND", ("QTREND",)),
        ("ICHIMOKU", "userICHIMOKU", ("ICHIMOKU",)),
        ("VWAP", "userVWAP", ("VWAP",)),
        ("PATRON4H", "userPATRON4H", ("PATRON4H",)),
        ("SNIPER", "userSNIPER", ("SNIPER",)),
        ("SPEEDBOT", "userSPEEDBOT", ("SPEEDBOT",)),
        ("SWING4H", "userSWING4H", ("SWING4H",)),
        ("PENDULUM", "userPENDULUM", ("PENDULUM",)),
        ("SWEEP", "userSWEEP", ("SWEEP",)),
        ("FIBONACCI", "userFIBONACCI", ("FIBONACCI",)),
        ("BREAKOUT", "userBREAKOUT", ("BREAKOUT",)),
    ]

    db = SessionLocal()
    turned_off_intense = 0
    turned_off_soft_pct = 0
    turned_on = 0
    kept_on = 0
    kept_off_guard = 0
    accounts_processed = 0
    details_off: List[str] = []

    try:
        from backend.api.routes import check_account_capital_for_symbol, annotate_strategy_list_compatibility

        acc_where = "Activo = 1 AND COALESCE(Concentradora, 0) = 0"
        if target_account_ids:
            ids_str = ",".join(str(int(a)) for a in target_account_ids)
            acc_where += f" AND idCuenta IN ({ids_str})"

        accounts = db.execute(text(f"""
            SELECT idCuenta, Nombre, COALESCE(Capital, 0) AS cap,
                   COALESCE(porcentajePerdida, 1.5) AS pctPerdida
            FROM cuenta
            WHERE {acc_where}
            ORDER BY idCuenta ASC
        """)).mappings().all()

        for acc in accounts:
            idc = int(acc["idCuenta"])
            acc_name = str(acc["Nombre"] or f"#{idc}")
            free_cap = float(acc["cap"] or 0.0)
            pct_perdida = float(acc["pctPerdida"] or 1.5)
            if pct_perdida <= 0.0:
                pct_perdida = 1.5

            # Capital base de la cuenta (Capital libre + margen retenido en OPEN)
            mrg_row = db.execute(
                text("SELECT COALESCE(SUM(COALESCE(margin_used, 0)), 0) FROM trades WHERE idCuenta = :idc AND status = 'OPEN'"),
                {"idc": idc},
            ).fetchone()
            base_cap = free_cap + (float(mrg_row[0] or 0.0) if mrg_row else 0.0)
            loss_pct_limit_usd = round(base_cap * (pct_perdida / 100.0), 2) if base_cap > 0 else 0.0

            # Matriz PONDERADA de 3 semanas (50% S0 + 30% S-1 + 20% S-2), excluyendo <= 5 min
            tr_rows = db.execute(text("""
                SELECT UPPER(TRIM(COALESCE(strategy, ''))) AS st,
                       UPPER(TRIM(COALESCE(symbol, ''))) AS sym,
                       COUNT(*) AS ops,
                       SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END) AS wins,
                       ROUND(SUM(CASE WHEN closeTime >= :w0 THEN COALESCE(pnl, 0) ELSE 0 END), 2) AS p0,
                       ROUND(SUM(CASE WHEN closeTime >= :w1 AND closeTime < :w0 THEN COALESCE(pnl, 0) ELSE 0 END), 2) AS p1,
                       ROUND(SUM(CASE WHEN closeTime >= :w2 AND closeTime < :w1 THEN COALESCE(pnl, 0) ELSE 0 END), 2) AS p2,
                       ROUND(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN pnl ELSE 0 END), 2) AS g_win,
                       ROUND(SUM(CASE WHEN COALESCE(pnl, 0) < 0 THEN ABS(pnl) ELSE 0 END), 2) AS g_loss
                FROM trades
                WHERE idCuenta = :idc
                  AND status = 'CLOSED'
                  AND closeTime >= :w2
                  AND closeTime <= :we
                  AND COALESCE(symbol, '') != ''
                  AND LOWER(TRIM(COALESCE(intervalo, ''))) NOT IN ('1m', '1min', '2m', '2min', '3m', '3min', '5m', '5min')
                GROUP BY UPPER(TRIM(COALESCE(strategy, ''))), UPPER(TRIM(COALESCE(symbol, '')))
            """), {"idc": idc, "w0": w0_start, "w1": w1_start, "w2": w2_start, "we": now}).fetchall()

            perf_map: Dict[Tuple[str, str], Dict[str, float]] = {}
            for tr in tr_rows:
                st_raw = str(tr[0] or "").strip().upper()
                sym_raw = str(tr[1] or "").strip().upper()
                ops_v = int(tr[2] or 0)
                wins_v = int(tr[3] or 0)
                p0_v = float(tr[4] or 0.0)
                p1_v = float(tr[5] or 0.0)
                p2_v = float(tr[6] or 0.0)
                gw_v = float(tr[7] or 0.0)
                gl_v = float(tr[8] or 0.0)
                w_pnl = round(0.50 * p0_v + 0.30 * p1_v + 0.20 * p2_v, 2)
                perf_map[(st_raw, sym_raw)] = {
                    "pnl": w_pnl, "ops": ops_v, "wins": wins_v,
                    "g_win": gw_v, "g_loss": gl_v,
                    "p0": p0_v, "p1": p1_v, "p2": p2_v,
                }

            accounts_processed += 1
            for strat_key, tbl, aliases in strat_tables:
                cfg_rows = db.execute(text(f"""
                    SELECT id, idUsuario, symbol, operar
                    FROM `{tbl}`
                    WHERE idCuenta = :idc AND COALESCE(borrado, 0) = 0
                """), {"idc": idc}).mappings().all()

                compat_items = [{"symbol": str(r["symbol"] or "").strip()} for r in cfg_rows]
                try:
                    annotate_strategy_list_compatibility(db, strat_key, compat_items)
                except Exception:
                    pass
                incompat_syms = {
                    str(it.get("symbol") or "").strip().upper()
                    for it in compat_items
                    if it.get("compatible") is False
                }

                # Regla 6: activos cuya última calibración dio guion (—) en WR/Rend (0 ops o sin dato)
                no_wr_rend_syms = set()
                try:
                    ssc_rows = db.execute(
                        text("SELECT symbol, parametersJson FROM symbolstrategyconfig WHERE UPPER(strategy) = :st"),
                        {"st": strat_key.upper()},
                    ).fetchall()
                    for sr in ssc_rows:
                        s_u = str(sr[0] or "").strip().upper()
                        try:
                            pj_d = json.loads(sr[1]) if sr[1] else {}
                        except Exception:
                            pj_d = {}
                        tr_c = pj_d.get("totalTrades")
                        wr_c = pj_d.get("winRate")
                        ret_c = pj_d.get("totalReturnPct")
                        pnl_c = pj_d.get("netProfit")
                        _bad_q = False
                        if tr_c is not None and int(tr_c) > 0:
                            try:
                                _q_ok_m, _ = meets_quality_activation_gate(pj_d, pj_d, strat_key)
                                _bad_q = not _q_ok_m
                            except Exception:
                                _bad_q = False
                        if (
                            pj_d.get("recommendation") == "SIN_WR_REND"
                            or (tr_c is not None and int(tr_c) <= 0)
                            or (wr_c is None and tr_c is not None)
                            or (ret_c is None and pnl_c is None and tr_c is not None)
                            or (wr_c is not None and float(wr_c) <= 0.0)
                            or (ret_c is not None and float(ret_c) <= 0.0)
                            or (pnl_c is not None and float(pnl_c) <= 0.0)
                            or _bad_q
                        ):
                            no_wr_rend_syms.add(s_u)
                except Exception:
                    pass

                for row in cfg_rows:
                    rid = int(row["id"])
                    sym = str(row["symbol"] or "").strip()
                    sym_u = sym.upper()
                    cur_op = int(row["operar"] or 0)

                    # Sumar aliases (ej. RIDER + CART)
                    pnl_sum = 0.0
                    ops_sum = 0
                    wins_sum = 0
                    gw_sum = 0.0
                    gl_sum = 0.0
                    for al in aliases:
                        d_al = perf_map.get((al, sym_u))
                        if d_al:
                            pnl_sum = round(pnl_sum + d_al["pnl"], 2)
                            ops_sum += int(d_al["ops"])
                            wins_sum += int(d_al["wins"])
                            gw_sum += float(d_al["g_win"])
                            gl_sum += float(d_al["g_loss"])

                    losses_sum = max(0, ops_sum - wins_sum)
                    wr_pct = round((wins_sum / ops_sum) * 100.0, 1) if ops_sum > 0 else 0.0
                    pf_val = round(gw_sum / gl_sum, 2) if gl_sum > 0 else (99.0 if gw_sum > 0 else 0.0)

                    # Evaluar las 5 reglas de ROJO INTENSO (solo si tiene datos/pérdida; sin datos ops_sum == 0 -> SÍ entra)
                    veto_reasons = []
                    if ops_sum > 0 and pnl_sum < -0.004:
                        if pnl_sum <= -50.0:
                            veto_reasons.append("pnl_w<=-50")
                        elif ops_sum >= 5 and pnl_sum <= -20.0:
                            veto_reasons.append("sangrado_5+ops")
                        if loss_pct_limit_usd > 0.0 and pnl_sum <= -loss_pct_limit_usd:
                            veto_reasons.append(f"excede_{pct_perdida:g}%")
                        if ops_sum >= 10 and wr_pct <= 25.0:
                            veto_reasons.append("wr<=25%_10+ops")
                        if losses_sum >= 5 and wins_sum == 0:
                            veto_reasons.append("0%_wr_5+L")
                        if ops_sum >= 5 and pf_val < 1.0 and wr_pct < 40.0:
                            veto_reasons.append(f"bajo_eq_pf={pf_val:.2f}")

                    if veto_reasons:
                        turned_off_intense += 1
                        if cur_op != 0 and not dry_run:
                            db.execute(
                                text(f"UPDATE `{tbl}` SET operar = 0 WHERE id = :rid"),
                                {"rid": rid},
                            )
                        details_off.append(
                            f"#{idc} {acc_name} | {strat_key} {sym}: ${pnl_sum:,.2f} ({ops_sum} ops, {wins_sum}W, WR {wr_pct:.0f}%, PF {pf_val:.2f}) -> OFF ({'+'.join(veto_reasons)})"
                        )
                    else:
                        # Todas las demás —incluyendo las sin dato (ops_sum == 0)— SÍ entran en operación,
                        # respetando uña roja, uña naranja y Regla 6 (calibración WR/Rend = —)
                        incompat = sym_u in incompat_syms
                        missing_calib_metrics = sym_u in no_wr_rend_syms
                        can_aff = True
                        try:
                            can_aff, _, _ = check_account_capital_for_symbol(db, idc, sym, strategy=strat_key)
                        except Exception:
                            can_aff = True

                        if incompat or not can_aff or missing_calib_metrics:
                            kept_off_guard += 1
                            if cur_op != 0 and not dry_run:
                                db.execute(
                                    text(f"UPDATE `{tbl}` SET operar = 0 WHERE id = :rid"),
                                    {"rid": rid},
                                )
                        else:
                            if cur_op == 0:
                                turned_on += 1
                                if not dry_run:
                                    db.execute(
                                        text(f"UPDATE `{tbl}` SET operar = 1 WHERE id = :rid"),
                                        {"rid": rid},
                                    )
                            else:
                                kept_on += 1

        if not dry_run:
            db.commit()

        logger.info(
            f"📊 [SaturdayMatrix Ponderado 50/30/20] {week_start.strftime('%Y-%m-%d')}->{now.strftime('%Y-%m-%d')} "
            f"(dry_run={dry_run}, cuentas={accounts_processed}): "
            f"OFF veto={turned_off_intense} | ON nuevas={turned_on} | ON mantenidas={kept_on} | "
            f"OFF guardia(uña/Regla6)={kept_off_guard} ({time.time()-t0:.1f}s)"
        )
        return {
            "status": "success",
            "mode": "ponderado_50_30_20",
            "dryRun": dry_run,
            "weekStart": week_start.strftime("%Y-%m-%d"),
            "weekEnd": now.strftime("%Y-%m-%d"),
            "accountsProcessed": accounts_processed,
            "offRedIntense": turned_off_intense,
            "offRedSoftOverPct": turned_off_soft_pct,
            "activated": turned_on,
            "keptActive": kept_on,
            "keptOffByGuard": kept_off_guard,
            "sampleOff": details_off[:20],
            "elapsedSec": round(time.time() - t0, 2),
        }
    finally:
        try:
            db.close()
        except Exception:
            pass


def meets_daily_reactivation_gate(metrics: Dict[str, Any]) -> Tuple[bool, str]:
    """
    Puerta de RE-ACTIVACIÓN con histéresis para la Guardia Diaria (01:00 AM L-V).
    Exige mejora comprobada muy por encima del umbral de apagado para evitar parpadeo:
      - Baja Liquidez / Verano: WR$ >= 62.0%, Rend >= 5.0%, PF >= 1.50, Ops >= 6, WR >= 35%
      - Modo Normal:            WR$ >= 59.0%, Rend >= 4.0%, PF >= 1.50, Ops >= 6, WR >= 35%
    """
    m = metrics or {}
    pf = float(m.get("profitFactor") or 0.0)
    wr = float(m.get("winRate") or 0.0)
    pnl = float(m.get("netProfit") or 0.0)
    wr_usd = float(m.get("wrUsd") or (round((pf / (pf + 1.0)) * 100.0, 1) if pf > 0 else 0.0))
    tr_cnt = int(m.get("totalTrades") or 0)
    ret_pct = m.get("totalReturnPct")
    if ret_pct is None:
        init_cap = float(m.get("initialCapital") or 1000.0)
        if init_cap > 0 and pnl != 0.0:
            ret_pct = round((pnl / init_cap) * 100.0, 2)

    low_liq = False
    try:
        from backend.services.riskGuardService import getSeasonalRegimeMode
        low_liq = getSeasonalRegimeMode().get("mode") in ("LOW_LIQ", "TRANSITION")
    except Exception:
        pass

    wr_usd_min = 62.0 if low_liq else 59.0
    rend_min = 5.0 if low_liq else 4.0
    if tr_cnt < 6:
        return False, f"Ops {tr_cnt} < 6"
    if wr < 35.0:
        return False, f"WR {wr:.1f}% < 35.0%"
    if pnl <= 0.0 or ret_pct is None or float(ret_pct) < rend_min:
        return False, f"Rend {float(ret_pct or 0.0):.2f}% < {rend_min:.1f}%"
    if wr_usd < wr_usd_min:
        return False, f"WR$ {wr_usd:.1f}% < {wr_usd_min:.1f}%"
    if pf < 1.50:
        return False, f"PF {pf:.2f} < 1.50"
    return True, f"OK_REACTIVAR (WR$={wr_usd:.1f}%, Rend={float(ret_pct):.1f}%, PF={pf:.2f}, WR={wr:.1f}%)"


def run_daily_strict_quality_guard(dry_run: bool = False, notify_telegram: bool = True) -> Dict[str, Any]:
    """
    Guardia diaria entre semana (L–V 01:00 AM CDMX, pre-Londres):
      - Audita en vivo todos los activos (activos e inactivos) en las estrategias y cuentas activas
        usando el capital real asignado a cada cuenta.
      - Si operar=1: desactiva (`operar=0`) si cayó debajo de la puerta estricta Y NO tiene posición abierta.
      - Si operar=0: re-activa (`operar=1`) solo si supera la puerta de histéresis (`meets_daily_reactivation_gate`),
        es compatible con la estrategia y la cuenta tiene capital suficiente.
      - No modifica parámetros en vivo ni toca operaciones abiertas.
    """
    import urllib.request
    import urllib.parse
    from backend.api.routes import check_account_capital_for_symbol, annotate_strategy_list_compatibility

    t0 = time.time()
    db = SessionLocal()
    try:
        accounts = db.execute(text("""
            SELECT idCuenta, Nombre FROM cuenta
            WHERE Activo = 1 AND COALESCE(Concentradora, 0) = 0 AND idCuenta > 1
            ORDER BY idCuenta ASC
        """)).fetchall()
        open_rows = db.execute(text("""
            SELECT idCuenta, UPPER(COALESCE(strategy, '')), UPPER(REPLACE(COALESCE(symbol, ''), '/', '')), UPPER(COALESCE(setup, ''))
            FROM trades WHERE status = 'OPEN'
        """)).fetchall()
    finally:
        db.close()

    acc_map = {int(r[0]): str(r[1]) for r in accounts}
    if not acc_map:
        return {"status": "ok", "checked": 0, "deactivated": 0, "protectedOpen": 0}
    acc_in = ",".join(str(a) for a in acc_map.keys())
    open_keys = {(int(r[0]), str(r[1]), str(r[2]), str(r[3])) for r in open_rows}

    def _has_open(idc: int, aliases: List[str], sym: str) -> bool:
        sc, su = sym.replace("/", "").upper(), sym.upper()
        return any(o[0] == idc and any(a in o[1] for a in aliases) and (o[2] == sc or o[3] == su) for o in open_keys)

    def _cfg_for(strat: str, r: Dict[str, Any]) -> Dict[str, Any]:
        tf = str(r.get("Temporalidad") or "1h").lower()
        per = int(r.get("periodo") or 90)
        if strat == "VWAP":
            return {
                "temporalidad": tf, "periodo": per,
                "emaFast": int(r.get("emaFast") or 9), "emaSlow": int(r.get("emaSlow") or 21),
                "adxPeriod": int(r.get("adxPeriod") or 14), "minAdx": float(r.get("minAdx") or 20.0),
                "minRr": float(r.get("minRr") or 2.0), "maxCrossAge": int(r.get("maxCrossAge") or 6),
                "usarBreakEven": bool(r.get("usarBreakEven", True)), "usarTSL": bool(r.get("usarTSL", False)),
            }
        if strat == "PATRON4H":
            return {
                "temporalidad": tf, "periodo": per,
                "fvgMinPct": float(r.get("fvgMinPct") or 0.001), "displacementPct": float(r.get("displacementPct") or 0.003),
                "atrMult": float(r.get("atrMult") or 1.2), "minRr": float(r.get("minRr") or 2.0),
                "usarBreakEven": bool(r.get("usarBreakEven", True)), "usarTSL": bool(r.get("usarTSL", False)),
            }
        if strat == "SPEEDBOT":
            return {
                "temporalidad": tf, "periodo": per,
                "atrMult": float(r.get("atrMult") or 1.2), "bodyRatio": float(r.get("bodyRatio") or 0.65),
                "confirmRatio": float(r.get("confirmRatio") or 0.30), "minRr": float(r.get("minRr") or 2.0),
                "usarBreakEven": bool(r.get("usarBreakEven", True)), "usarTSL": bool(r.get("usarTSL", False)),
            }
        if strat == "SWING4H":
            return {
                "temporalidad": tf, "periodo": per,
                "donchianPeriod": int(r.get("donchianPeriod") or 15), "emaPeriod": int(r.get("emaPeriod") or 50),
                "minAdx": float(r.get("minAdx") or 18.0), "slAtrMult": float(r.get("slAtrMult") or 1.8),
                "trailAtrMult": float(r.get("trailAtrMult") or 1.5), "minRr": float(r.get("minRr") or 3.0),
                "usarBreakEven": bool(r.get("usarBreakEven", True)), "usarTSL": bool(r.get("usarTSL", True)),
            }
        if strat == "PENDULUM":
            return {
                "temporalidad": tf, "periodo": per,
                "maxAdx": float(r.get("maxAdx") or 22.0), "bbStd": float(r.get("bbStd") or 2.0),
                "rsiLow": float(r.get("rsiLow") or 34.0), "slAtrMult": float(r.get("slAtrMult") or 1.5),
                "minRr": float(r.get("minRr") or 1.5),
                "usarBreakEven": bool(r.get("usarBreakEven", True)), "usarTSL": bool(r.get("usarTSL", False)),
            }
        if strat == "SWEEP":
            return {
                "temporalidad": tf, "periodo": per,
                "lookback": int(r.get("lookback") or 20), "minWickRatio": float(r.get("minWickRatio") or 0.35),
                "slAtrBuffer": float(r.get("slAtrBuffer") or 0.30), "minRr": float(r.get("minRr") or 2.0),
                "usarBreakEven": bool(r.get("usarBreakEven", True)), "usarTSL": bool(r.get("usarTSL", False)),
            }
        if strat == "FIBONACCI":
            return {
                "temporalidad": tf, "periodo": per,
                "pivotLen": int(r.get("pivotLen") or 5), "minImpAtr": float(r.get("minImpAtr") or 2.5),
                "minAdx": float(r.get("minAdx") or 18.0), "tpMode": str(r.get("tpMode") or "swing0"),
                "minRr": float(r.get("minRr") or 1.3),
                "usarBreakEven": bool(r.get("usarBreakEven", True)), "usarTSL": bool(r.get("usarTSL", False)),
            }
        return {"temporalidad": tf, "periodo": per}

    recompute_strats = [
        ("VWAP", "userVWAP", ["VWAP", "MOMENTUM"]),
        ("PATRON4H", "userPATRON4H", ["PATRON4H"]),
        ("SPEEDBOT", "userSPEEDBOT", ["SPEEDBOT"]),
        ("SWING4H", "userSWING4H", ["SWING4H"]),
        ("PENDULUM", "userPENDULUM", ["PENDULUM"]),
        ("SWEEP", "userSWEEP", ["SWEEP"]),
        ("FIBONACCI", "userFIBONACCI", ["FIBONACCI"]),
    ]
    live_api_strats = [
        ("SILVERBULLET", "userSILVERBULLET", "silverbullet", ["SILVERBULLET", "SILVER BULLET"]),
        ("BREAKOUT", "userBREAKOUT", "breakout", ["BREAKOUT"]),
        ("QTREND", "userQTREND", "qtrend", ["QTREND"]),
        ("ICHIMOKU", "userICHIMOKU", "ichimoku", ["ICHIMOKU"]),
        ("RIDER", "userCART", "cart", ["RIDER", "CART"]),
        ("SNIPER", "userSNIPER", "sniper", ["SNIPER"]),
    ]

    tot_checked = 0
    tot_deact = 0
    tot_react = 0
    tot_prot = 0
    by_strat_off: Dict[str, int] = {}
    by_strat_on: Dict[str, int] = {}

    for strat, tbl, aliases in recompute_strats:
        db = SessionLocal()
        try:
            rows = [dict(r) for r in db.execute(text(f"SELECT * FROM `{tbl}` WHERE idCuenta IN ({acc_in}) AND COALESCE(borrado,0)=0")).mappings().fetchall()]
            compat_items = [{"symbol": str(r["symbol"]).strip()} for r in rows]
            try:
                annotate_strategy_list_compatibility(db, strat, compat_items)
            except Exception:
                pass
            incompat_syms = {str(it["symbol"]).strip().upper() for it in compat_items if it.get("compatible") is False}
        finally:
            db.close()
        tot_checked += len(rows)
        to_off: List[int] = []
        to_on: List[int] = []
        for r in rows:
            idc = int(r["idCuenta"])
            sym = str(r["symbol"]).strip()
            cur_op = int(r.get("operar") or 0)
            cfg = _cfg_for(strat, r)
            try:
                m = _recompute_realistic_metrics_for_winner(strat, sym, cfg, {}, idCuenta=idc)
            except Exception:
                continue
            if cur_op == 1:
                ok, _ = meets_quality_activation_gate(m, cfg, strat)
                if not ok:
                    if _has_open(idc, aliases, sym):
                        tot_prot += 1
                    else:
                        to_off.append(int(r["id"]))
            else:
                if sym.upper() in incompat_syms:
                    continue
                ok_re, _ = meets_daily_reactivation_gate(m)
                if ok_re:
                    db_c = SessionLocal()
                    try:
                        can_aff, _, _ = check_account_capital_for_symbol(db_c, idc, sym, strategy=strat)
                    finally:
                        db_c.close()
                    if can_aff:
                        to_on.append(int(r["id"]))
        if (to_off or to_on) and not dry_run:
            db = SessionLocal()
            try:
                if to_off:
                    db.execute(text(f"UPDATE `{tbl}` SET operar = 0 WHERE id IN ({','.join(str(x) for x in to_off)})"))
                if to_on:
                    db.execute(text(f"UPDATE `{tbl}` SET operar = 1 WHERE id IN ({','.join(str(x) for x in to_on)})"))
                db.commit()
            finally:
                db.close()
        tot_deact += len(to_off)
        tot_react += len(to_on)
        st_lbl = "MOMENTUM" if strat == "VWAP" else strat
        if to_off:
            by_strat_off[st_lbl] = len(to_off)
        if to_on:
            by_strat_on[st_lbl] = len(to_on)

    for strat, tbl, ep, aliases in live_api_strats:
        db = SessionLocal()
        try:
            rows = [dict(r) for r in db.execute(text(f"SELECT * FROM `{tbl}` WHERE idCuenta IN ({acc_in}) AND COALESCE(borrado,0)=0")).mappings().fetchall()]
            compat_items = [{"symbol": str(r["symbol"]).strip()} for r in rows]
            try:
                annotate_strategy_list_compatibility(db, strat, compat_items)
            except Exception:
                pass
            incompat_syms = {str(it["symbol"]).strip().upper() for it in compat_items if it.get("compatible") is False}
        finally:
            db.close()
        tot_checked += len(rows)
        to_off = []
        to_on = []
        for r in rows:
            idc = int(r["idCuenta"])
            sym = str(r["symbol"]).strip()
            cur_op = int(r.get("operar") or 0)
            if cur_op == 0 and sym.upper() in incompat_syms:
                continue
            params: Dict[str, Any] = {"idCuenta": idc, "timeframe": str(r.get("Temporalidad") or "1h").lower(), "days": int(r.get("periodo") or 90)}
            if strat == "SILVERBULLET":
                for k in ("ventana", "fvgMinPct", "minAdx", "minRr", "maxRr", "modoEntrada"):
                    if r.get(k) is not None and str(r.get(k)).strip() != "": params[k] = r[k]
                for bk in ("usarFiltroHtf", "usarBreakEven"):
                    if r.get(bk) is not None: params[bk] = str(bool(r[bk])).lower()
                if r.get("multiplicadorRiesgo") is not None: params["multiplicadorRiesgo"] = float(r["multiplicadorRiesgo"])
            elif strat == "BREAKOUT":
                for k in ("minRr", "maxRr", "atrMult", "slAtrMult", "tpAtrMult", "bufferPips", "horaInicio", "horaFin"):
                    if r.get(k) is not None and str(r.get(k)).strip() != "": params[k] = r[k]
                for bk in ("usarBreakEven", "usarTSL", "usarFiltroTendencia"):
                    if r.get(bk) is not None: params[bk] = str(bool(r[bk])).lower()
            elif strat == "QTREND":
                for k in ("minRr", "atrMult", "period", "minAdx"):
                    if r.get(k) is not None and str(r.get(k)).strip() != "": params[k] = r[k]
                for bk in ("usarBreakEven", "usarTSL"):
                    if r.get(bk) is not None: params[bk] = str(bool(r[bk])).lower()
            elif strat == "ICHIMOKU":
                for k in ("minRr", "tenkan", "kijun", "senkouB"):
                    if r.get(k) is not None and str(r.get(k)).strip() != "": params[k] = r[k]
                for bk in ("usarBreakEven", "usarTSL"):
                    if r.get(bk) is not None: params[bk] = str(bool(r[bk])).lower()
            elif strat == "RIDER":
                for src, dst in (("EMARapida", "emaRapida"), ("EMALenta", "emaLenta"), ("carWindow", "carWindow"), ("carMultiplier", "carMultiplier")):
                    if r.get(src) is not None: params[dst] = r[src]
                for bk in ("salirBreakeven", "usarTSL"):
                    if r.get(bk) is not None: params[bk] = str(bool(r[bk])).lower()
            elif strat == "SNIPER":
                for k in ("minRr", "rsiOversold", "rsiOverbought"):
                    if r.get(k) is not None and str(r.get(k)).strip() != "": params[k] = r[k]
            url = f"http://127.0.0.1:8004/api/v1/{ep}/analysis/{urllib.parse.quote(sym, safe='/')}?{urllib.parse.urlencode(params)}"
            try:
                d = json.loads(urllib.request.urlopen(url, timeout=30).read().decode())
                m = (d.get("backtest") or {}).get("metrics") or d.get("backtestMetrics") or d.get("metrics") or {}
            except Exception:
                continue
            pf = float(m.get("profitFactor") or 0.0)
            wr_usd = round((pf / (pf + 1.0)) * 100.0, 1) if pf > 0 else 0.0
            m_eval = {
                "totalTrades": int(m.get("totalTrades") or 0),
                "winRate": float(m.get("winRate") or 0.0),
                "wrUsd": wr_usd,
                "profitFactor": pf,
                "netProfit": float(m.get("netProfit") or 0.0),
                "totalReturnPct": float(m.get("totalReturnPct") if m.get("totalReturnPct") is not None else -999.0),
            }
            if cur_op == 1:
                ok, _ = meets_quality_activation_gate(m_eval, r, strat)
                if not ok:
                    if _has_open(idc, aliases, sym):
                        tot_prot += 1
                    else:
                        to_off.append(int(r["id"]))
            else:
                ok_re, _ = meets_daily_reactivation_gate(m_eval)
                if ok_re:
                    db_c = SessionLocal()
                    try:
                        can_aff, _, _ = check_account_capital_for_symbol(db_c, idc, sym, strategy=strat)
                    finally:
                        db_c.close()
                    if can_aff:
                        to_on.append(int(r["id"]))
        if (to_off or to_on) and not dry_run:
            db = SessionLocal()
            try:
                if to_off:
                    db.execute(text(f"UPDATE `{tbl}` SET operar = 0 WHERE id IN ({','.join(str(x) for x in to_off)})"))
                if to_on:
                    db.execute(text(f"UPDATE `{tbl}` SET operar = 1 WHERE id IN ({','.join(str(x) for x in to_on)})"))
                db.commit()
            finally:
                db.close()
        tot_deact += len(to_off)
        tot_react += len(to_on)
        if to_off:
            by_strat_off[strat] = len(to_off)
        if to_on:
            by_strat_on[strat] = len(to_on)

    elapsed = round(time.time() - t0, 1)
    logger.info(
        f"🛡️ [DailyStrictGuard] Revisadas={tot_checked} | Desactivadas={tot_deact} | Re-activadas(histéresis)={tot_react} | "
        f"Protegidas(open)={tot_prot} | OFF={by_strat_off} | ON={by_strat_on} ({elapsed}s)"
    )

    if notify_telegram and not dry_run:
        try:
            from middleware.utils.communications import alertaInmediata
            det_off = ", ".join(f"{k}: {v}" for k, v in sorted(by_strat_off.items(), key=lambda x: -x[1])) if by_strat_off else "Ninguna"
            det_on = ", ".join(f"{k}: {v}" for k, v in sorted(by_strat_on.items(), key=lambda x: -x[1])) if by_strat_on else "Ninguna"
            msg = (
                f"🛡️ <b>Guardia Diaria Pre-Londres (01:00 AM)</b>\n"
                f"• Activos revisados: <b>{tot_checked}</b>\n"
                f"• 🔴 Desactivados (sin pos. abierta): <b>{tot_deact}</b> ({det_off})\n"
                f"• 🟢 Re-activados (histéresis mejora): <b>{tot_react}</b> ({det_on})\n"
                f"• 🔒 Protegidos (posición abierta): <b>{tot_prot}</b>"
            )
            alertaInmediata(msg)
        except Exception as exc_tg:
            logger.debug(f"[DailyStrictGuard] No se pudo enviar alerta Telegram: {exc_tg}")

    return {
        "status": "success",
        "dryRun": dry_run,
        "checked": tot_checked,
        "deactivated": tot_deact,
        "reactivated": tot_react,
        "protectedOpen": tot_prot,
        "byStrategyOff": by_strat_off,
        "byStrategyOn": by_strat_on,
        "elapsedSec": elapsed,
    }
