"""
strategyCalibrator.py
Motor único y determinístico de calibración automática para las 7 estrategias de ATALAia.

Reutilizado de forma idéntica por:
  1. El botón "Calibrar" en la Sección 2 de cada estrategia (POST /api/v1/calibrate/{strategy})
  2. El proceso sabatino (micro*Optimizer.py y accountPortfolioOptimizer.py), garantizando que
     la calibración independiente y la calibración sabatina produzcan exactamente el mismo resultado.

Criterio de selección acordado:
  - Mayor PnL neto (netProfit) con mínimo 3 trades en el periodo (sin restringir WR).
  - Fallback determinístico: si ninguna combinación alcanza 3 trades, se elige el mayor netProfit
    con >= 1 trade.
"""

import os
import sys
import math
import time
import asyncio
import logging
from typing import Dict, Any, List, Optional, Tuple

from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal

logger = logging.getLogger("strategyCalibrator")

MIN_TRADES_QUALITY = 3


def _is_better_candidate(
    cand_pnl: float,
    cand_trades: int,
    cand_pf: float,
    best_pnl: Optional[float],
    best_trades: int,
    best_pf: float
) -> bool:
    """
    Regla determinística de selección:
      1. Cualquier candidato con >= MIN_TRADES_QUALITY trades supera a uno con < MIN_TRADES_QUALITY.
      2. Dentro del mismo nivel, gana el mayor netProfit (desempate por profitFactor).
    """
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


def _extract_metrics_summary(m: Dict[str, Any], initial_capital: float = 1000.0) -> Dict[str, Any]:
    net_pnl = float(m.get("netProfit", m.get("totalPnl", 0.0)) or 0.0)
    wr = float(m.get("winRate", 0.0) or 0.0)
    pf = float(m.get("profitFactor", 0.0) or 0.0)
    tr = int(m.get("totalTrades", 0) or 0)
    dd = float(m.get("maxDrawdownPct", 0.0) or 0.0)
    ret_pct = m.get("totalReturnPct")
    if ret_pct is None:
        ret_pct = round((net_pnl / initial_capital * 100.0), 2) if initial_capital > 0 else 0.0
    else:
        ret_pct = float(ret_pct or 0.0)
    return {
        "netProfit": round(net_pnl, 2),
        "winRate": round(wr, 2),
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


# =============================================================================
# 1. RATIOS
# =============================================================================
def calibrate_ratio(
    pairA: str,
    pairB: str,
    days: int = 180,
    idCuenta: Optional[int] = None,
    emaRapida: int = 2,
    emaLenta: int = 20,
    capital: float = 10000.0,
) -> Dict[str, Any]:
    """
    Calibra un par de RATIOS evaluando todas las temporalidades y características de calibración:
    temporalidad (15min, 30min, 1h, 4h, 1d), tipoEntrada (Selectiva/Exhaustiva),
    tipoCierre (Tolerante/Reactivo/Sincrono), umbralDiferencia (0.15/0.20/0.25),
    salirBreakeven (True/False) y usarTSL (True/False).
    """
    from backend.api.routes import get_cruces_ema_pair_analysis

    t0 = time.time()
    timeframes = ["15min", "30min", "1h", "4h", "1d"]
    entradas = ["Selectiva", "Exhaustiva"]
    cierres = ["Tolerante", "Reactivo", "Sincrono"]
    umbrales_tol = [0.15, 0.20, 0.25]
    booleans = [True, False]

    best_pnl: Optional[float] = None
    best_trades = 0
    best_pf = 0.0
    best_cfg: Optional[Dict[str, Any]] = None
    best_metrics: Dict[str, Any] = {}
    tested = 0

    def _run_one(tf, ent, cie, umb, be, tsl):
        nonlocal tested, best_pnl, best_trades, best_pf, best_cfg, best_metrics
        tested += 1
        try:
            coro = get_cruces_ema_pair_analysis(
                pairA=pairA,
                pairB=pairB,
                timeframe=tf,
                days=days,
                emaRapida=emaRapida,
                emaLenta=emaLenta,
                idCuenta=idCuenta,
                tipoEntrada=ent,
                tipoCierre=cie,
                umbralDiferencia=umb,
                salirBreakeven=be,
                usarTSL=tsl,
                cierreDivergencia=(cie == "Reactivo"),
            )
            try:
                loop = asyncio.get_running_loop()
                # Si ya estamos dentro de un event loop (ej. endpoint sync en threadpool no tiene running loop),
                # usamos asyncio.run en un nuevo loop si no hay uno corriendo.
                res = asyncio.run(coro)
            except RuntimeError:
                res = asyncio.run(coro)
            if not isinstance(res, dict):
                return
            bt = res.get("signalBacktest") or res.get("backtest") or {}
            m = bt.get("metrics") or res.get("metrics") or {}
            pnl = float(m.get("netProfit", m.get("totalPnl", 0.0)) or 0.0)
            tr = int(m.get("totalTrades", 0) or 0)
            pf = float(m.get("profitFactor", 0.0) or 0.0)
            if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                best_pnl = pnl
                best_trades = tr
                best_pf = pf
                best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                best_cfg = {
                    "temporalidad": tf,
                    "periodo": days,
                    "emaRapida": emaRapida,
                    "emaLenta": emaLenta,
                    "tipoEntrada": ent,
                    "tipoCierre": cie,
                    "umbralDiferencia": umb,
                    "salirBreakeven": be,
                    "usarTSL": tsl,
                }
        except Exception as e:
            logger.debug(f"[calibrate_ratio] {pairA}-{pairB} tf={tf} {ent}/{cie}: {e}")

    for tf in timeframes:
        for ent in entradas:
            for cie in cierres:
                umbs = umbrales_tol if cie == "Tolerante" else [0.20]
                for umb in umbs:
                    for be in booleans:
                        for tsl in booleans:
                            _run_one(tf, ent, cie, umb, be, tsl)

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
# 2. RIDER (CART)
# =============================================================================
def calibrate_rider(
    symbol: str,
    days: int = 180,
    idCuenta: Optional[int] = None,
    horaInicio: str = "07:00",
    horaFin: str = "16:00",
    capital: float = 1000.0,
) -> Dict[str, Any]:
    """
    Calibra RIDER evaluando todas las temporalidades (15min, 30min, 1h, 4h) y características:
    carWindow, carMultiplier, salirBreakeven, usarTSL, esperarCierreVela y filtroHorario.
    """
    from backend.services.microCart import fetchCartCandlesHistory, runCartBacktest
    from backend.services.microRatio import calculateSymbolNATR

    t0 = time.time()
    timeframes = ["15min", "30min", "1h", "4h"]
    windows = [14, 16, 18, 20, 22, 24, 26, 28, 30]
    multipliers = [0.5, 0.6, 0.8, 1.0, 1.2, 1.5]

    best_pnl: Optional[float] = None
    best_trades = 0
    best_pf = 0.0
    best_cfg: Optional[Dict[str, Any]] = None
    best_metrics: Dict[str, Any] = {}
    tested = 0

    with SessionLocal() as db:
        specs = _get_symbol_trading_specs(db, symbol)
        for tf in timeframes:
            lookback = 45 if tf == "15min" else (90 if tf == "30min" else (180 if tf == "1h" else 360))
            df = fetchCartCandlesHistory(symbol, timeframe=tf, days=max(lookback, min(days, 360)))
            if df is None or df.empty or len(df) < 40:
                continue
            try:
                natr_pct = calculateSymbolNATR(db, symbol, tf)
            except Exception:
                natr_pct = None

            # Etapa 1: Barrido rápido de (carWindow, carMultiplier) con flags base para ubicar mejores núcleos,
            # y barrido completo de flags (BE, TSL, esperarCierreVela, filtroHorario) sobre los top núcleos por TF.
            top_pairs: List[Tuple[float, int, float]] = []
            for win in windows:
                for mult in multipliers:
                    tested += 1
                    res = runCartBacktest(
                        df=df,
                        symbol=symbol,
                        smaPeriod=2,
                        carWindow=win,
                        carMultiplier=mult,
                        initialCapital=capital,
                        minLots=specs["minLots"],
                        margenPct=specs["margenPct"],
                        pipSize=specs["pipSize"],
                        timeframe=tf,
                        dbSession=db,
                        natrPct=natr_pct,
                        usarTSL=True,
                        salirBreakeven=True,
                        filtroHorario=True,
                        horaInicio=horaInicio,
                        horaFin=horaFin,
                        esperarCierreVela=False,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    top_pairs.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, win, mult))
                    if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                        best_pnl, best_trades, best_pf = pnl, tr, pf
                        best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                        best_cfg = {
                            "temporalidad": tf,
                            "periodo": lookback,
                            "emaRapida": 2,
                            "emaLenta": win,
                            "carWindow": win,
                            "emaSugerida": win,
                            "carMultiplier": mult,
                            "salirBreakeven": True,
                            "usarTSL": True,
                            "filtroHorario": True,
                            "horaInicio": horaInicio,
                            "horaFin": horaFin,
                            "esperarCierreVela": False,
                        }

            # Etapa 2: Evaluar todas las combinaciones de (salirBreakeven, usarTSL, esperarCierreVela, filtroHorario)
            # en los 5 mejores pares (carWindow, carMultiplier) de cada temporalidad.
            top_pairs.sort(key=lambda x: x[0], reverse=True)
            for _, win, mult in top_pairs[:5]:
                for be in (True, False):
                    for tsl in (True, False):
                        for ecv in (False, True):
                            for fh in (True, False):
                                if be and tsl and (not ecv) and fh:
                                    continue  # Ya evaluado en Etapa 1
                                tested += 1
                                res = runCartBacktest(
                                    df=df,
                                    symbol=symbol,
                                    smaPeriod=2,
                                    carWindow=win,
                                    carMultiplier=mult,
                                    initialCapital=capital,
                                    minLots=specs["minLots"],
                                    margenPct=specs["margenPct"],
                                    pipSize=specs["pipSize"],
                                    timeframe=tf,
                                    dbSession=db,
                                    natrPct=natr_pct,
                                    usarTSL=tsl,
                                    salirBreakeven=be,
                                    filtroHorario=fh,
                                    horaInicio=horaInicio,
                                    horaFin=horaFin,
                                    esperarCierreVela=ecv,
                                )
                                m = res.get("metrics", {})
                                pnl = float(m.get("netProfit", 0.0) or 0.0)
                                tr = int(m.get("totalTrades", 0) or 0)
                                pf = float(m.get("profitFactor", 0.0) or 0.0)
                                if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                                    best_pnl, best_trades, best_pf = pnl, tr, pf
                                    best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                                    best_cfg = {
                                        "temporalidad": tf,
                                        "periodo": lookback,
                                        "emaRapida": 2,
                                        "emaLenta": win,
                                        "carWindow": win,
                                        "emaSugerida": win,
                                        "carMultiplier": mult,
                                        "salirBreakeven": be,
                                        "usarTSL": tsl,
                                        "filtroHorario": fh,
                                        "horaInicio": horaInicio,
                                        "horaFin": horaFin,
                                        "esperarCierreVela": ecv,
                                    }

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
# 3. SNIPER
# =============================================================================
def calibrate_sniper(
    symbol: str,
    days: int = 90,
    idCuenta: Optional[int] = None,
    horaInicio: str = "07:00",
    horaFin: str = "16:00",
    capital: float = 1000.0,
) -> Dict[str, Any]:
    """
    Calibra SNIPER evaluando todas las temporalidades (5min, 15min, 30min, 1h) y características:
    minConfidence, minRr, usarBreakEven, usarTSL y filtroHorario.
    """
    from backend.services.microSniper import fetchSniperCandlesHistory, runSniperBacktest
    from Sentinel.ml import model as mlModel
    from Sentinel.analysis import technical

    t0 = time.time()
    timeframes = ["5min", "15min", "30min", "1h"]
    confidences = [55.0, 60.0, 65.0, 70.0]
    rrs = [1.2, 1.5, 2.0, 2.5]

    best_pnl: Optional[float] = None
    best_trades = 0
    best_pf = 0.0
    best_cfg: Optional[Dict[str, Any]] = None
    best_metrics: Dict[str, Any] = {}
    tested = 0

    with SessionLocal() as db:
        specs = _get_symbol_trading_specs(db, symbol)

    for tf in timeframes:
        lookback = 30 if tf == "5min" else (60 if tf == "15min" else (90 if tf == "30min" else 120))
        df = fetchSniperCandlesHistory(symbol, timeframe=tf, days=lookback)
        if df is None or df.empty or len(df) < 120:
            continue

        # Precomputar indicadores y probabilidades ML una sola vez por temporalidad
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

        for conf in confidences:
            for rr in rrs:
                for be in (True, False):
                    for tsl in (True, False):
                        for fh in (False, True):
                            tested += 1
                            res = runSniperBacktest(
                                df=df,
                                symbol=symbol,
                                minConfidence=conf,
                                minRr=rr,
                                maxRr=max(2.5, rr + 1.0),
                                initialCapital=capital,
                                usarBreakEven=be,
                                usarTSL=tsl,
                                pipSize=specs["pipSize"],
                                timeframe=tf,
                                precomputedProbas=pre_probas,
                                precomputedDfOp=pre_df,
                                filtroHorario=fh,
                                horaInicio=horaInicio,
                                horaFin=horaFin,
                            )
                            m = res.get("metrics", {})
                            pnl = float(m.get("netProfit", 0.0) or 0.0)
                            tr = int(m.get("totalTrades", 0) or 0)
                            pf = float(m.get("profitFactor", 0.0) or 0.0)
                            if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                                best_pnl, best_trades, best_pf = pnl, tr, pf
                                best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                                best_cfg = {
                                    "temporalidad": tf,
                                    "periodo": lookback,
                                    "minConfidence": conf,
                                    "minRr": rr,
                                    "maxRr": max(2.5, rr + 1.0),
                                    "usarBreakEven": be,
                                    "usarTSL": tsl,
                                    "filtroHorario": fh,
                                    "horaInicio": horaInicio,
                                    "horaFin": horaFin,
                                }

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
# 4. BREAKOUT
# =============================================================================
def calibrate_breakout(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    """
    Calibra BREAKOUT evaluando todas las temporalidades (5min, 15min) y características:
    sesión/horarios, duracionRangoMin, minRr, usarEma200 y usarImpulseMacd.
    """
    from backend.services.microBreakout import fetchBreakoutCandlesHistory, calculateBreakoutRangeAndSignals
    from backend.services.microBreakoutOptimizer import classifyBreakoutAsset

    t0 = time.time()
    timeframes = ["5min", "15min"]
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

    best_pnl: Optional[float] = None
    best_trades = 0
    best_pf = 0.0
    best_cfg: Optional[Dict[str, Any]] = None
    best_metrics: Dict[str, Any] = {}
    tested = 0

    for tf in timeframes:
        df = fetchBreakoutCandlesHistory(symbol, timeframe=tf, days=days, limit=3000)
        if df is None or df.empty or len(df) < 50:
            continue
        top_cores: List[Tuple[float, str, str, str, int, float]] = []
        for ses, h_ini, cutoffs in schedules:
            for h_fin in cutoffs:
                for dur in durations:
                    for rr in rrs:
                        tested += 1
                        res = calculateBreakoutRangeAndSignals(
                            df=df,
                            symbol=symbol,
                            sesion=ses,
                            horaInicio=h_ini,
                            duracionRangoMin=dur,
                            horaFin=h_fin,
                            minRr=rr,
                            usarEma200=True,
                            usarImpulseMacd=True,
                            cuerpoVelaMin=0.60,
                        )
                        m = res.get("metrics", {})
                        pnl = float(m.get("netProfit", 0.0) or 0.0)
                        tr = int(m.get("totalTrades", 0) or 0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        top_cores.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, ses, h_ini, h_fin, dur, rr))
                        if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                            best_pnl, best_trades, best_pf = pnl, tr, pf
                            best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                            best_cfg = {
                                "temporalidad": tf,
                                "periodo": days,
                                "sesion": ses,
                                "horaInicio": h_ini,
                                "duracionRangoMin": dur,
                                "horaFin": h_fin,
                                "minRr": rr,
                                "usarEma200": True,
                                "usarImpulseMacd": True,
                                "cuerpoVelaMin": 0.60,
                            }
        top_cores.sort(key=lambda x: x[0], reverse=True)
        for _, ses, h_ini, h_fin, dur, rr in top_cores[:6]:
            for ema in (True, False):
                for imp in (True, False):
                    if ema and imp:
                        continue
                    tested += 1
                    res = calculateBreakoutRangeAndSignals(
                        df=df,
                        symbol=symbol,
                        sesion=ses,
                        horaInicio=h_ini,
                        duracionRangoMin=dur,
                        horaFin=h_fin,
                        minRr=rr,
                        usarEma200=ema,
                        usarImpulseMacd=imp,
                        cuerpoVelaMin=0.60,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                        best_pnl, best_trades, best_pf = pnl, tr, pf
                        best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                        best_cfg = {
                            "temporalidad": tf,
                            "periodo": days,
                            "sesion": ses,
                            "horaInicio": h_ini,
                            "duracionRangoMin": dur,
                            "horaFin": h_fin,
                            "minRr": rr,
                            "usarEma200": ema,
                            "usarImpulseMacd": imp,
                            "cuerpoVelaMin": 0.60,
                        }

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
# 5. SILVER BULLET
# =============================================================================
def calibrate_silverbullet(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    """
    Calibra SILVER BULLET evaluando todas las temporalidades (5min, 15min) y características:
    ventana, fvgMinPct, minAdx, minRr, usarFiltroHtf y usarBreakEven.
    """
    from backend.services.microSilverBullet import fetchSilverBulletCandlesHistory, calculateSilverBulletAnalysis

    t0 = time.time()
    timeframes = ["5min", "15min"]
    ventanas = ["ALL", "NY_AM", "NY_PM", "NY_OPENING", "LONDON_OPEN"]
    fvg_pcts = [0.00005, 0.0001, 0.00015]
    adx_list = [15.0, 20.0, 25.0]
    rr_list = [1.2, 1.5, 2.0]

    best_pnl: Optional[float] = None
    best_trades = 0
    best_pf = 0.0
    best_cfg: Optional[Dict[str, Any]] = None
    best_metrics: Dict[str, Any] = {}
    tested = 0

    for tf in timeframes:
        df = fetchSilverBulletCandlesHistory(symbol, timeframe=tf, days=days, limit=3500)
        if df is None or df.empty or len(df) < 100:
            continue
        top_cores: List[Tuple[float, str, float, float, float]] = []
        for vent in ventanas:
            for fvg_p in fvg_pcts:
                for adx_v in adx_list:
                    for rr_v in rr_list:
                        tested += 1
                        res = calculateSilverBulletAnalysis(
                            df=df,
                            symbol=symbol,
                            ventana=vent,
                            fvgMinPct=fvg_p,
                            minAdx=adx_v,
                            minRr=rr_v,
                            maxRr=max(3.0, rr_v + 1.0),
                            usarFiltroHtf=False,
                            usarBreakEven=True,
                        )
                        m = res.get("metrics", {})
                        pnl = float(m.get("netProfit", 0.0) or 0.0)
                        tr = int(m.get("totalTrades", 0) or 0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        top_cores.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, vent, fvg_p, adx_v, rr_v))
                        if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                            best_pnl, best_trades, best_pf = pnl, tr, pf
                            best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                            best_cfg = {
                                "temporalidad": tf,
                                "periodo": days,
                                "ventana": vent,
                                "fvgMinPct": fvg_p,
                                "minAdx": adx_v,
                                "minRr": rr_v,
                                "maxRr": max(3.0, rr_v + 1.0),
                                "usarFiltroHtf": False,
                                "usarBreakEven": True,
                            }
        top_cores.sort(key=lambda x: x[0], reverse=True)
        for _, vent, fvg_p, adx_v, rr_v in top_cores[:6]:
            for htf in (False, True):
                for be in (True, False):
                    if (not htf) and be:
                        continue
                    tested += 1
                    res = calculateSilverBulletAnalysis(
                        df=df,
                        symbol=symbol,
                        ventana=vent,
                        fvgMinPct=fvg_p,
                        minAdx=adx_v,
                        minRr=rr_v,
                        maxRr=max(3.0, rr_v + 1.0),
                        usarFiltroHtf=htf,
                        usarBreakEven=be,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                        best_pnl, best_trades, best_pf = pnl, tr, pf
                        best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                        best_cfg = {
                            "temporalidad": tf,
                            "periodo": days,
                            "ventana": vent,
                            "fvgMinPct": fvg_p,
                            "minAdx": adx_v,
                            "minRr": rr_v,
                            "maxRr": max(3.0, rr_v + 1.0),
                            "usarFiltroHtf": htf,
                            "usarBreakEven": be,
                        }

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
# 6. QTREND
# =============================================================================
def calibrate_qtrend(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    """
    Calibra QTREND evaluando todas las temporalidades (5min, 15min, 30min, 1h) y características:
    supertrendPeriod, supertrendMultiplier, qtrendFast/qtrendSlow, minRr, usarFiltroAtr y usarBreakEven.
    """
    from backend.services.microQTrend import fetchQTrendCandlesHistory, calculateQTrendAnalysis

    t0 = time.time()
    timeframes = ["5min", "15min", "30min", "1h"]
    st_periods = [8, 10, 14]
    st_mults = [2.0, 3.0, 3.5]
    ema_pairs = [(7, 21), (11, 26), (11, 30), (14, 30)]
    rr_list = [1.2, 1.5, 2.0, 2.5]

    best_pnl: Optional[float] = None
    best_trades = 0
    best_pf = 0.0
    best_cfg: Optional[Dict[str, Any]] = None
    best_metrics: Dict[str, Any] = {}
    tested = 0

    for tf in timeframes:
        df = fetchQTrendCandlesHistory(symbol, timeframe=tf, days=days, limit=3500)
        if df is None or df.empty or len(df) < 100:
            continue
        top_cores: List[Tuple[float, int, float, int, int, float]] = []
        for st_p in st_periods:
            for st_m in st_mults:
                for q_f, q_s in ema_pairs:
                    for rr_v in rr_list:
                        tested += 1
                        res = calculateQTrendAnalysis(
                            df=df,
                            symbol=symbol,
                            supertrendPeriod=st_p,
                            supertrendMultiplier=st_m,
                            qtrendFast=q_f,
                            qtrendSlow=q_s,
                            minRr=rr_v,
                            maxCrossAge=3,
                            usarFiltroAtr=True,
                            usarBreakEven=True,
                        )
                        m = res.get("metrics", {})
                        pnl = float(m.get("netProfit", 0.0) or 0.0)
                        tr = int(m.get("totalTrades", 0) or 0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        top_cores.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, st_p, st_m, q_f, q_s, rr_v))
                        if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                            best_pnl, best_trades, best_pf = pnl, tr, pf
                            best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                            best_cfg = {
                                "temporalidad": tf,
                                "periodo": days,
                                "supertrendPeriod": st_p,
                                "supertrendMultiplier": st_m,
                                "qtrendFast": q_f,
                                "qtrendSlow": q_s,
                                "minRr": rr_v,
                                "maxCrossAge": 3,
                                "usarFiltroAtr": True,
                                "usarBreakEven": True,
                            }

        top_cores.sort(key=lambda x: x[0], reverse=True)
        for _, st_p, st_m, q_f, q_s, rr_v in top_cores[:5]:
            for f_atr in (True, False):
                for be in (True, False):
                    if f_atr and be:
                        continue
                    tested += 1
                    res = calculateQTrendAnalysis(
                        df=df,
                        symbol=symbol,
                        supertrendPeriod=st_p,
                        supertrendMultiplier=st_m,
                        qtrendFast=q_f,
                        qtrendSlow=q_s,
                        minRr=rr_v,
                        maxCrossAge=3,
                        usarFiltroAtr=f_atr,
                        usarBreakEven=be,
                    )
                    m = res.get("metrics", {})
                    pnl = float(m.get("netProfit", 0.0) or 0.0)
                    tr = int(m.get("totalTrades", 0) or 0)
                    pf = float(m.get("profitFactor", 0.0) or 0.0)
                    if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                        best_pnl, best_trades, best_pf = pnl, tr, pf
                        best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                        best_cfg = {
                            "temporalidad": tf,
                            "periodo": days,
                            "supertrendPeriod": st_p,
                            "supertrendMultiplier": st_m,
                            "qtrendFast": q_f,
                            "qtrendSlow": q_s,
                            "minRr": rr_v,
                            "maxCrossAge": 3,
                            "usarFiltroAtr": f_atr,
                            "usarBreakEven": be,
                        }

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
# 7. ICHIMOKU
# =============================================================================
def calibrate_ichimoku(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None,
    capital: float = 1000.0,
) -> Dict[str, Any]:
    """
    Calibra ICHIMOKU evaluando todas las temporalidades (5min, 15min, 30min, 1h, 4h) y características:
    tenkanPeriod, kijunPeriod, senkouPeriod, minRr, usarFiltroHtf, usarFiltroBb, usarBreakEven y usarTSL.
    """
    from backend.services.microIchimoku import fetchIchimokuCandlesHistory, calculateIchimokuAnalysis

    t0 = time.time()
    timeframes = ["5min", "15min", "30min", "1h", "4h"]
    tenkan_list = [7, 9, 12]
    kijun_list = [22, 26, 30]
    senkou_list = [44, 52, 60]
    rr_list = [1.2, 1.5, 1.8, 2.0, 2.5]

    best_pnl: Optional[float] = None
    best_trades = 0
    best_pf = 0.0
    best_cfg: Optional[Dict[str, Any]] = None
    best_metrics: Dict[str, Any] = {}
    tested = 0

    for tf in timeframes:
        df = fetchIchimokuCandlesHistory(symbol, timeframe=tf, days=days, limit=3500)
        if df is None or df.empty or len(df) < 120:
            continue
        top_cores: List[Tuple[float, int, int, int, float]] = []
        for t_p in tenkan_list:
            for k_p in kijun_list:
                for s_p in senkou_list:
                    for rr_v in rr_list:
                        tested += 1
                        res = calculateIchimokuAnalysis(
                            df=df,
                            symbol=symbol,
                            timeframe=tf,
                            tenkanPeriod=t_p,
                            kijunPeriod=k_p,
                            senkouPeriod=s_p,
                            displacement=26,
                            minRr=rr_v,
                            usarFiltroHtf=True,
                            usarFiltroBb=False,
                            usarBreakEven=True,
                            usarTSL=False,
                        )
                        m = res.get("metrics", {})
                        pnl = float(m.get("netProfit", 0.0) or 0.0)
                        tr = int(m.get("totalTrades", 0) or 0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        top_cores.append((pnl if tr >= MIN_TRADES_QUALITY else pnl - 1e6, t_p, k_p, s_p, rr_v))
                        if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                            best_pnl, best_trades, best_pf = pnl, tr, pf
                            best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                            best_cfg = {
                                "temporalidad": tf,
                                "periodo": days,
                                "tenkanPeriod": t_p,
                                "kijunPeriod": k_p,
                                "senkouPeriod": s_p,
                                "displacement": 26,
                                "minRr": rr_v,
                                "usarFiltroHtf": True,
                                "usarFiltroBb": False,
                                "usarBreakEven": True,
                                "usarTSL": False,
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
                                df=df,
                                symbol=symbol,
                                timeframe=tf,
                                tenkanPeriod=t_p,
                                kijunPeriod=k_p,
                                senkouPeriod=s_p,
                                displacement=26,
                                minRr=rr_v,
                                usarFiltroHtf=htf,
                                usarFiltroBb=bb,
                                usarBreakEven=be,
                                usarTSL=tsl,
                            )
                            m = res.get("metrics", {})
                            pnl = float(m.get("netProfit", 0.0) or 0.0)
                            tr = int(m.get("totalTrades", 0) or 0)
                            pf = float(m.get("profitFactor", 0.0) or 0.0)
                            if _is_better_candidate(pnl, tr, pf, best_pnl, best_trades, best_pf):
                                best_pnl, best_trades, best_pf = pnl, tr, pf
                                best_metrics = _extract_metrics_summary(m, initial_capital=capital)
                                best_cfg = {
                                    "temporalidad": tf,
                                    "periodo": days,
                                    "tenkanPeriod": t_p,
                                    "kijunPeriod": k_p,
                                    "senkouPeriod": s_p,
                                    "displacement": 26,
                                    "minRr": rr_v,
                                    "usarFiltroHtf": htf,
                                    "usarFiltroBb": bb,
                                    "usarBreakEven": be,
                                    "usarTSL": tsl,
                                }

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
    return {"status": "ERROR", "message": f"Estrategia no soportada: {strategy}"}


def run_saturday_calibration_for_strategy(strategy_key: str) -> Dict[str, Any]:
    """
    Proceso sabatino unificado: recorre todas las emisoras/pares de una estrategia
    y las calibra con exactamente la misma función `calibrate_strategy(...)` que
    usa el botón independiente de Sección 2.
    - Actualiza `symbolstrategyconfig` con el óptimo global por emisora.
    - Actualiza cada configuración en `user_*` que NO tenga posiciones abiertas (`status='OPEN'`).
    """
    import json

    s_raw = (strategy_key or "").strip().upper().replace("MICRO", "").replace(" ", "").replace("_", "")
    alias_map = {
        "RATIO": "RATIO", "RATIOS": "RATIO",
        "CART": "RIDER", "RIDER": "RIDER",
        "SNIPER": "SNIPER",
        "BREAKOUT": "BREAKOUT",
        "SILVERBULLET": "SILVERBULLET", "SB": "SILVERBULLET",
        "QTREND": "QTREND", "QT": "QTREND",
        "ICHIMOKU": "ICHIMOKU", "ICHI": "ICHIMOKU",
    }
    strat = alias_map.get(s_raw, s_raw)
    t0 = time.time()
    calibrated_count = 0
    updated_rows = 0
    skipped_open = 0

    with SessionLocal() as db:
        if strat == "RATIO":
            rows = db.execute(text("""
                SELECT id, idCuenta, numerador, denominador, periodo, EMARapida, EMALenta
                FROM user_ratios
                WHERE (borrado = 0 OR borrado IS NULL)
            """)).mappings().all()
            unique_pairs = {}
            for r in rows:
                key = (r["numerador"], r["denominador"])
                unique_pairs.setdefault(key, []).append(r)

            for (pA, pB), recs in unique_pairs.items():
                res = calibrate_ratio(pairA=pA, pairB=pB, days=180)
                if res.get("status") != "success":
                    continue
                calibrated_count += 1
                best = res["bestParams"]
                for r in recs:
                    open_cnt = db.execute(text("""
                        SELECT COUNT(*) FROM trades
                        WHERE idCuenta = :idc AND status = 'OPEN'
                          AND TRIM(REPLACE(COALESCE(setup, ''), ' Cobertura', '')) IN (:ab, :ba)
                    """), {"idc": r["idCuenta"], "ab": f"{pA} - {pB}", "ba": f"{pB} - {pA}"}).scalar() or 0
                    if int(open_cnt) > 0:
                        skipped_open += 1
                        continue
                    db.execute(text("""
                        UPDATE user_ratios
                        SET Temporalidad = :tf, tipoEntrada = :te, tipoCierre = :tc,
                            cierreDivergencia = :cd, umbralDiferencia = :ud,
                            salirBreakeven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "te": best["tipoEntrada"], "tc": best["tipoCierre"],
                        "cd": 1 if best["tipoCierre"] == "Reactivo" else 0,
                        "ud": float(best.get("umbralDiferencia", 0.20)),
                        "be": 1 if best.get("salirBreakeven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0,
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
        }.get(strat)
        if not tbl_info:
            return {"strategy": strat, "calibrated": 0, "updated": 0, "skippedOpen": 0}

        tbl, ssc_strat, trade_like = tbl_info
        rows = db.execute(text(f"SELECT * FROM {tbl} WHERE (borrado = 0 OR borrado IS NULL)")).mappings().all()
        by_sym: Dict[str, List[Dict[str, Any]]] = {}
        for r in rows:
            by_sym.setdefault(r["symbol"], []).append(dict(r))

        for sym, recs in by_sym.items():
            res = calibrate_strategy(strat, symbol=sym)
            if res.get("status") != "success":
                continue
            calibrated_count += 1
            best = res["bestParams"]
            m = res.get("metrics") or {}

            # Persistir óptimo en symbolstrategyconfig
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

            # Actualizar cada cuenta que NO tenga trades abiertos en esa emisora/estrategia
            clean = sym.replace("/", "").replace("_", "").upper()
            for r in recs:
                open_cnt = db.execute(text("""
                    SELECT COUNT(*) FROM trades
                    WHERE idCuenta = :idc AND status = 'OPEN'
                      AND (UPPER(strategy) LIKE :tl OR UPPER(strategy) = :st)
                      AND (symbol = :sym OR setup = :sym OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :cs)
                """), {"idc": r["idCuenta"], "tl": trade_like, "st": strat, "sym": sym, "cs": clean}).scalar() or 0
                if int(open_cnt) > 0:
                    skipped_open += 1
                    continue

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
                            usarImpulseMacd = :imp, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "ses": best["sesion"], "hi": best["horaInicio"], "dur": int(best["duracionRangoMin"]),
                        "hf": best["horaFin"], "rr": float(best["minRr"]),
                        "ema": 1 if best.get("usarEma200") else 0, "imp": 1 if best.get("usarImpulseMacd") else 0,
                        "rid": r["id"],
                    })
                elif strat == "SILVERBULLET":
                    db.execute(text("""
                        UPDATE userSILVERBULLET SET Temporalidad = :tf, periodo = :per, ventana = :vent,
                            fvgMinPct = :fvg, minAdx = :adx, minRr = :rr, maxRr = :mrr,
                            usarFiltroHtf = :htf, usarBreakEven = :be, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "vent": best["ventana"], "fvg": float(best["fvgMinPct"]), "adx": float(best["minAdx"]),
                        "rr": float(best["minRr"]), "mrr": float(best["maxRr"]),
                        "htf": 1 if best.get("usarFiltroHtf") else 0, "be": 1 if best.get("usarBreakEven") else 0,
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
                updated_rows += 1
        db.commit()

    logger.info(f"🏆 [SaturdayCalib] {strat}: {calibrated_count} emisoras calibradas | {updated_rows} registros actualizados | {skipped_open} omitidos por trade abierto ({time.time()-t0:.1f}s)")
    return {"strategy": strat, "calibrated": calibrated_count, "updated": updated_rows, "skippedOpen": skipped_open, "elapsedSec": round(time.time() - t0, 2)}
