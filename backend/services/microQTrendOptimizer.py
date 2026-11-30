"""
Microservicio Autónomo de Optimización y Recomendación QTREND (microQTrendOptimizer.py)
Evalúa combinaciones de supertrendPeriod, supertrendMultiplier, qtrendFast, qtrendSlow y minRr
en 15min para cada emisora del universo líquido y persiste la calibración óptima en
symbolstrategyconfig (strategy = 'QTrend').
"""

import os
import sys
import json
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Dict, Any, Optional

from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from backend.services.microQTrend import (
    fetchQTrendCandlesHistory,
    calculateQTrendAnalysis
)
from backend.services.microBreakoutOptimizer import CANDIDATE_UNIVERSE

logger = logging.getLogger("microQTrendOptimizer")


def _calculateQtScore(metrics: Dict[str, Any]) -> float:
    trades = int(metrics.get("totalTrades", 0) or 0)
    if trades < 3:
        return -100.0
    wr = float(metrics.get("winRate", 0.0) or 0.0) / 100.0
    pf = min(float(metrics.get("profitFactor", 0.0) or 0.0), 10.0)
    netPnl = float(metrics.get("netProfit", 0.0) or 0.0)
    dd = float(metrics.get("maxDrawdownPct", 0.0) or 0.0)
    ddPen = max(0.0, (dd - 15.0) * 3.0)
    score = (wr * 40.0) + (pf * 20.0) + (min(netPnl, 500.0) * 0.1) - ddPen
    if trades >= 8:
        score += 8.0
    return round(score, 2)


def optimizeQTrendForSymbol(
    symbol: str,
    timeframe: str = "15min",
    days: int = 60,
    idCuenta: Optional[int] = None
) -> Dict[str, Any]:
    df = fetchQTrendCandlesHistory(symbol, timeframe=timeframe, days=days, limit=3500)
    if df.empty or len(df) < 100:
        return {
            "symbol": symbol,
            "status": "ERROR",
            "message": f"Datos insuficientes para optimizar {symbol}",
            "optimal": None,
            "recommendation": "NO RECOMENDADA",
            "metrics": {}
        }

    stPeriods = [8, 10, 14]
    stMults = [2.0, 3.0, 3.5]
    emaPairs = [(7, 21), (11, 26), (11, 30), (14, 30)]
    rrList = [1.2, 1.5, 2.0, 2.5]

    bestScore = -999.0
    bestCfg: Optional[Dict[str, Any]] = None
    bestMetrics: Dict[str, Any] = {}

    for stP in stPeriods:
        for stM in stMults:
            for qF, qS in emaPairs:
                for rrV in rrList:
                    res = calculateQTrendAnalysis(
                        df=df,
                        symbol=symbol,
                        supertrendPeriod=stP,
                        supertrendMultiplier=stM,
                        qtrendFast=qF,
                        qtrendSlow=qS,
                        minRr=rrV,
                        maxCrossAge=3,
                        usarFiltroAtr=True,
                        usarBreakEven=True
                    )
                    m = res.get("metrics", {})
                    sc = _calculateQtScore(m)
                    if sc > bestScore:
                        bestScore = sc
                        bestMetrics = m
                        bestCfg = {
                            "supertrendPeriod": stP,
                            "supertrendMultiplier": stM,
                            "qtrendFast": qF,
                            "qtrendSlow": qS,
                            "minRr": rrV,
                            "maxCrossAge": 3,
                            "usarFiltroAtr": True
                        }

    if not bestCfg:
        bestCfg = {
            "supertrendPeriod": 10, "supertrendMultiplier": 3.0,
            "qtrendFast": 11, "qtrendSlow": 26, "minRr": 1.5, "maxCrossAge": 3, "usarFiltroAtr": True
        }
        bestMetrics = {"totalTrades": 0, "winRate": 0.0, "profitFactor": 0.0, "netProfit": 0.0, "maxDrawdownPct": 0.0}

    wr = float(bestMetrics.get("winRate", 0.0) or 0.0)
    pf = float(bestMetrics.get("profitFactor", 0.0) or 0.0)
    pnl = float(bestMetrics.get("netProfit", 0.0) or 0.0)
    tr = int(bestMetrics.get("totalTrades", 0) or 0)

    if tr >= 4 and pf >= 1.30 and wr >= 42.0 and pnl > 0:
        rec = "RECOMENDADA"
    elif tr >= 3 and pf >= 1.00 and pnl >= 0:
        rec = "NEUTRAL"
    else:
        rec = "NO RECOMENDADA"

    db = SessionLocal()
    try:
        paramsPayload = {
            **bestCfg,
            "min_rr": bestCfg["minRr"],
            "tpParam": bestCfg["minRr"],
            "recommendation": rec,
            "winRate": wr,
            "profitFactor": pf,
            "netProfit": pnl,
            "totalTrades": tr,
            "score": bestScore
        }
        existing = db.execute(text("""
            SELECT COUNT(*) FROM symbolstrategyconfig
            WHERE strategy = 'QTrend' AND symbol = :sym
        """), {"sym": symbol}).scalar()
        if existing:
            db.execute(text("""
                UPDATE symbolstrategyconfig
                SET enabled = :en, parametersJson = :pj, updatedAt = NOW()
                WHERE strategy = 'QTrend' AND symbol = :sym
            """), {"en": 1 if rec == "RECOMENDADA" else 0, "pj": json.dumps(paramsPayload), "sym": symbol})
        else:
            db.execute(text("""
                INSERT INTO symbolstrategyconfig (strategy, symbol, enabled, parametersJson, updatedAt)
                VALUES ('QTrend', :sym, :en, :pj, NOW())
            """), {"sym": symbol, "en": 1 if rec == "RECOMENDADA" else 0, "pj": json.dumps(paramsPayload)})
        db.commit()
    except Exception as eDb:
        logger.warning(f"No se pudo guardar config QTrend para {symbol}: {eDb}")
        db.rollback()
    finally:
        db.close()

    return {
        "status": "success",
        "symbol": symbol,
        "recommendation": rec,
        "score": bestScore,
        "optimal": bestCfg,
        "metrics": bestMetrics
    }


def optimizeAllQTrend(timeframe: str = "15min", days: int = 60, idCuenta: Optional[int] = None) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = {pool.submit(optimizeQTrendForSymbol, sym, timeframe, days, idCuenta): sym for sym in CANDIDATE_UNIVERSE}
        for fut in as_completed(futs):
            try:
                res = fut.result(timeout=60)
                if res and res.get("status") == "success":
                    m = res.get("metrics", {})
                    opt = res.get("optimal", {})
                    results.append({
                        "symbol": res["symbol"],
                        "recommendation": res["recommendation"],
                        "recomendada": res["recommendation"] == "RECOMENDADA",
                        "supertrendPeriod": opt.get("supertrendPeriod", 10),
                        "supertrendMultiplier": opt.get("supertrendMultiplier", 3.0),
                        "qtrendFast": opt.get("qtrendFast", 11),
                        "qtrendSlow": opt.get("qtrendSlow", 26),
                        "minRr": opt.get("minRr", 1.5),
                        "winRate": m.get("winRate", 0.0),
                        "profitFactor": m.get("profitFactor", 0.0),
                        "netProfit": m.get("netProfit", 0.0),
                        "maxDrawdownPct": m.get("maxDrawdownPct", 0.0),
                        "totalTrades": m.get("totalTrades", 0),
                        "score": res.get("score", 0.0)
                    })
            except Exception as e:
                logger.warning(f"Error optimizando {futs[fut]} en QTrend: {e}")

    results.sort(key=lambda r: (1 if r["recomendada"] else 0, r.get("score", -999)), reverse=True)
    return results
