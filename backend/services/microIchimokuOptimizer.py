"""
Microservicio Autónomo de Optimización y Recomendación ICHIMOKU (microIchimokuOptimizer.py)
Evalúa combinaciones de tenkanPeriod, kijunPeriod, senkouPeriod y minRr en 15min
para cada emisora del universo líquido y persiste la calibración óptima en
symbolstrategyconfig (strategy = 'Ichimoku').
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
from backend.services.microIchimoku import (
    fetchIchimokuCandlesHistory,
    calculateIchimokuAnalysis
)
from backend.services.microBreakoutOptimizer import CANDIDATE_UNIVERSE

logger = logging.getLogger("microIchimokuOptimizer")


def _calculateIchiScore(metrics: Dict[str, Any]) -> float:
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


def optimizeIchimokuForSymbol(
    symbol: str,
    timeframe: str = "15min",
    days: int = 60,
    idCuenta: Optional[int] = None
) -> Dict[str, Any]:
    df = fetchIchimokuCandlesHistory(symbol, timeframe=timeframe, days=days, limit=3500)
    if df.empty or len(df) < 120:
        return {
            "symbol": symbol,
            "status": "ERROR",
            "message": f"Datos insuficientes para optimizar {symbol}",
            "optimal": None,
            "recommendation": "NO RECOMENDADA",
            "metrics": {}
        }

    tenkanList = [7, 9, 12]
    kijunList = [22, 26, 30]
    senkouList = [44, 52, 60]
    rrList = [1.2, 1.5, 1.8, 2.0, 2.5]

    bestScore = -999.0
    bestCfg: Optional[Dict[str, Any]] = None
    bestMetrics: Dict[str, Any] = {}

    for tP in tenkanList:
        for kP in kijunList:
            for sP in senkouList:
                for rrV in rrList:
                    res = calculateIchimokuAnalysis(
                        df=df,
                        symbol=symbol,
                        timeframe=timeframe,
                        tenkanPeriod=tP,
                        kijunPeriod=kP,
                        senkouPeriod=sP,
                        displacement=26,
                        minRr=rrV,
                        usarFiltroHtf=True,
                        usarFiltroBb=False,
                        usarBreakEven=True,
                        usarTSL=False
                    )
                    m = res.get("metrics", {})
                    sc = _calculateIchiScore(m)
                    if sc > bestScore:
                        bestScore = sc
                        bestMetrics = m
                        bestCfg = {
                            "tenkanPeriod": tP,
                            "kijunPeriod": kP,
                            "senkouPeriod": sP,
                            "displacement": 26,
                            "minRr": rrV,
                            "usarFiltroHtf": True,
                            "usarFiltroBb": False
                        }

    if not bestCfg:
        bestCfg = {
            "tenkanPeriod": 9, "kijunPeriod": 26, "senkouPeriod": 52,
            "displacement": 26, "minRr": 1.5, "usarFiltroHtf": True, "usarFiltroBb": False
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
            "tenkan": bestCfg["tenkanPeriod"],
            "kijun": bestCfg["kijunPeriod"],
            "senkou": bestCfg["senkouPeriod"],
            "min_rr": bestCfg["minRr"],
            "recommendation": rec,
            "winRate": wr,
            "profitFactor": pf,
            "netProfit": pnl,
            "totalTrades": tr,
            "score": bestScore
        }
        existing = db.execute(text("""
            SELECT COUNT(*) FROM symbolstrategyconfig
            WHERE strategy = 'Ichimoku' AND symbol = :sym
        """), {"sym": symbol}).scalar()
        if existing:
            db.execute(text("""
                UPDATE symbolstrategyconfig
                SET enabled = :en, parametersJson = :pj, updatedAt = NOW()
                WHERE strategy = 'Ichimoku' AND symbol = :sym
            """), {"en": 1 if rec == "RECOMENDADA" else 0, "pj": json.dumps(paramsPayload), "sym": symbol})
        else:
            db.execute(text("""
                INSERT INTO symbolstrategyconfig (strategy, symbol, enabled, parametersJson, updatedAt)
                VALUES ('Ichimoku', :sym, :en, :pj, NOW())
            """), {"sym": symbol, "en": 1 if rec == "RECOMENDADA" else 0, "pj": json.dumps(paramsPayload)})
        db.commit()
    except Exception as eDb:
        logger.warning(f"No se pudo guardar config Ichimoku para {symbol}: {eDb}")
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


def optimizeAllIchimoku(timeframe: str = "15min", days: int = 60, idCuenta: Optional[int] = None) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = {pool.submit(optimizeIchimokuForSymbol, sym, timeframe, days, idCuenta): sym for sym in CANDIDATE_UNIVERSE}
        for fut in as_completed(futs):
            try:
                res = fut.result(timeout=90)
                if res and res.get("status") == "success":
                    m = res.get("metrics", {})
                    opt = res.get("optimal", {})
                    results.append({
                        "symbol": res["symbol"],
                        "recommendation": res["recommendation"],
                        "recomendada": res["recommendation"] == "RECOMENDADA",
                        "tenkanPeriod": opt.get("tenkanPeriod", 9),
                        "kijunPeriod": opt.get("kijunPeriod", 26),
                        "senkouPeriod": opt.get("senkouPeriod", 52),
                        "minRr": opt.get("minRr", 1.5),
                        "winRate": m.get("winRate", 0.0),
                        "profitFactor": m.get("profitFactor", 0.0),
                        "netProfit": m.get("netProfit", 0.0),
                        "maxDrawdownPct": m.get("maxDrawdownPct", 0.0),
                        "totalTrades": m.get("totalTrades", 0),
                        "score": res.get("score", 0.0)
                    })
            except Exception as e:
                logger.warning(f"Error optimizando {futs[fut]} en Ichimoku: {e}")

    results.sort(key=lambda r: (1 if r["recomendada"] else 0, r.get("score", -999)), reverse=True)
    return results
