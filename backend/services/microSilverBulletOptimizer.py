"""
Microservicio Autónomo de Optimización y Recomendación SILVER BULLET (microSilverBulletOptimizer.py)
Evalúa combinaciones de ventana ICT (ALL, LONDON_OPEN, NY_OPENING, NY_AM, NY_PM),
fvgMinPct, minAdx y minRr para cada emisora del universo líquido y persiste la calibración
óptima en symbolstrategyconfig (strategy = 'SilverBullet').
"""

import os
import sys
import json
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import List, Dict, Any, Optional

from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from backend.services.microSilverBullet import (
    fetchSilverBulletCandlesHistory,
    calculateSilverBulletAnalysis
)
from backend.services.microBreakoutOptimizer import CANDIDATE_UNIVERSE

logger = logging.getLogger("microSilverBulletOptimizer")


def _calculateSbScore(metrics: Dict[str, Any]) -> float:
    trades = int(metrics.get("totalTrades", 0) or 0)
    if trades < 2:
        return -100.0
    wr = float(metrics.get("winRate", 0.0) or 0.0) / 100.0
    pf = min(float(metrics.get("profitFactor", 0.0) or 0.0), 10.0)
    netPnl = float(metrics.get("netProfit", 0.0) or 0.0)
    dd = float(metrics.get("maxDrawdownPct", 0.0) or 0.0)
    ddPen = max(0.0, (dd - 15.0) * 3.0)
    score = (wr * 40.0) + (pf * 20.0) + (min(netPnl, 500.0) * 0.1) - ddPen
    if trades >= 6:
        score += 8.0
    return round(score, 2)


def optimizeSilverBulletForSymbol(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None
) -> Dict[str, Any]:
    df = fetchSilverBulletCandlesHistory(symbol, timeframe="5min", days=days, limit=3500)
    if df.empty or len(df) < 100:
        return {
            "symbol": symbol,
            "status": "ERROR",
            "message": f"Datos insuficientes para optimizar {symbol}",
            "optimal": None,
            "recommendation": "NO RECOMENDADA",
            "metrics": {}
        }

    ventanas = ["ALL", "NY_AM", "NY_PM", "NY_OPENING", "LONDON_OPEN"]
    fvgPcts = [0.00005, 0.0001, 0.00015]
    adxList = [15.0, 20.0, 25.0]
    rrList = [1.2, 1.5, 2.0]

    bestScore = -999.0
    bestCfg: Optional[Dict[str, Any]] = None
    bestMetrics: Dict[str, Any] = {}

    for vent in ventanas:
        for fvgP in fvgPcts:
            for adxV in adxList:
                for rrV in rrList:
                    res = calculateSilverBulletAnalysis(
                        df=df,
                        symbol=symbol,
                        ventana=vent,
                        fvgMinPct=fvgP,
                        minAdx=adxV,
                        minRr=rrV,
                        maxRr=max(3.0, rrV + 1.0),
                        usarFiltroHtf=False,
                        usarBreakEven=True
                    )
                    m = res.get("metrics", {})
                    sc = _calculateSbScore(m)
                    if sc > bestScore:
                        bestScore = sc
                        bestMetrics = m
                        bestCfg = {
                            "ventana": vent,
                            "fvgMinPct": fvgP,
                            "minAdx": adxV,
                            "minRr": rrV,
                            "usarFiltroHtf": False
                        }

    if not bestCfg:
        bestCfg = {"ventana": "ALL", "fvgMinPct": 0.0001, "minAdx": 15.0, "minRr": 1.5, "usarFiltroHtf": False}
        bestMetrics = {"totalTrades": 0, "winRate": 0.0, "profitFactor": 0.0, "netProfit": 0.0, "maxDrawdownPct": 0.0}

    wr = float(bestMetrics.get("winRate", 0.0) or 0.0)
    pf = float(bestMetrics.get("profitFactor", 0.0) or 0.0)
    pnl = float(bestMetrics.get("netProfit", 0.0) or 0.0)
    tr = int(bestMetrics.get("totalTrades", 0) or 0)

    if tr >= 3 and pf >= 1.30 and wr >= 45.0 and pnl > 0:
        rec = "RECOMENDADA"
    elif tr >= 2 and pf >= 1.00 and pnl >= 0:
        rec = "NEUTRAL"
    else:
        rec = "NO RECOMENDADA"

    # Persistir en symbolstrategyconfig (strategy = 'SilverBullet')
    db = SessionLocal()
    try:
        paramsPayload = {
            **bestCfg,
            "recommendation": rec,
            "winRate": wr,
            "profitFactor": pf,
            "netProfit": pnl,
            "totalTrades": tr,
            "score": bestScore
        }
        existing = db.execute(text("""
            SELECT COUNT(*) FROM symbolstrategyconfig
            WHERE strategy = 'SilverBullet' AND symbol = :sym
        """), {"sym": symbol}).scalar()
        if existing:
            db.execute(text("""
                UPDATE symbolstrategyconfig
                SET enabled = :en, parametersJson = :pj, updatedAt = NOW()
                WHERE strategy = 'SilverBullet' AND symbol = :sym
            """), {"en": 1 if rec == "RECOMENDADA" else 0, "pj": json.dumps(paramsPayload), "sym": symbol})
        else:
            db.execute(text("""
                INSERT INTO symbolstrategyconfig (strategy, symbol, enabled, parametersJson, updatedAt)
                VALUES ('SilverBullet', :sym, :en, :pj, NOW())
            """), {"sym": symbol, "en": 1 if rec == "RECOMENDADA" else 0, "pj": json.dumps(paramsPayload)})
        db.commit()
    except Exception as eDb:
        logger.warning(f"No se pudo guardar config SilverBullet para {symbol}: {eDb}")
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


def optimizeAllSilverBullet(days: int = 60, idCuenta: Optional[int] = None) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = {pool.submit(optimizeSilverBulletForSymbol, sym, days, idCuenta): sym for sym in CANDIDATE_UNIVERSE}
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
                        "ventana": opt.get("ventana", "ALL"),
                        "fvgMinPct": opt.get("fvgMinPct", 0.0001),
                        "minAdx": opt.get("minAdx", 15.0),
                        "minRr": opt.get("minRr", 1.5),
                        "usarFiltroHtf": opt.get("usarFiltroHtf", False),
                        "winRate": m.get("winRate", 0.0),
                        "profitFactor": m.get("profitFactor", 0.0),
                        "netProfit": m.get("netProfit", 0.0),
                        "maxDrawdownPct": m.get("maxDrawdownPct", 0.0),
                        "totalTrades": m.get("totalTrades", 0),
                        "score": res.get("score", 0.0)
                    })
            except Exception as e:
                logger.warning(f"Error optimizando {futs[fut]} en SilverBullet: {e}")

    results.sort(key=lambda r: (1 if r["recomendada"] else 0, r.get("score", -999)), reverse=True)
    return results
