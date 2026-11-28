"""
Microservicio Autónomo de Optimización y Recomendación de BREAKOUT (microBreakoutOptimizer.py)
Estrategia: BREAKOUT (Ruptura de Rango Apertura NY / Londres)

Objetivo:
  Analizar el comportamiento histórico de las emisoras bajo la estrategia BREAKOUT y determinar:
    1. En qué emisoras funciona con mayor consistencia (Recomendación: RECOMENDADA, NEUTRAL, NO RECOMENDADA).
    2. La mejor sesión para cada par (NY vs. LONDRES).
    3. La mejor duración de formación de rango (15 min vs. 30 min).
    4. El horario límite óptimo después del cual ya no conviene entrar (horaFin / cutoffTime).
    5. La relación Riesgo:Beneficio óptima (minRr: 1.0, 1.2, 1.5, 2.0).

Persistencia:
  - Guarda en symbolstrategyconfig la calibración óptima con strategy = 'BreakoutNY'.
  - Si se proporciona idCuenta / idUsuario, actualiza o propone la configuración en userBREAKOUT.
"""

import os
import sys
import time
import json
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional, Tuple

import numpy as np
import pandas as pd
from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from backend.services.microBreakout import (
    fetchBreakoutCandlesHistory,
    calculateBreakoutRangeAndSignals,
    getAdaptiveConfigForBreakout
)

logger = logging.getLogger("microBreakoutOptimizer")

# ==============================================================================
# UNIVERSO ÓPTIMO PARA BREAKOUT (Opening Range Breakout + Order Block 5m)
# Enfocado en activos con alta liquidez intradía, apertura institucional marcada
# y spreads competitivos. Excluye pares exóticos (MXN/SGD), soft commodities
# (COFFEE/CORN) y acciones BMV ilíquidas en 5min.
# ==============================================================================
BREAKOUT_INDICES_USA = ["NAS100", "US30", "SPX500", "SPY"]
BREAKOUT_METALES_ENERGIA = ["XAU/USD", "XAG/USD", "XTI/USD", "XBR/USD"]
BREAKOUT_FOREX_MAJORS = [
    "GBP/USD", "GBP/JPY", "EUR/USD", "EUR/JPY",
    "USD/JPY", "USD/CAD", "AUD/USD", "EUR/GBP"
]
BREAKOUT_ACCIONES_USA = ["APPLE", "QCOMM", "EWW", "NVIDIA", "GOOGLE", "AMAZON", "TESLA", "MSFT", "AMD"]
BREAKOUT_CRIPTO = ["BTC/USD", "Ethereum"]

CANDIDATE_UNIVERSE = (
    BREAKOUT_INDICES_USA
    + BREAKOUT_METALES_ENERGIA
    + BREAKOUT_FOREX_MAJORS
    + BREAKOUT_ACCIONES_USA
    + BREAKOUT_CRIPTO
)

EXCLUDED_TOKENS = (
    "MXN", "SGD", "COFFEE", "CORN", "AUDNZD", "EURCHF",
    "AC", "ALSEA", "ASUR", "BBAJIO", "BIMBO", "CEMEX", "CUERVO",
    "FEMSA", "GAP", "GCC", "GFNORTE", "GMEXICO", "GRUMA", "KIMBER",
    "KOF", "LIVEPOL", "MEGACABLE", "OMA", "ORBIA", "PENOLES", "PINFRA",
    "TLEVISA", "VESTA", "VOLAR", "WALMEX", "AMX"
)


def classifyBreakoutAsset(symbol: str) -> str:
    """Clasifica una emisora por clase de activo para asignar horarios de apertura reales."""
    clean = (symbol or "").replace("/", "").strip().upper()
    if clean in {"NAS100", "US30", "SPX500", "SPY", "APPLE", "QCOMM", "EWW", "NVIDIA", "GOOGLE", "AMAZON", "TESLA", "MSFT", "AMD"}:
        return "US_EQUITY_INDEX"
    if any(k in clean for k in ["XAU", "XAG", "XTI", "XBR"]):
        return "METAL_ENERGY"
    if any(k in clean for k in ["BTC", "ETH"]):
        return "CRYPTO"
    return "FOREX"


def isEligibleForBreakoutUniverse(symbol: str) -> bool:
    """Filtra emisoras aptas para BREAKOUT intradía en 5m."""
    clean = (symbol or "").replace("/", "").strip().upper()
    if not clean:
        return False
    if clean in {s.replace("/", "").upper() for s in CANDIDATE_UNIVERSE}:
        return True
    for bad in EXCLUDED_TOKENS:
        if clean == bad or (len(bad) == 3 and bad in clean and bad in ("MXN", "SGD")):
            return False
    return False


def calculateBreakoutScore(metrics: Dict[str, Any]) -> float:
    """
    Función de aptitud multiobjetivo para BREAKOUT:
    Premia:
      - Tasa de acierto (Win Rate)
      - Profit Factor
      - Ganancia neta (Net Profit en pips / dólares)
    Penaliza:
      - Drawdown elevado (> 15%)
      - Muestras muy pequeñas de trades (< 5)
    """
    trades = metrics.get("totalTrades", 0)
    if trades < 3:
        return -100.0

    wr = metrics.get("winRate", 0.0) / 100.0
    pf = min(metrics.get("profitFactor", 0.0), 10.0)
    netPnl = metrics.get("netProfit", 0.0)
    dd = metrics.get("maxDrawdownPct", 0.0)

    # Penalización por drawdown excesivo
    ddPenalty = 0.0
    if dd > 25.0:
        ddPenalty = (dd - 25.0) * 8.0
    elif dd > 15.0:
        ddPenalty = (dd - 15.0) * 3.0

    score = (wr * 40.0) + (pf * 20.0) + (min(netPnl, 500.0) * 0.1) - ddPenalty

    # Bonificación por consistencia si tiene más de 8 operaciones
    if trades >= 8:
        score += 10.0

    return round(score, 2)


def optimizeBreakoutForSymbol(
    symbol: str,
    days: int = 60,
    idCuenta: Optional[int] = None
) -> Dict[str, Any]:
    """
    Realiza una búsqueda en cuadrícula (Grid Search) sobre el par evaluando
    sesiones, duraciones de rango, horarios límites y multiplicadores R:R.
    """
    df = fetchBreakoutCandlesHistory(symbol, timeframe="5min", days=days, limit=3000)
    if df.empty or len(df) < 50:
        return {
            "symbol": symbol,
            "status": "ERROR",
            "message": f"Datos insuficientes para optimizar {symbol}",
            "optimal": None,
            "recommendation": "NO RECOMENDADA"
        }

    # Espacio de búsqueda optimizado por clase de activo (horarios nativos reales)
    assetClass = classifyBreakoutAsset(symbol)
    candidateDurations = [15, 30]
    candidateRrs = [1.0, 1.2, 1.5, 2.0]
    candidateEma = [True, False]

    if assetClass == "US_EQUITY_INDEX":
        # Índices y acciones USA: campana real 09:30 NY
        sessionSchedules = [
            ("NY", "09:30", ["11:30", "12:00", "13:00"]),
        ]
    elif assetClass == "METAL_ENERGY":
        # Metales y Petróleo: apertura Londres 08:00 LDN y NY 08:30 / 09:30 NY
        sessionSchedules = [
            ("NY", "08:30", ["11:00", "12:00"]),
            ("NY", "09:30", ["11:30", "12:00"]),
            ("LONDRES", "08:00", ["10:30", "11:30"]),
        ]
    elif assetClass == "CRYPTO":
        # Cripto: flujo ETF Wall Street 09:30 NY y apertura Londres 08:00 LDN
        sessionSchedules = [
            ("NY", "09:30", ["11:30", "12:30"]),
            ("LONDRES", "08:00", ["10:30", "11:30"]),
        ]
    else:
        # Forex Majors y cruces líquidos: apertura Londres 08:00 LDN y traslape NY 08:00 / 08:30 NY
        sessionSchedules = [
            ("LONDRES", "08:00", ["10:30", "11:30", "12:00"]),
            ("NY", "08:00", ["10:30", "11:30"]),
            ("NY", "08:30", ["11:00", "12:00"]),
        ]

    bestScore = -999.0
    bestConfig: Optional[Dict[str, Any]] = None
    bestMetrics: Optional[Dict[str, Any]] = None

    for ses, hIni, cutoffs in sessionSchedules:
        for hFin in cutoffs:
            for dur in candidateDurations:
                for rr in candidateRrs:
                    for ema in candidateEma:
                        res = calculateBreakoutRangeAndSignals(
                            df=df,
                            symbol=symbol,
                            sesion=ses,
                            horaInicio=hIni,
                            duracionRangoMin=dur,
                            horaFin=hFin,
                            minRr=rr,
                            usarEma200=ema,
                            usarImpulseMacd=True,
                            cuerpoVelaMin=0.60
                        )
                        metrics = res.get("metrics", {})
                        score = calculateBreakoutScore(metrics)

                        if score > bestScore:
                            bestScore = score
                            bestMetrics = metrics
                            bestConfig = {
                                "sesion": ses,
                                "horaInicio": hIni,
                                "duracionRangoMin": dur,
                                "horaFin": hFin,
                                "minRr": rr,
                                "usarEma200": ema,
                                "usarImpulseMacd": True,
                                "cuerpoVelaMin": 0.60,
                                "score": score
                            }

    if not bestConfig or not bestMetrics:
        bestConfig = {
            "sesion": "NY",
            "horaInicio": "09:30",
            "duracionRangoMin": 15,
            "horaFin": "12:00",
            "minRr": 1.0,
            "usarEma200": True,
            "usarImpulseMacd": True,
            "cuerpoVelaMin": 0.60,
            "score": 0.0
        }
        bestMetrics = {
            "winRate": 0.0,
            "profitFactor": 0.0,
            "totalTrades": 0,
            "netProfit": 0.0,
            "maxDrawdownPct": 0.0
        }

    # Determinar recomendación institucional
    wr = bestMetrics.get("winRate", 0.0)
    pf = bestMetrics.get("profitFactor", 0.0)
    tt = bestMetrics.get("totalTrades", 0)
    netPnl = bestMetrics.get("netProfit", 0.0)

    if wr >= 58.0 and pf >= 1.25 and tt >= 5 and netPnl > 0:
        recommendation = "RECOMENDADA"
        recBadge = "badge-success"
    elif wr >= 48.0 and pf >= 1.05 and netPnl >= 0:
        recommendation = "NEUTRAL"
        recBadge = "badge-warning"
    else:
        recommendation = "NO RECOMENDADA"
        recBadge = "badge-danger"

    # Persistir en symbolstrategyconfig
    db = SessionLocal()
    try:
        cleanSym = symbol.replace("/", "").strip().upper()
        twMin = 150
        try:
            hI, mI = map(int, bestConfig["horaInicio"].split(":"))
            hF, mF = map(int, bestConfig["horaFin"].split(":"))
            dur = bestConfig["duracionRangoMin"]
            twMin = max(60, (hF * 60 + mF) - (hI * 60 + mI + dur))
        except Exception:
            pass

        paramJson = json.dumps({
            "sesion": bestConfig["sesion"],
            "start_hour": int(bestConfig["horaInicio"].split(":")[0]),
            "start_minute": int(bestConfig["horaInicio"].split(":")[1]),
            "range_duration": bestConfig["duracionRangoMin"],
            "trading_window": twMin,
            "min_rr": bestConfig["minRr"],
            "use_ema200": 1 if bestConfig["usarEma200"] else 0,
            "useImpulseMacdFilter": 1 if bestConfig["usarImpulseMacd"] else 0,
            "cutoff_hour": bestConfig["horaFin"]
        })

        sqlUpd = text("""
            INSERT INTO symbolstrategyconfig (symbol, strategy, parametersJson, enabled, updatedAt)
            VALUES (:sym, 'BreakoutNY', :pj, 1, NOW())
            ON DUPLICATE KEY UPDATE parametersJson = :pj, enabled = 1, updatedAt = NOW()
        """)
        db.execute(sqlUpd, {"sym": symbol, "pj": paramJson})

        # Si se especificó idCuenta, actualizar en userBREAKOUT solo si NO tiene posición abierta
        if idCuenta:
            sqlUser = text("""
                UPDATE userBREAKOUT
                SET sesion = :ses,
                    horaInicio = :hini,
                    duracionRangoMin = :dur,
                    horaFin = :hfin,
                    minRr = :rr,
                    usarEma200 = :ema,
                    estadoRecomendacion = :rec,
                    fechaRecomendacion = NOW()
                WHERE idCuenta = :idc AND (symbol = :sym OR REPLACE(symbol, '/', '') = :clean)
                  AND NOT EXISTS (
                      SELECT 1 FROM trades t
                      WHERE t.idCuenta = userBREAKOUT.idCuenta
                        AND t.status = 'OPEN'
                        AND UPPER(t.strategy) LIKE '%BREAKOUT%'
                        AND UPPER(REPLACE(t.symbol, '/', '')) = UPPER(REPLACE(userBREAKOUT.symbol, '/', ''))
                  )
            """)
            db.execute(sqlUser, {
                "ses": bestConfig["sesion"],
                "hini": bestConfig["horaInicio"],
                "dur": bestConfig["duracionRangoMin"],
                "hfin": bestConfig["horaFin"],
                "rr": bestConfig["minRr"],
                "ema": 1 if bestConfig["usarEma200"] else 0,
                "rec": "REVISADA" if recommendation == "RECOMENDADA" else "MANUAL",
                "idc": idCuenta,
                "sym": symbol,
                "clean": cleanSym
            })

        db.commit()
    except Exception as e:
        logger.error(f"Error guardando calibración óptima de {symbol}: {e}")
        db.rollback()
    finally:
        db.close()

    return {
        "symbol": symbol,
        "status": "OK",
        "recommendation": recommendation,
        "recBadge": recBadge,
        "optimal": bestConfig,
        "metrics": bestMetrics
    }


def optimizeAllBreakout(days: int = 60, idCuenta: Optional[int] = None) -> List[Dict[str, Any]]:
    """
    Optimiza el universo curado de emisoras aptas para BREAKOUT (Índices USA, Metales,
    Energía, Forex Majors, Acciones USA líquidas y Cripto) más las emisoras ya configuradas
    por el usuario en userBREAKOUT, ejecutando en paralelo con 5 hilos.
    """
    db = SessionLocal()
    symbolsToTest = list(CANDIDATE_UNIVERSE)
    seenClean = {s.replace("/", "").upper() for s in symbolsToTest}
    try:
        # Incluir emisoras que la cuenta ya tenga configuradas en userBREAKOUT
        if idCuenta:
            rows = db.execute(text("""
                SELECT DISTINCT symbol FROM userBREAKOUT
                WHERE idCuenta = :idc AND (borrado = 0 OR borrado IS NULL)
            """), {"idc": idCuenta}).fetchall()
            for r in rows:
                sym = str(r[0] or "").strip()
                clean = sym.replace("/", "").upper()
                if sym and clean not in seenClean:
                    symbolsToTest.append(sym)
                    seenClean.add(clean)
    except Exception as e:
        logger.warning(f"Error obteniendo símbolos de userBREAKOUT para optimizar: {e}")
    finally:
        db.close()

    results: List[Dict[str, Any]] = []
    maxWorkers = min(5, max(1, len(symbolsToTest)))
    with ThreadPoolExecutor(max_workers=maxWorkers, thread_name_prefix="BreakoutOpt") as executor:
        futureMap = {
            executor.submit(optimizeBreakoutForSymbol, sym, days, idCuenta): sym
            for sym in symbolsToTest
        }
        for fut in as_completed(futureMap):
            sym = futureMap[fut]
            try:
                res = fut.result()
                if res.get("status") == "OK" and res.get("optimal"):
                    results.append(res)
            except Exception as e:
                logger.error(f"Error optimizando {sym}: {e}")

    # Ordenar por recomendación (RECOMENDADA primero, luego NEUTRAL) y por Profit Factor / Win Rate
    orderRank = {"RECOMENDADA": 3, "NEUTRAL": 2, "NO RECOMENDADA": 1}
    results.sort(
        key=lambda x: (
            orderRank.get(x.get("recommendation", "NO RECOMENDADA"), 0),
            x.get("metrics", {}).get("profitFactor", 0.0),
            x.get("metrics", {}).get("winRate", 0.0)
        ),
        reverse=True
    )

    return results
