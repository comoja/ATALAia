"""
Registro Dinámico y Auto-Descubrimiento de Estrategias de ATALA.ia (strategyRegistry.py)

Permite que todo el pipeline semanal (universePortfolioScanner, accountPortfolioOptimizer
y weekendOrchestrator — incluyendo el Reporte de Asignación y Calibración de Portafolio)
detecte automáticamente TODAS las estrategias activas en ATALA.ia sin código hardcodeado.

Fuentes de descubrimiento automático:
  1. Módulos optimizadores en backend/services/micro*Optimizer.py (con soporte opcional
     para declarar STRATEGY_SPEC dentro del propio módulo como contrato plugin).
  2. Tablas operativas user* en MySQL (INFORMATION_SCHEMA) que contengan columnas
     `idCuenta` y `operar` (ej. user_ratios, userCART, userSNIPER, userBREAKOUT y
     cualquier tabla futura user<NUEVA_ESTRATEGIA>).
"""

import os
import re
import sys
import inspect
import asyncio
import logging
import importlib
from dataclasses import dataclass, field
from typing import List, Dict, Any, Optional, Callable

from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal

logger = logging.getLogger("strategyRegistry")

SERVICES_DIR = os.path.dirname(os.path.abspath(__file__))

# Paleta de estilos CSS para badges de estrategias (cicla automáticamente para nuevas estrategias)
BADGE_PALETTE = [
    "badge-blue",
    "badge-green",
    "badge-amber",
    "badge-orange",
    "badge-purple",
    "badge-teal",
]

# Metadatos por defecto para las estrategias núcleo conocidas; cualquier estrategia nueva
# fuera de este diccionario se infiere automáticamente sin requerir cambios aquí.
KNOWN_DEFAULTS: Dict[str, Dict[str, Any]] = {
    "microRatio": {
        "displayName": "Ratio",
        "table": "user_ratios",
        "isPairStrategy": True,
        "riskBucket": "conservador",
        "aliases": ["ratio", "cruce", "reversionmedia", "arbitraje"],
        "badgeClass": "badge-blue",
        "objective": "Cobertura Estadística",
        "justification": "Cruces con base común neutralizan la dirección macroeconómica y acumulan ciclos con drawdown acotado.",
        "defaultTimeframe": "1h",
        "marginFactor": 0.04,
        "maxInstruments": 2,
        "topGlobalLimit": 4,
        "order": 10,
        "fallback": [
            {"strategy": "microRatio", "symbol": "GBP/SGD vs GBP/CHF", "pairA": "GBP/SGD", "pairB": "GBP/CHF", "timeframe": "1h", "score": 5.0},
            {"strategy": "microRatio", "symbol": "EUR/GBP vs GBP/CHF", "pairA": "EUR/GBP", "pairB": "GBP/CHF", "timeframe": "1h", "score": 4.5},
            {"strategy": "microRatio", "symbol": "USD/CAD vs GBP/CHF", "pairA": "USD/CAD", "pairB": "GBP/CHF", "timeframe": "1h", "score": 4.0},
        ],
    },
    "microRider": {
        "displayName": "Rider",
        "table": "userCART",
        "isPairStrategy": False,
        "riskBucket": "moderado",
        "aliases": ["cart", "rider", "ride", "qtrend"],
        "badgeClass": "badge-green",
        "objective": "Expansión Tendencial",
        "justification": "Captura tendencial direccional con canales CAR adaptativos, volumen relativo (RVOL) y salidas dinámicas.",
        "defaultTimeframe": "1h",
        "marginFactor": 0.05,
        "maxInstruments": 2,
        "topGlobalLimit": 3,
        "order": 20,
        "fallback": [
            {"strategy": "microRider", "symbol": "XAU/USD", "timeframe": "1h", "score": 5.0},
            {"strategy": "microRider", "symbol": "EUR/USD", "timeframe": "1h", "score": 4.0},
            {"strategy": "microRider", "symbol": "US30", "timeframe": "1h", "score": 3.5},
        ],
    },
    "microSniper": {
        "displayName": "Sniper",
        "table": "userSNIPER",
        "isPairStrategy": False,
        "riskBucket": "agresivo",
        "aliases": ["sniper", "silverbullet", "fvg", "imbalance"],
        "badgeClass": "badge-amber",
        "objective": "Alfa Asimétrico Intradía",
        "justification": "Entradas intradía de alta precisión sobre Order Blocks y liquidez institucional con relación Riesgo:Beneficio asimétrica.",
        "defaultTimeframe": "5m",
        "marginFactor": 0.04,
        "maxInstruments": 2,
        "topGlobalLimit": 3,
        "order": 30,
        "fallback": [
            {"strategy": "microSniper", "symbol": "NAS100", "timeframe": "5m", "score": 4.5},
            {"strategy": "microSniper", "symbol": "US30", "timeframe": "5m", "score": 4.5},
            {"strategy": "microSniper", "symbol": "XAU/USD", "timeframe": "15m", "score": 4.0},
        ],
    },
    "microBreakout": {
        "displayName": "Breakout",
        "table": "userBREAKOUT",
        "isPairStrategy": False,
        "riskBucket": "agresivo",
        "aliases": ["breakout", "breakoutny", "breakoutprobability"],
        "badgeClass": "badge-orange",
        "objective": "Ruptura de Rango de Apertura",
        "justification": "Rupturas institucionales del rango de apertura (NY/LDN) con confirmación de retest en Order Block 5m y filtros de tendencia.",
        "defaultTimeframe": "5min",
        "marginFactor": 0.04,
        "maxInstruments": 2,
        "topGlobalLimit": 3,
        "order": 40,
        "fallback": [
            {"strategy": "microBreakout", "symbol": "NAS100", "timeframe": "5min", "sesion": "NY", "horaInicio": "09:30", "horaFin": "12:00", "duracionRangoMin": 15, "minRr": 2.0, "score": 4.5},
            {"strategy": "microBreakout", "symbol": "XAU/USD", "timeframe": "5min", "sesion": "NY", "horaInicio": "08:30", "horaFin": "11:30", "duracionRangoMin": 15, "minRr": 2.0, "score": 4.0},
            {"strategy": "microBreakout", "symbol": "GBP/USD", "timeframe": "5min", "sesion": "LDN", "horaInicio": "08:00", "horaFin": "11:00", "duracionRangoMin": 15, "minRr": 2.0, "score": 4.0},
        ],
    },
}

# Mapeo canónico de nombres de archivo micro<Token>Optimizer.py -> clave de estrategia
MODULE_TOKEN_KEY_MAP = {
    "ratio": "microRatio",
    "cart": "microRider",
    "rider": "microRider",
    "sniper": "microSniper",
    "breakout": "microBreakout",
}


def computeScore1to5(wr: float, pf: float, mdd: float, retPct: float, totalTrades: int) -> float:
    """Calificación cuantitativa institucional unificada de 1.0 a 5.0 estrellas."""
    if totalTrades < 3:
        return 1.5
    score = 1.0
    if pf >= 2.0 and mdd <= 5.0 and retPct >= 5.0:
        score = 5.0
    elif pf >= 1.5 and mdd <= 8.0 and retPct >= 2.0:
        score = 4.5
    elif pf >= 1.3 and mdd <= 10.0 and retPct > 0:
        score = 4.0
    elif pf >= 1.1 and retPct > 0:
        score = 3.5
    elif pf >= 1.0:
        score = 3.0
    elif pf >= 0.8:
        score = 2.0
    else:
        score = 1.0
    if mdd > 15.0:
        score = max(1.0, score - 1.5)
    return round(score, 1)


@dataclass
class StrategyDefinition:
    key: str
    displayName: str
    table: Optional[str] = None
    tableColumns: List[str] = field(default_factory=list)
    isPairStrategy: bool = False
    riskBucket: str = "moderado"  # conservador | moderado | agresivo
    aliases: List[str] = field(default_factory=list)
    badgeClass: str = "badge-purple"
    objective: str = "Estrategia Cuantitativa"
    justification: str = "Estrategia algorítmica descubierta dinámicamente en ATALA.ia."
    defaultTimeframe: str = "1h"
    marginFactor: float = 0.04
    maxInstruments: int = 2
    topGlobalLimit: int = 3
    order: int = 100
    moduleName: Optional[str] = None
    runOptimizerFn: Optional[Callable] = None
    scanUniverseFn: Optional[Callable] = None
    applyAllocationFn: Optional[Callable] = None
    fallbackItems: List[Dict[str, Any]] = field(default_factory=list)

    def toMetadataDict(self) -> Dict[str, Any]:
        return {
            "key": self.key,
            "displayName": self.displayName,
            "table": self.table,
            "isPairStrategy": self.isPairStrategy,
            "riskBucket": self.riskBucket,
            "aliases": list(self.aliases),
            "badgeClass": self.badgeClass,
            "objective": self.objective,
            "justification": self.justification,
            "defaultTimeframe": self.defaultTimeframe,
            "marginFactor": self.marginFactor,
            "maxInstruments": self.maxInstruments,
            "topGlobalLimit": self.topGlobalLimit,
            "order": self.order,
        }


def _discoverUserStrategyTables() -> Dict[str, List[str]]:
    """
    Inspecciona MySQL (INFORMATION_SCHEMA) para detectar automáticamente todas las tablas
    operativas de estrategias por usuario/cuenta (ej. user_ratios, userCART, userSNIPER,
    userBREAKOUT y cualquier futura tabla user<ESTRATEGIA> que tenga idCuenta y operar).
    """
    discovered: Dict[str, List[str]] = {}
    db = SessionLocal()
    try:
        rows = db.execute(text("""
            SELECT TABLE_NAME, COLUMN_NAME
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE()
              AND LOWER(TABLE_NAME) LIKE 'user%'
            ORDER BY TABLE_NAME, ORDINAL_POSITION
        """)).fetchall()
        colsByTable: Dict[str, List[str]] = {}
        for tname, cname in rows:
            colsByTable.setdefault(str(tname), []).append(str(cname))

        for tname, cols in colsByTable.items():
            colsLower = {c.lower() for c in cols}
            # Una tabla operativa de estrategia siempre tiene idCuenta y operar
            if "idcuenta" in colsLower and "operar" in colsLower:
                discovered[tname] = cols
    except Exception as e:
        logger.warning(f"No se pudo inspeccionar INFORMATION_SCHEMA para tablas de estrategias: {e}")
    finally:
        db.close()
    return discovered


def _tableNameToKey(tableName: str) -> str:
    """Convierte el nombre de una tabla operativa (ej. userBREAKOUT, user_ratios, userSCALP) en clave estándar."""
    low = tableName.lower()
    if low == "user_ratios":
        return "microRatio"
    if low == "usercart":
        return "microRider"
    if low == "usersniper":
        return "microSniper"
    if low == "userbreakout":
        return "microBreakout"
    stem = re.sub(r"^user_?", "", tableName, flags=re.IGNORECASE).strip()
    if not stem:
        return f"micro{tableName}"
    return f"micro{stem[:1].upper()}{stem[1:].lower()}"


def _makeDefaultScannerForModule(stratKey: str, mod: Any, defaultTf: str) -> Optional[Callable]:
    """
    Construye automáticamente un adaptador de escaneo de universo para módulos optimizadores
    que no provean explícitamente `STRATEGY_SPEC['scan_universe']`.
    """
    # 1. Adaptadores integrados para los 4 motores núcleo (manteniendo compatibilidad exacta)
    if stratKey == "microRatio":
        from backend.services.microRatioOptimizer import evaluateRatioPair

        async def _scanRatio(orderedSymbols: List[str]) -> List[Dict[str, Any]]:
            logger.info("🔎 [RATIO] Iniciando escaneo de pares de cointegración...")
            candidate_pairs = [
                ("GBP/SGD", "GBP/CHF"),
                ("EUR/GBP", "GBP/CHF"),
                ("USD/CAD", "GBP/CHF"),
                ("EUR/AUD", "EUR/NZD"),
                ("AUD/USD", "NZD/USD"),
                ("EUR/CAD", "GBP/CAD"),
                ("GBP/JPY", "EUR/JPY"),
                ("USD/CHF", "EUR/USD"),
            ]
            # Enriquecer dinámicamente con pares activos existentes en user_ratios
            db = SessionLocal()
            try:
                rows = db.execute(text("""
                    SELECT DISTINCT numerador, denominador
                    FROM user_ratios
                    WHERE (borrado = 0 OR borrado IS NULL) AND numerador IS NOT NULL AND denominador IS NOT NULL
                """)).fetchall()
                seen = {tuple(sorted((a, b))) for a, b in candidate_pairs}
                for a, b in rows:
                    a, b = str(a).strip(), str(b).strip()
                    if a and b and tuple(sorted((a, b))) not in seen:
                        candidate_pairs.append((a, b))
                        seen.add(tuple(sorted((a, b))))
            except Exception:
                pass
            finally:
                db.close()

            results = []
            for pA, pB in candidate_pairs:
                try:
                    res = await evaluateRatioPair(pA, pB, timeframe="1h", days=180, umbral=0.20)
                    trades = res.get("totalTrades", 0)
                    if trades >= 1:
                        wr = float(res.get("winRate", 0.0) or 0.0)
                        pf = float(res.get("profitFactor", 0.0) or 0.0)
                        mdd = float(res.get("maxDrawdown", 0.0) or 0.0)
                        ret = float(res.get("totalReturnPct", 0.0) or 0.0)
                        score = computeScore1to5(wr, pf, mdd, ret, trades)
                        results.append({
                            "strategy": "microRatio",
                            "symbol": f"{pA} vs {pB}",
                            "pairA": pA,
                            "pairB": pB,
                            "timeframe": "1h",
                            "trades": trades,
                            "winRate": wr,
                            "profitFactor": pf,
                            "maxDrawdown": mdd,
                            "returnPct": ret,
                            "score": score,
                        })
                except Exception as e:
                    logger.warning(f"Error evaluando Ratio {pA} vs {pB}: {e}")
            results.sort(key=lambda x: (x["score"], x["profitFactor"], x["returnPct"]), reverse=True)
            return results

        return _scanRatio

    if stratKey == "microRider":
        from backend.services.microCart import fetchCartPriceHistory, runCartBacktest, computeOptimalCartHours

        def _scanCart(orderedSymbols: List[str], maxSymbols: int = 18) -> List[Dict[str, Any]]:
            logger.info("🔎 [RIDER/CART] Iniciando escaneo tendencial de símbolos...")
            results = []
            for sym in orderedSymbols[:maxSymbols]:
                for tf in ["1h", "4h"]:
                    try:
                        df = fetchCartPriceHistory(sym, tf, days=120)
                        if df is None or len(df) < 50:
                            continue
                        bt = runCartBacktest(df, symbol=sym, carWindow=20, carMultiplier=2.0)
                        metrics = bt.get("metrics", {})
                        trades = int(bt.get("totalCycles", 0) or len(bt.get("trades", [])))
                        if trades < 2:
                            continue
                        wr = float(metrics.get("winRate", 0.0) or 0.0)
                        pf = float(metrics.get("profitFactor", 0.0) or 0.0)
                        mdd = float(metrics.get("maxDrawdown", 0.0) or 0.0)
                        ret = float(metrics.get("totalReturnPct", 0.0) or 0.0)
                        score = computeScore1to5(wr, pf, mdd, ret, trades)
                        optHours = computeOptimalCartHours(sym, bt.get("trades", []), df)
                        results.append({
                            "strategy": "microRider",
                            "symbol": sym,
                            "timeframe": tf,
                            "trades": trades,
                            "winRate": wr,
                            "profitFactor": pf,
                            "maxDrawdown": mdd,
                            "returnPct": ret,
                            "score": score,
                            "filtroHorario": bool(optHours.get("filtroHorario", True)),
                            "horaInicio": optHours.get("optimalStartHour", "07:00"),
                            "horaFin": optHours.get("optimalEndHour", "16:00"),
                        })
                    except Exception as e:
                        logger.debug(f"Error evaluando CART en {sym} ({tf}): {e}")
            results.sort(key=lambda x: (x["score"], x["profitFactor"], x["returnPct"]), reverse=True)
            return results

        return _scanCart

    if stratKey == "microSniper":
        from backend.services.microSniper import fetchSniperCandlesHistory, runSniperBacktest

        def _scanSniper(orderedSymbols: List[str], maxSymbols: int = 18) -> List[Dict[str, Any]]:
            logger.info("🔎 [SNIPER] Iniciando escaneo de símbolos intradía...")
            results = []
            for sym in orderedSymbols[:maxSymbols]:
                for tf in ["5m", "15m"]:
                    try:
                        df = fetchSniperCandlesHistory(sym, tf, days=30)
                        if df is None or len(df) < 50:
                            continue
                        bt = runSniperBacktest(df, timeframe=tf, symbol=sym)
                        metrics = bt.get("metrics", {})
                        trades = int(metrics.get("totalTrades", 0) or 0)
                        if trades < 3:
                            continue
                        wr = float(metrics.get("winRate", 0.0) or 0.0)
                        pf = float(metrics.get("profitFactor", 0.0) or 0.0)
                        mdd = float(metrics.get("maxDrawdown", 0.0) or 0.0)
                        ret = float(metrics.get("totalReturnPct", 0.0) or 0.0)
                        score = computeScore1to5(wr, pf, mdd, ret, trades)
                        results.append({
                            "strategy": "microSniper",
                            "symbol": sym,
                            "timeframe": tf,
                            "trades": trades,
                            "winRate": wr,
                            "profitFactor": pf,
                            "maxDrawdown": mdd,
                            "returnPct": ret,
                            "score": score,
                        })
                    except Exception as e:
                        logger.debug(f"Error evaluando Sniper en {sym} ({tf}): {e}")
            results.sort(key=lambda x: (x["score"], x["profitFactor"], x["returnPct"]), reverse=True)
            return results

        return _scanSniper

    if stratKey == "microBreakout":
        from backend.services.microBreakoutOptimizer import optimizeAllBreakout

        def _scanBreakout(orderedSymbols: List[str]) -> List[Dict[str, Any]]:
            logger.info("🔎 [BREAKOUT] Iniciando escaneo de universo curado Opening Range...")
            raw_list = optimizeAllBreakout(days=60)
            results = []
            for item in raw_list:
                opt = item.get("optimal") or {}
                m = item.get("metrics") or {}
                trades = int(m.get("totalTrades", 0) or 0)
                if trades < 3:
                    continue
                wr = float(m.get("winRate", 0.0) or 0.0)
                pf = float(m.get("profitFactor", 0.0) or 0.0)
                mdd = float(m.get("maxDrawdownPct", m.get("maxDrawdown", 0.0)) or 0.0)
                initCap = float(m.get("initialCapital", 1000.0) or 1000.0)
                netPnl = float(m.get("netProfit", 0.0) or 0.0)
                ret = round((netPnl / initCap) * 100.0, 2) if initCap > 0 else 0.0
                score = computeScore1to5(wr, pf, mdd, ret, trades)
                results.append({
                    "strategy": "microBreakout",
                    "symbol": item.get("symbol"),
                    "timeframe": "5min",
                    "sesion": opt.get("sesion", "NY"),
                    "horaInicio": opt.get("horaInicio", "09:30"),
                    "horaFin": opt.get("horaFin", "12:00"),
                    "duracionRangoMin": int(opt.get("duracionRangoMin", 15) or 15),
                    "minRr": float(opt.get("minRr", 2.0) or 2.0),
                    "usarEma200": bool(opt.get("usarEma200", True)),
                    "usarImpulseMacd": bool(opt.get("usarImpulseMacd", True)),
                    "trades": trades,
                    "winRate": wr,
                    "profitFactor": pf,
                    "maxDrawdown": mdd,
                    "returnPct": ret,
                    "score": score,
                })
            results.sort(key=lambda x: (x["score"], x["profitFactor"], x["returnPct"]), reverse=True)
            return results

        return _scanBreakout

    # 2. Para cualquier estrategia NUEVA futura que exponga optimizeAll* devolviendo lista de dicts
    if mod is not None:
        for fnName in dir(mod):
            if fnName.startswith("optimizeAll") and callable(getattr(mod, fnName)):
                optFn = getattr(mod, fnName)

                def _genericScan(orderedSymbols: List[str], _fn=optFn, _k=stratKey, _tf=defaultTf) -> List[Dict[str, Any]]:
                    raw = _fn()
                    if not isinstance(raw, list):
                        return []
                    out = []
                    for item in raw:
                        if not isinstance(item, dict) or not item.get("symbol"):
                            continue
                        m = item.get("metrics") or item
                        trades = int(m.get("totalTrades", m.get("trades", 0)) or 0)
                        wr = float(m.get("winRate", 0.0) or 0.0)
                        pf = float(m.get("profitFactor", 0.0) or 0.0)
                        mdd = float(m.get("maxDrawdownPct", m.get("maxDrawdown", 0.0)) or 0.0)
                        ret = float(m.get("totalReturnPct", m.get("returnPct", 0.0)) or 0.0)
                        if ret == 0.0 and m.get("netProfit") is not None:
                            ic = float(m.get("initialCapital", 1000.0) or 1000.0)
                            ret = round((float(m["netProfit"]) / ic) * 100.0, 2) if ic > 0 else 0.0
                        score = float(item.get("score") or computeScore1to5(wr, pf, mdd, ret, trades))
                        out.append({
                            "strategy": _k,
                            "symbol": item["symbol"],
                            "timeframe": item.get("timeframe", _tf),
                            "trades": trades,
                            "winRate": wr,
                            "profitFactor": pf,
                            "maxDrawdown": mdd,
                            "returnPct": ret,
                            "score": score,
                        })
                    out.sort(key=lambda x: (x["score"], x["profitFactor"], x["returnPct"]), reverse=True)
                    return out

                return _genericScan

    return None


def _findDefaultOptimizerFn(stratKey: str, mod: Any) -> Optional[Callable]:
    if mod is None:
        return None
    preferred = {
        "microRatio": ["optimizeAllUserRatios"],
        "microRider": ["runOptimizationCycle"],
        "microSniper": ["optimizeAllSniperSymbols"],
        "microBreakout": ["optimizeAllBreakout"],
    }.get(stratKey, [])
    for name in preferred:
        if hasattr(mod, name) and callable(getattr(mod, name)):
            return getattr(mod, name)
    for name in dir(mod):
        if (name.startswith("optimizeAll") or name == "runOptimizationCycle") and callable(getattr(mod, name)):
            return getattr(mod, name)
    return None


def _strategyTradeWhereClause(strat: StrategyDefinition) -> str:
    """Devuelve la condición SQL sobre t.strategy para empatar trades abiertos de esta estrategia."""
    k = strat.key.lower()
    if "ratio" in k:
        return "(UPPER(t.strategy) LIKE '%RATIO%' OR UPPER(t.strategy) LIKE '%COBERTURA%')"
    if "rider" in k or "cart" in k:
        return "(UPPER(t.strategy) = 'RIDER' OR UPPER(t.strategy) LIKE '%CART%' OR UPPER(t.strategy) LIKE '%RIDER%')"
    if "sniper" in k:
        return "(UPPER(t.strategy) LIKE '%SNIPER%')"
    if "breakout" in k:
        return "(UPPER(t.strategy) LIKE '%BREAKOUT%')"
    token = re.sub(r"[^A-Za-z0-9]", "", strat.displayName).upper() or re.sub(r"[^A-Za-z0-9]", "", strat.key).upper()
    return f"(UPPER(t.strategy) LIKE '%{token}%')"


def hasOpenTradeForStrategy(
    dbSession,
    idCuenta: int,
    strat: StrategyDefinition,
    symbol: str = "",
    pairA: str = "",
    pairB: str = "",
) -> int:
    """
    Devuelve el número de posiciones abiertas (status='OPEN') en `trades` para una cuenta,
    estrategia e instrumento/par dado. Regla absoluta: si > 0, NO se puede modificar ni desactivar.
    """
    stratClause = _strategyTradeWhereClause(strat)
    if strat.isPairStrategy and pairA and pairB:
        sql = text(f"""
            SELECT COUNT(*) FROM trades t
            WHERE t.idCuenta = :acc
              AND t.status = 'OPEN'
              AND (
                  TRIM(REPLACE(t.setup, ' Cobertura', '')) IN (:s1, :s2)
                  OR (t.symbol IN (:pA, :pB) AND {stratClause})
              )
        """)
        return int(dbSession.execute(sql, {
            "acc": idCuenta,
            "s1": f"{pairA} - {pairB}",
            "s2": f"{pairB} - {pairA}",
            "pA": pairA,
            "pB": pairB,
        }).scalar() or 0)

    cleanSym = (symbol or "").replace("/", "").replace("_", "").strip().upper()
    if not cleanSym:
        return 0
    sql = text(f"""
        SELECT COUNT(*) FROM trades t
        WHERE t.idCuenta = :acc
          AND t.status = 'OPEN'
          AND {stratClause}
          AND (
              UPPER(REPLACE(REPLACE(t.symbol, '/', ''), '_', '')) = :clean
              OR UPPER(REPLACE(REPLACE(COALESCE(t.setup, ''), '/', ''), '_', '')) = :clean
          )
    """)
    return int(dbSession.execute(sql, {"acc": idCuenta, "clean": cleanSym}).scalar() or 0)


def _buildGenericApplyFn(strat: StrategyDefinition) -> Callable:
    """
    Construye un sincronizador genérico y seguro contra la tabla operativa `user*` de la estrategia:
      - Si el instrumento/par tiene posición abierta (status='OPEN'), NO se modifica (protegido).
      - Si es recomendado y no tiene posición abierta: se actualiza o inserta con operar = 1
        y la marca usual (origen='OPTIMIZADOR', estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()).
    """
    def _apply(dbSession, idCuenta: int, alloc: Dict[str, Any]) -> str:
        table = strat.table
        if not table or not re.match(r"^[A-Za-z0-9_]+$", table):
            return "skipped"
        colsLower = {c.lower(): c for c in strat.tableColumns}
        tf = alloc.get("timeframe") or strat.defaultTimeframe

        if strat.isPairStrategy:
            pA = alloc.get("pairA", "")
            pB = alloc.get("pairB", "")
            if not pA or not pB:
                return "skipped"

            openCnt = hasOpenTradeForStrategy(dbSession, idCuenta, strat, pairA=pA, pairB=pB)
            exist = dbSession.execute(text(f"""
                SELECT id, operar FROM `{table}`
                WHERE idCuenta = :acc
                  AND ((numerador = :pA AND denominador = :pB) OR (numerador = :pB AND denominador = :pA))
            """), {"acc": idCuenta, "pA": pA, "pB": pB}).fetchone()

            if exist:
                if openCnt > 0:
                    logger.info(f"🛡️ Cuenta #{idCuenta}: Ratio {pA}/{pB} tiene {openCnt} posición(es) abierta(s). Protegida sin cambios.")
                    return "protected"
                dbSession.execute(text(f"""
                    UPDATE `{table}`
                    SET Temporalidad = :tf,
                        operar = 1,
                        borrado = 0,
                        origen = 'OPTIMIZADOR',
                        estadoRecomendacion = 'NUEVA',
                        fechaRecomendacion = NOW()
                    WHERE id = :id
                """), {"tf": tf, "id": exist[0]})
                return "updated_activated"
            else:
                dbSession.execute(text(f"""
                    INSERT INTO `{table}` (idUsuario, idCuenta, numerador, denominador, Temporalidad, periodo, operar, borrado, umbralDiferencia, origen, estadoRecomendacion, fechaRecomendacion)
                    VALUES (1, :acc, :pA, :pB, :tf, 180, 1, 0, 0.20, 'OPTIMIZADOR', 'NUEVA', NOW())
                """), {"acc": idCuenta, "pA": pA, "pB": pB, "tf": tf})
                return "inserted_activated"

        # Estrategias de activo individual (userCART, userSNIPER, userBREAKOUT y cualquier futura user<X>)
        symCol = colsLower.get("symbol")
        if not symCol:
            return "skipped"
        sym = alloc.get("symbol", "")
        if not sym:
            return "skipped"

        openCnt = hasOpenTradeForStrategy(dbSession, idCuenta, strat, symbol=sym)
        exist = dbSession.execute(text(f"SELECT id, operar FROM `{table}` WHERE idCuenta = :acc AND `{symCol}` = :sym"), {"acc": idCuenta, "sym": sym}).fetchone()
        if exist:
            if openCnt > 0:
                logger.info(f"🛡️ Cuenta #{idCuenta}: {strat.displayName} {sym} tiene {openCnt} posición(es) abierta(s). Protegida sin cambios.")
                return "protected"
            updates = []
            params: Dict[str, Any] = {"id": exist[0]}
            if "temporalidad" in colsLower:
                updates.append(f"`{colsLower['temporalidad']}` = :tf")
                params["tf"] = tf
            if "operar" in colsLower:
                updates.append(f"`{colsLower['operar']}` = 1")
            if "borrado" in colsLower:
                updates.append(f"`{colsLower['borrado']}` = 0")
            if "origen" in colsLower:
                updates.append(f"`{colsLower['origen']}` = 'OPTIMIZADOR'")
            if "estadorecomendacion" in colsLower:
                updates.append(f"`{colsLower['estadorecomendacion']}` = 'NUEVA'")
            if "fecharecomendacion" in colsLower:
                updates.append(f"`{colsLower['fecharecomendacion']}` = NOW()")
            # Actualizar parámetros específicos de BREAKOUT, RIDER u otras estrategias si existen en la asignación
            for fieldKey in ("sesion", "filtroHorario", "horaInicio", "horaFin", "duracionRangoMin", "minRr", "usarEma200", "usarImpulseMacd"):
                if fieldKey.lower() in colsLower and alloc.get(fieldKey) is not None:
                    colReal = colsLower[fieldKey.lower()]
                    updates.append(f"`{colReal}` = :{fieldKey}")
                    params[fieldKey] = int(alloc[fieldKey]) if isinstance(alloc[fieldKey], bool) else alloc[fieldKey]
            if updates:
                dbSession.execute(text(f"UPDATE `{table}` SET {', '.join(updates)} WHERE id = :id"), params)
            return "updated_activated"
        else:
            insertCols = []
            insertVals = []
            params = {}

            defaultHIni = "09:30" if strat.key == "microBreakout" else "07:00"
            defaultHFin = "12:00" if strat.key == "microBreakout" else "16:00"

            candidateValues: Dict[str, Any] = {
                "idusuario": 1,
                "idcuenta": idCuenta,
                "symbol": sym,
                "temporalidad": tf,
                "periodo": 180,
                "operar": 1,
                "borrado": 0,
                "origen": "OPTIMIZADOR",
                "estadorecomendacion": "NUEVA",
                "carwindow": 20,
                "carmultiplier": 2.0,
                "minconfidence": 0.50,
                "minrr": alloc.get("minRr", 1.5 if strat.key == "microSniper" else 2.0),
                "sesion": alloc.get("sesion", "NY"),
                "filtrohorario": int(bool(alloc.get("filtroHorario", True))),
                "horainicio": alloc.get("horaInicio", defaultHIni),
                "horafin": alloc.get("horaFin", defaultHFin),
                "duracionrangomin": alloc.get("duracionRangoMin", 15),
                "usarema200": int(bool(alloc.get("usarEma200", True))),
                "usarimpulsemacd": int(bool(alloc.get("usarImpulseMacd", True))),
            }
            for ck, val in candidateValues.items():
                if ck in colsLower:
                    colReal = colsLower[ck]
                    insertCols.append(f"`{colReal}`")
                    insertVals.append(f":{ck}")
                    params[ck] = val
            if "fecharecomendacion" in colsLower:
                insertCols.append(f"`{colsLower['fecharecomendacion']}`")
                insertVals.append("NOW()")

            dbSession.execute(
                text(f"INSERT INTO `{table}` ({', '.join(insertCols)}) VALUES ({', '.join(insertVals)})"),
                params,
            )
            return "inserted_activated"

    return _apply


def deactivateNonRecommendedForAccount(
    dbSession,
    idCuenta: int,
    allocations: List[Dict[str, Any]],
    strategies: List[StrategyDefinition],
) -> Dict[str, int]:
    """
    Desactiva (operar = 0) y marca con la insignia usual (origen='OPTIMIZADOR',
    estadoRecomendacion='NUEVA', fechaRecomendacion=NOW()) cualquier estrategia/emisora
    activa que NO haya sido recomendada en la optimización actual:
      - En estrategias de par / canasta (RATIO): si tiene posición abierta (status='OPEN'),
        NO se desactiva para no interrumpir olas de recuperación / coberturas del ciclo.
      - En estrategias individuales (RIDER, SNIPER, BREAKOUT, etc.): SÍ se desactiva
        (operar = 0) aunque tenga posición abierta, ya que el microservicio continúa
        monitoreando la posición abierta (BE/TSL/TP/SL) hasta su cierre sin volver a abrir.
        Sus parámetros permanecen intactos mientras exista posición abierta.
    """
    stats = {"deactivated": 0, "deactivated_trailing": 0, "protected": 0}
    recByStrat: Dict[str, set] = {}
    for a in allocations:
        sk = a.get("strategy", "")
        if a.get("pairA") and a.get("pairB"):
            pA = str(a["pairA"]).replace("/", "").strip().upper()
            pB = str(a["pairB"]).replace("/", "").strip().upper()
            recByStrat.setdefault(sk, set()).add(tuple(sorted((pA, pB))))
        else:
            sym = str(a.get("symbol", "")).replace("/", "").strip().upper()
            if sym:
                recByStrat.setdefault(sk, set()).add(sym)

    for st in strategies:
        table = st.table
        if not table or not re.match(r"^[A-Za-z0-9_]+$", table):
            continue
        colsLower = {c.lower(): c for c in st.tableColumns}
        if "operar" not in colsLower or "idcuenta" not in colsLower:
            continue
        borradoClause = f"AND (`{colsLower['borrado']}` = 0 OR `{colsLower['borrado']}` IS NULL)" if "borrado" in colsLower else ""
        recSet = recByStrat.get(st.key, set())

        setParts = [f"`{colsLower['operar']}` = 0"]
        if "origen" in colsLower:
            setParts.append(f"`{colsLower['origen']}` = 'OPTIMIZADOR'")
        if "estadorecomendacion" in colsLower:
            setParts.append(f"`{colsLower['estadorecomendacion']}` = 'NUEVA'")
        if "fecharecomendacion" in colsLower:
            setParts.append(f"`{colsLower['fecharecomendacion']}` = NOW()")
        setSql = ", ".join(setParts)

        if st.isPairStrategy and "numerador" in colsLower and "denominador" in colsLower:
            rows = dbSession.execute(text(f"""
                SELECT id, numerador, denominador FROM `{table}`
                WHERE idCuenta = :acc AND `{colsLower['operar']}` = 1 {borradoClause}
            """), {"acc": idCuenta}).fetchall()
            for rid, pA, pB in rows:
                normPair = tuple(sorted((str(pA or "").replace("/", "").strip().upper(), str(pB or "").replace("/", "").strip().upper())))
                if normPair in recSet:
                    continue
                openCnt = hasOpenTradeForStrategy(dbSession, idCuenta, st, pairA=str(pA), pairB=str(pB))
                if openCnt > 0:
                    logger.info(f"🛡️ Cuenta #{idCuenta}: Ratio no recomendado {pA}/{pB} tiene {openCnt} posición(es) abierta(s). Se mantiene sin desactivar.")
                    stats["protected"] += 1
                    continue
                dbSession.execute(text(f"UPDATE `{table}` SET {setSql} WHERE id = :id"), {"id": rid})
                stats["deactivated"] += 1
                logger.info(f"🔕 Cuenta #{idCuenta}: Ratio no recomendado {pA}/{pB} desactivado (operar=0) y marcado como NUEVA.")
        elif "symbol" in colsLower:
            symCol = colsLower["symbol"]
            rows = dbSession.execute(text(f"""
                SELECT id, `{symCol}` FROM `{table}`
                WHERE idCuenta = :acc AND `{colsLower['operar']}` = 1 {borradoClause}
            """), {"acc": idCuenta}).fetchall()
            for rid, sym in rows:
                cleanSym = str(sym or "").replace("/", "").strip().upper()
                if cleanSym in recSet:
                    continue
                openCnt = hasOpenTradeForStrategy(dbSession, idCuenta, st, symbol=str(sym))
                dbSession.execute(text(f"UPDATE `{table}` SET {setSql} WHERE id = :id"), {"id": rid})
                stats["deactivated"] += 1
                if openCnt > 0:
                    stats["deactivated_trailing"] += 1
                    logger.info(
                        f"🔕 Cuenta #{idCuenta}: {st.displayName} no recomendado {sym} desactivado (operar=0, NUEVA); "
                        f"mantiene seguimiento de {openCnt} posición(es) abierta(s) hasta su cierre sin modificar parámetros."
                    )
                else:
                    logger.info(f"🔕 Cuenta #{idCuenta}: {st.displayName} no recomendado {sym} desactivado (operar=0) y marcado como NUEVA.")

    return stats


def _scanFallbackFromDbTable(strat: StrategyDefinition) -> List[Dict[str, Any]]:
    """
    Si una estrategia nueva tiene tabla operativa `user*` pero aún no tiene módulo optimizador,
    rescata sus símbolos más usados en la BD para que aparezca dinámicamente en el portafolio.
    """
    if not strat.table:
        return []
    colsLower = {c.lower(): c for c in strat.tableColumns}
    db = SessionLocal()
    results = []
    try:
        if strat.isPairStrategy and "numerador" in colsLower and "denominador" in colsLower:
            rows = db.execute(text(f"""
                SELECT numerador, denominador, COALESCE(Temporalidad, :tf) AS tf, COUNT(*) as cnt
                FROM `{strat.table}`
                WHERE (borrado = 0 OR borrado IS NULL)
                GROUP BY numerador, denominador, tf
                ORDER BY cnt DESC
                LIMIT :lim
            """), {"tf": strat.defaultTimeframe, "lim": strat.topGlobalLimit}).fetchall()
            for r in rows:
                results.append({
                    "strategy": strat.key,
                    "symbol": f"{r[0]} vs {r[1]}",
                    "pairA": r[0],
                    "pairB": r[1],
                    "timeframe": r[2],
                    "trades": 0, "winRate": 0.0, "profitFactor": 0.0, "maxDrawdown": 0.0, "returnPct": 0.0, "score": 3.5,
                })
        elif "symbol" in colsLower:
            symCol = colsLower["symbol"]
            tfExpr = f"COALESCE(`{colsLower['temporalidad']}`, :tf)" if "temporalidad" in colsLower else ":tf"
            rows = db.execute(text(f"""
                SELECT `{symCol}`, {tfExpr} AS tf, COUNT(*) as cnt
                FROM `{strat.table}`
                WHERE (borrado = 0 OR borrado IS NULL)
                GROUP BY `{symCol}`, tf
                ORDER BY cnt DESC
                LIMIT :lim
            """), {"tf": strat.defaultTimeframe, "lim": strat.topGlobalLimit}).fetchall()
            for r in rows:
                results.append({
                    "strategy": strat.key,
                    "symbol": r[0],
                    "timeframe": r[1],
                    "trades": 0, "winRate": 0.0, "profitFactor": 0.0, "maxDrawdown": 0.0, "returnPct": 0.0, "score": 3.5,
                })
    except Exception as e:
        logger.debug(f"Fallback DB scan para {strat.key} ({strat.table}): {e}")
    finally:
        db.close()
    return results


def discoverStrategies() -> List[StrategyDefinition]:
    """
    Descubre dinámicamente TODAS las estrategias disponibles en ATALA.ia combinando:
      1. Todos los módulos backend/services/micro*Optimizer.py
      2. Todas las tablas operativas user* en MySQL con columnas (idCuenta, operar)
    """
    userTables = _discoverUserStrategyTables()
    byKey: Dict[str, StrategyDefinition] = {}
    paletteIdx = 0

    def _ensureStrategy(key: str, table: Optional[str] = None, mod: Any = None, modName: Optional[str] = None) -> StrategyDefinition:
        nonlocal paletteIdx
        if key in byKey:
            st = byKey[key]
            if table and not st.table:
                st.table = table
                st.tableColumns = userTables.get(table, [])
            if mod is not None and st.moduleName is None:
                st.moduleName = modName
            return st

        defaults = KNOWN_DEFAULTS.get(key, {})
        spec = getattr(mod, "STRATEGY_SPEC", {}) if mod is not None else {}
        if not isinstance(spec, dict):
            spec = {}

        displayName = spec.get("displayName") or defaults.get("displayName") or re.sub(r"^micro", "", key)
        resolvedTable = spec.get("table") or table or defaults.get("table")
        cols = userTables.get(resolvedTable, []) if resolvedTable else []
        colsLower = {c.lower() for c in cols}
        isPair = bool(spec.get("isPairStrategy", defaults.get("isPairStrategy", "numerador" in colsLower and "denominador" in colsLower)))

        badge = spec.get("badgeClass") or defaults.get("badgeClass")
        if not badge:
            badge = BADGE_PALETTE[paletteIdx % len(BADGE_PALETTE)]
            paletteIdx += 1

        aliases = list(spec.get("aliases") or defaults.get("aliases") or [displayName.lower(), key.lower()])
        defaultTf = spec.get("defaultTimeframe") or defaults.get("defaultTimeframe") or "1h"

        st = StrategyDefinition(
            key=key,
            displayName=displayName,
            table=resolvedTable,
            tableColumns=cols,
            isPairStrategy=isPair,
            riskBucket=str(spec.get("riskBucket") or defaults.get("riskBucket") or "moderado").lower(),
            aliases=aliases,
            badgeClass=badge,
            objective=spec.get("objective") or defaults.get("objective") or f"Estrategia {displayName}",
            justification=spec.get("justification") or defaults.get("justification") or f"Estrategia cuantitativa {displayName} integrada dinámicamente.",
            defaultTimeframe=defaultTf,
            marginFactor=float(spec.get("marginFactor") or defaults.get("marginFactor") or 0.04),
            maxInstruments=int(spec.get("maxInstruments") or defaults.get("maxInstruments") or 2),
            topGlobalLimit=int(spec.get("topGlobalLimit") or defaults.get("topGlobalLimit") or 3),
            order=int(spec.get("order") or defaults.get("order") or 100),
            moduleName=modName,
            fallbackItems=list(spec.get("fallback") or defaults.get("fallback") or []),
        )
        byKey[key] = st
        return st

    # 1. Descubrimiento desde módulos micro*Optimizer.py en backend/services/
    try:
        for fname in sorted(os.listdir(SERVICES_DIR)):
            m = re.match(r"^micro([A-Za-z0-9]+)Optimizer\.py$", fname)
            if not m:
                continue
            token = m.group(1)
            modName = f"backend.services.{fname[:-3]}"
            try:
                mod = importlib.import_module(modName)
            except Exception as e:
                logger.warning(f"No se pudo importar optimizador {modName}: {e}")
                continue

            spec = getattr(mod, "STRATEGY_SPEC", None)
            if isinstance(spec, dict) and spec.get("key"):
                stratKey = str(spec["key"])
            else:
                stratKey = MODULE_TOKEN_KEY_MAP.get(token.lower(), f"micro{token}")

            # Buscar tabla coincidente si existe en MySQL
            matchedTable = None
            if isinstance(spec, dict) and spec.get("table"):
                matchedTable = spec["table"]
            elif stratKey in KNOWN_DEFAULTS:
                matchedTable = KNOWN_DEFAULTS[stratKey].get("table")
            else:
                for tname in userTables:
                    if _tableNameToKey(tname).lower() == stratKey.lower():
                        matchedTable = tname
                        break

            st = _ensureStrategy(stratKey, table=matchedTable, mod=mod, modName=modName)
            if isinstance(spec, dict) and callable(spec.get("run_optimizer")):
                st.runOptimizerFn = spec["run_optimizer"]
            elif st.runOptimizerFn is None:
                st.runOptimizerFn = _findDefaultOptimizerFn(stratKey, mod)

            if isinstance(spec, dict) and callable(spec.get("scan_universe")):
                st.scanUniverseFn = spec["scan_universe"]
            elif st.scanUniverseFn is None:
                st.scanUniverseFn = _makeDefaultScannerForModule(stratKey, mod, st.defaultTimeframe)

            if isinstance(spec, dict) and callable(spec.get("apply_allocation")):
                st.applyAllocationFn = spec["apply_allocation"]
    except Exception as e:
        logger.warning(f"Error escaneando módulos optimizadores en {SERVICES_DIR}: {e}")

    # 2. Descubrimiento desde tablas operativas user* en MySQL (atrapa cualquier estrategia sin módulo optimizador)
    for tname, cols in sorted(userTables.items()):
        stratKey = _tableNameToKey(tname)
        st = _ensureStrategy(stratKey, table=tname)
        if not st.tableColumns:
            st.tableColumns = cols
        if st.scanUniverseFn is None:
            st.scanUniverseFn = lambda orderedSymbols, _st=st: _scanFallbackFromDbTable(_st)

    # 3. Asegurar applyAllocationFn para todas las estrategias con tabla
    for st in byKey.values():
        if st.applyAllocationFn is None:
            st.applyAllocationFn = _buildGenericApplyFn(st)

    strategies = sorted(byKey.values(), key=lambda s: (s.order, s.displayName.lower()))
    return strategies


def getStrategyMap() -> Dict[str, StrategyDefinition]:
    return {s.key: s for s in discoverStrategies()}


def disableAllStrategiesForAccount(dbSession, idCuenta: int) -> None:
    """
    Desactiva operar=0 en TODAS las tablas de estrategias descubiertas dinámicamente
    para una cuenta no operativa/concentradora, protegiendo filas con posición abierta.
    """
    deactivateNonRecommendedForAccount(dbSession, idCuenta, [], discoverStrategies())


def runStrategyOptimizer(strat: StrategyDefinition) -> Any:
    """Ejecuta el optimizador de una estrategia (soporta funciones síncronas y coroutines async)."""
    if not strat.runOptimizerFn:
        logger.info(f"ℹ️ [{strat.displayName}] Sin función optimizadora registrada; omitiendo paso.")
        return None
    fn = strat.runOptimizerFn
    sig = inspect.signature(fn)
    kwargs = {}
    if "applyToDb" in sig.parameters:
        kwargs["applyToDb"] = True
    if inspect.iscoroutinefunction(fn):
        return asyncio.run(fn(**kwargs))
    return fn(**kwargs)
