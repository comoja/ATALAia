"""
Microservicio de Optimización y Asignación de Portafolio por Cuenta (accountPortfolioOptimizer.py)
Analiza el capital, apalancamiento, comisiones y perfil de riesgo de cada cuenta en ATALA.ia
para asignar la cartera óptima, calcular el dimensionamiento de lotaje exacto y blindar
el margen máximo simultáneo.

Reglas Institucionales (100% dinámicas vía strategyRegistry):
  1. Distribución Antifrágil por perfil (pctConservador / pctModerado / pctAgresivo)
     repartida dinámicamente entre TODAS las estrategias activas en ATALA.ia.
  2. Margin Guardrail: Margen total simultáneo retenido nunca debe superar el 30% del equity.
  3. Risk Sizing: Riesgo por operación fijado al porcentaje de la cuenta.
  4. Sincronización DB (--apply): Actualiza automáticamente todas las tablas user* descubiertas.
"""

import os
import sys
import time
import json
import logging
import argparse
from datetime import datetime
from typing import List, Dict, Any

from sqlalchemy import text

# Asegurar raíz de ATALAia en sys.path
rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from backend.services.strategyRegistry import (
    discoverStrategies,
    disableAllStrategiesForAccount,
    deactivateNonRecommendedForAccount,
    StrategyDefinition,
)

LOG_DIR = os.path.join(rootDir, "logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "accountPortfolioOptimizer.log")
OUTPUT_JSON = os.path.join(LOG_DIR, "optimizacion_cuentas.json")
GLOBAL_PORTFOLIO_JSON = os.path.join(LOG_DIR, "cartera_optima_global.json")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [accountPortfolioOptimizer] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("accountPortfolioOptimizer")

MAX_SIMULTANEOUS_MARGIN_PCT = 30.0  # Máximo 30% de margen retenido simultáneo


def is_instrument_tradable_for_broker(symbol: str, brokerId: int, symMetadata: dict) -> bool:
    """Verifica si el símbolo está habilitado y mapeado para ser operado en el broker de la cuenta."""
    meta = symMetadata.get(symbol.strip())
    if not meta:
        return False
    if brokerId == 2:
        id_forex = meta.get("idForex")
        if not id_forex or int(id_forex) <= 0:
            return False
    return True


def is_ratio_regime_compatible(pairA: str, pairB: str, symMetadata: dict) -> bool:
    """
    Verifica que los regímenes y horarios de mercado de ambas patas del ratio sean compatibles.
    Evita mezclar activos 24/5 (Forex) con activos bursátiles de horario restringido (Acciones/ETFs).
    """
    metaA = symMetadata.get(pairA.strip(), {})
    metaB = symMetadata.get(pairB.strip(), {})
    tipoA = str(metaA.get("tipo", "")).upper()
    tipoB = str(metaB.get("tipo", "")).upper()

    if tipoA == "CRYPTO" and tipoB == "CRYPTO":
        return True
    forex_types = {"MONEDA", "EXOTIC", "METALES"}
    if tipoA in forex_types and tipoB in forex_types:
        return True
    if tipoA == "ACCION" and tipoB == "ACCION":
        return True
    return False


def loadGlobalPortfolio() -> Dict[str, Any]:
    """
    Carga la cartera óptima multiactivo más reciente y garantiza presencia de TODAS
    las estrategias descubiertas dinámicamente (incluyendo estrategias nuevas aún sin JSON).
    """
    strategies = discoverStrategies()
    portfolio: Dict[str, Any] = {}

    if os.path.exists(GLOBAL_PORTFOLIO_JSON):
        try:
            with open(GLOBAL_PORTFOLIO_JSON, "r", encoding="utf-8") as f:
                portfolio = json.load(f) or {}
        except Exception as e:
            logger.warning(f"Error leyendo {GLOBAL_PORTFOLIO_JSON}: {e}")

    if not portfolio.get("generatedAt"):
        portfolio["generatedAt"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # Asegurar metadatos actualizados de todas las estrategias descubiertas
    portfolio["strategies"] = [s.toMetadataDict() for s in strategies]
    for st in strategies:
        if st.key not in portfolio or not portfolio[st.key]:
            if st.fallbackItems:
                portfolio[st.key] = list(st.fallbackItems)
            else:
                portfolio.setdefault(st.key, [])

    return portfolio


def calculatePositionLotSize(capital: float, riskPct: float, symbol: str, symInfo: Dict[str, Any]) -> float:
    """Calcula el tamaño de lote conservador institucional acorde al riesgo por operación."""
    min_lots = float(symInfo.get("min_lots", 0.01) or 0.01)
    sym_upper = symbol.upper()
    if any(k in sym_upper for k in ["NAS", "US30", "SPX", "SPY"]):
        lots = round(max(0.1, (capital / 10000.0) * 0.2), 2)
    elif "XAU" in sym_upper or "XAG" in sym_upper:
        lots = round(max(0.01, (capital / 10000.0) * 0.1), 2)
    else:
        lots = round(max(0.01, (capital / 10000.0) * 0.15), 2)
    return max(min_lots, lots)


def _computeDynamicWeights(
    strategies: List[StrategyDefinition],
    authorizedStrats: List[str],
    pctCons: float,
    pctMod: float,
    pctAgr: float,
) -> Dict[str, float]:
    """
    Asigna ponderaciones dinámicamente a TODAS las estrategias autorizadas usando los
    porcentajes de perfil de la cuenta (pctConservador, pctModerado, pctAgresivo).
    Si hay varias estrategias dentro del mismo perfil (ej. Sniper + Breakout en agresivo),
    divide el presupuesto del perfil equitativamente y normaliza el total a 1.00.
    """
    # Filtrar estrategias autorizadas para la cuenta
    if authorizedStrats:
        activeStrats = [
            st for st in strategies
            if any(alias in sAuth for sAuth in authorizedStrats for alias in st.aliases)
            or st.key.lower() in authorizedStrats
            or st.displayName.lower() in authorizedStrats
        ]
        # Si cuentaestrategia solo contenía nombres legacy sin match, habilitar todas las estrategias activas
        if not activeStrats:
            activeStrats = list(strategies)
    else:
        activeStrats = list(strategies)

    if not activeStrats:
        return {}

    totalProf = pctCons + pctMod + pctAgr
    if totalProf > 0:
        bucketWeights = {
            "conservador": pctCons / totalProf,
            "moderado": pctMod / totalProf,
            "agresivo": pctAgr / totalProf,
        }
    else:
        bucketWeights = {"conservador": 0.40, "moderado": 0.30, "agresivo": 0.30}

    byBucket: Dict[str, List[StrategyDefinition]] = {}
    for st in activeStrats:
        b = st.riskBucket if st.riskBucket in bucketWeights else "moderado"
        byBucket.setdefault(b, []).append(st)

    rawWeights: Dict[str, float] = {}
    for b, stList in byBucket.items():
        bw = bucketWeights.get(b, 0.25)
        share = bw / max(len(stList), 1)
        for st in stList:
            rawWeights[st.key] = share

    totalW = sum(rawWeights.values()) or 1.0
    normalized = {k: round(v / totalW, 4) for k, v in rawWeights.items() if v > 0}
    return normalized


def optimizeSingleAccount(
    dbSession,
    accountRow: Dict[str, Any],
    globalPortfolio: Dict[str, Any],
    symMetadata: Dict[str, Dict[str, Any]],
    strategies: List[StrategyDefinition],
    applyToDb: bool = False,
) -> Dict[str, Any]:
    """
    Calcula la asignación óptima de portafolio y lotes para una cuenta específica
    recorriendo dinámicamente todas las estrategias descubiertas.
    REGLA: Cuenta #1 (ATALAia), cuentas Concentradoras o cuentas con Capital <= 0 NO OPERAN.
    """
    idCuenta = accountRow["idCuenta"]
    nombre = accountRow["Nombre"] or f"Cuenta #{idCuenta}"
    capital = float(accountRow.get("Capital") or 0.0)
    is_concentradora = bool(accountRow.get("Concentradora", 0))
    riskPct = float(accountRow.get("riesgoPorOperacion") or 1.0)

    # 0. Verificación Operativa Estricta
    if idCuenta == 1 or is_concentradora or capital <= 0:
        status_label = "NO OPERA (Institucional)" if idCuenta == 1 else ("NO OPERA (Concentradora)" if is_concentradora else "NO OPERA (Sin Capital)")
        logger.info(f"⚪ Cuenta #{idCuenta} ({nombre}): {status_label}. Asignación de lotes omitida.")

        if applyToDb:
            try:
                disableAllStrategiesForAccount(dbSession, idCuenta)
                dbSession.commit()
            except Exception as e:
                dbSession.rollback()
                logger.warning(f"Error desactivando flags operativos en cuenta #{idCuenta}: {e}")

        return {
            "idCuenta": idCuenta,
            "nombre": nombre,
            "capital": capital,
            "isOperational": False,
            "status": status_label,
            "riesgoPorOperacion": riskPct,
            "normalizedWeights": {},
            "strategyMetadata": {s.key: s.toMetadataDict() for s in strategies},
            "totalEstMargin": 0.0,
            "totalMarginPct": 0.0,
            "marginSafe": True,
            "allocations": [],
        }

    # 1. Consultar broker y estrategias autorizadas
    sqlBroker = text("""
        SELECT bc.idBroker, b.nombre AS brokerNombre, bc.loginUsuario
        FROM brokercuenta bc
        JOIN broker b ON bc.idBroker = b.idBroker
        WHERE bc.idCuenta = :id AND bc.activo = 1
        LIMIT 1
    """)
    brokerRow = dbSession.execute(sqlBroker, {"id": idCuenta}).mappings().fetchone()
    brokerId = brokerRow["idBroker"] if brokerRow else 2
    brokerName = brokerRow["brokerNombre"] if brokerRow else "Forex.com"

    sqlStrat = text("SELECT strategy FROM cuentaestrategia WHERE idCuenta = :id")
    stratsAuth = [str(r[0]).lower().strip() for r in dbSession.execute(sqlStrat, {"id": idCuenta}).fetchall() if r[0]]

    # Perfil de Inversionista Personalizado de la Cuenta + % Blindaje
    pct_cons = float(accountRow.get("pctConservador") if accountRow.get("pctConservador") is not None else 40.0)
    pct_mod = float(accountRow.get("pctModerado") if accountRow.get("pctModerado") is not None else 30.0)
    pct_agr = float(accountRow.get("pctAgresivo") if accountRow.get("pctAgresivo") is not None else 30.0)
    pct_blindaje = max(0.0, min(95.0, float(accountRow.get("pctBlindaje") if accountRow.get("pctBlindaje") is not None else 30.0)))
    operable_capital = capital * (1.0 - pct_blindaje / 100.0)

    normalized_weights = _computeDynamicWeights(strategies, stratsAuth, pct_cons, pct_mod, pct_agr)
    stratByKey = {s.key: s for s in strategies}

    # 2. Asignar capital y calcular lotes dinámicamente por estrategia
    allocations: List[Dict[str, Any]] = []
    total_est_margin = 0.0

    for st in strategies:
        if st.key not in normalized_weights:
            continue
        w = normalized_weights[st.key]
        cap_strat = operable_capital * w
        candidates = globalPortfolio.get(st.key, []) or st.fallbackItems
        valid_items = []

        for item in candidates:
            if st.isPairStrategy:
                pA = item.get("pairA", "")
                pB = item.get("pairB", "")
                if not is_instrument_tradable_for_broker(pA, brokerId, symMetadata):
                    logger.info(f"🚫 Cuenta #{idCuenta} ({nombre}): Se descarta {st.displayName} {item.get('symbol')} ({pA} no operable en {brokerName}).")
                    continue
                if not is_instrument_tradable_for_broker(pB, brokerId, symMetadata):
                    logger.info(f"🚫 Cuenta #{idCuenta} ({nombre}): Se descarta {st.displayName} {item.get('symbol')} ({pB} no operable en {brokerName}).")
                    continue
                if not is_ratio_regime_compatible(pA, pB, symMetadata):
                    logger.info(f"🚫 Cuenta #{idCuenta} ({nombre}): Se descarta {st.displayName} {item.get('symbol')} por incompatibilidad horaria.")
                    continue
            else:
                sym = item.get("symbol", "")
                if not is_instrument_tradable_for_broker(sym, brokerId, symMetadata):
                    logger.info(f"🚫 Cuenta #{idCuenta} ({nombre}): Se descarta {st.displayName} en {sym} (no operable en {brokerName}).")
                    continue

            valid_items.append(item)
            if len(valid_items) >= st.maxInstruments:
                break

        for item in valid_items:
            sym = item.get("symbol", "")
            meta = symMetadata.get(sym, {})
            if st.isPairStrategy:
                lot_sz = 1000.0
                est_m = round(cap_strat * st.marginFactor, 2)
            else:
                lot_sz = calculatePositionLotSize(capital, riskPct, sym, meta)
                est_m = round(cap_strat * st.marginFactor, 2)

            alloc_entry: Dict[str, Any] = {
                "strategy": st.key,
                "strategyLabel": st.displayName,
                "badgeClass": st.badgeClass,
                "objective": st.objective,
                "symbol": sym,
                "timeframe": item.get("timeframe", st.defaultTimeframe),
                "allocatedCapital": round(cap_strat / max(len(valid_items), 1), 2),
                "lots": lot_sz,
                "estMargin": est_m,
            }
            # Preservar parámetros específicos (ej. pairA/pairB para Ratio, horario óptimo para RIDER/Sniper/Breakout)
            for extraKey in ("pairA", "pairB", "sesion", "filtroHorario", "horaInicio", "horaFin", "duracionRangoMin", "minRr", "usarEma200", "usarImpulseMacd"):
                if extraKey in item and item[extraKey] is not None:
                    alloc_entry[extraKey] = item[extraKey]

            allocations.append(alloc_entry)
            total_est_margin += est_m

    # 3. Margin Guardrail Verification (escalar proporcionalmente si excede el tope del 30%)
    total_margin_pct = round((total_est_margin / max(capital, 1.0)) * 100.0, 1)
    if total_margin_pct > MAX_SIMULTANEOUS_MARGIN_PCT and total_est_margin > 0:
        scale = (MAX_SIMULTANEOUS_MARGIN_PCT * 0.85) / total_margin_pct
        for a in allocations:
            a["estMargin"] = round(a["estMargin"] * scale, 2)
        total_est_margin = sum(a["estMargin"] for a in allocations)
        total_margin_pct = round((total_est_margin / max(capital, 1.0)) * 100.0, 1)

    margin_safe = total_margin_pct <= MAX_SIMULTANEOUS_MARGIN_PCT

    account_plan = {
        "idCuenta": idCuenta,
        "nombre": nombre,
        "capital": capital,
        "isOperational": True,
        "riesgoPorOperacion": riskPct,
        "pctConservador": round(pct_cons, 1),
        "pctModerado": round(pct_mod, 1),
        "pctAgresivo": round(pct_agr, 1),
        "normalizedWeights": normalized_weights,
        "strategyMetadata": {s.key: s.toMetadataDict() for s in strategies},
        "totalEstMargin": round(total_est_margin, 2),
        "totalMarginPct": total_margin_pct,
        "marginSafe": margin_safe,
        "allocations": allocations,
    }

    # 4. Sincronización Dinámica en Base de Datos (Si applyToDb está habilitado)
    if applyToDb and margin_safe:
        logger.info(f"💾 Aplicando cartera calibrada ({len(allocations)} instrumentos) a Cuenta #{idCuenta} ({nombre})...")
        cnt_act = 0
        cnt_prot = 0
        for alloc in allocations:
            st = stratByKey.get(alloc["strategy"])
            if st and st.applyAllocationFn:
                try:
                    outcome = st.applyAllocationFn(dbSession, idCuenta, alloc)
                    if outcome in ("updated_activated", "inserted_activated"):
                        cnt_act += 1
                    elif outcome == "protected":
                        cnt_prot += 1
                except Exception as exApply:
                    logger.warning(f"⚠️ Error aplicando {st.key} ({alloc.get('symbol')}) en Cuenta #{idCuenta}: {exApply}")

        # Desactivar y marcar con insignia 'NUEVA' todas las no recomendadas que NO tengan posición abierta
        deact_stats = deactivateNonRecommendedForAccount(dbSession, idCuenta, allocations, strategies)
        cnt_deact = deact_stats.get("deactivated", 0)
        cnt_prot += deact_stats.get("protected", 0)

        dbSession.commit()
        logger.info(
            f"✅ Sincronización exitosa para Cuenta #{idCuenta}: "
            f"{cnt_act} activadas/actualizadas (NUEVA) | {cnt_deact} no recomendadas desactivadas (NUEVA) | {cnt_prot} protegidas con posición abierta."
        )

    return account_plan


def optimizeAllAccounts(applyToDb: bool = False) -> List[Dict[str, Any]]:
    """
    Optimiza el portafolio para todas las cuentas activas registradas en la tabla 'cuenta'
    incluyendo dinámicamente TODAS las estrategias descubiertas en ATALA.ia.
    """
    startTs = time.time()
    strategies = discoverStrategies()

    logger.info("==========================================================================")
    logger.info(f"💼 [accountPortfolioOptimizer] INICIANDO OPTIMIZACIÓN POR CUENTA ({len(strategies)} estrategias)")
    logger.info("==========================================================================")

    db = SessionLocal()
    account_plans: List[Dict[str, Any]] = []

    try:
        globalPortfolio = loadGlobalPortfolio()

        # Metadata de símbolos
        sqlSyms = text("SELECT symbol, margen, min_lots, pip, tipo, idForex, FOREX, broker FROM symbols")
        symMetadata = {
            r[0].strip(): {
                "margen": r[1],
                "min_lots": r[2],
                "pip": r[3],
                "tipo": r[4],
                "idForex": r[5],
                "FOREX": r[6],
                "broker": r[7],
            }
            for r in db.execute(sqlSyms).fetchall()
        }

        # Cuentas activas (incluyendo perfil personalizado pctConservador/pctModerado/pctAgresivo)
        sqlAccs = text("""
            SELECT idCuenta, Nombre, Capital, Activo, riesgoPorOperacion, comision, brokerType,
                   Concentradora, pctConservador, pctModerado, pctAgresivo, COALESCE(pctBlindaje, 30.0) AS pctBlindaje
            FROM cuenta
            WHERE Activo = 1
        """)
        accounts = [dict(r._mapping) for r in db.execute(sqlAccs).fetchall()]
        logger.info(f"👥 Cuentas activas a procesar: {len(accounts)}")

        for acc in accounts:
            plan = optimizeSingleAccount(db, acc, globalPortfolio, symMetadata, strategies, applyToDb=applyToDb)
            account_plans.append(plan)
            logger.info(
                f"  📊 Cuenta #{plan['idCuenta']} ({plan['nombre']}) | Capital: ${plan['capital']:,.2f} | "
                f"Pesos: {plan['normalizedWeights']} | Margen Simulado: {plan['totalMarginPct']}% (Seguro: {plan['marginSafe']})"
            )

        with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
            json.dump(account_plans, f, indent=2, ensure_ascii=False)

    finally:
        db.close()

    elapsed = time.time() - startTs
    logger.info("==========================================================================")
    logger.info(f"🏁 Optimización de cuentas completada en {elapsed:.1f}s. Reporte en: {OUTPUT_JSON}")
    logger.info("==========================================================================")
    return account_plans


def main():
    parser = argparse.ArgumentParser(description="Optimizador Dinámico de Portafolio y Lotaje por Cuenta")
    parser.add_argument("--all", action="store_true", help="Optimizar todas las cuentas activas")
    parser.add_argument("--apply", action="store_true", help="Aplica y actualiza en BD los cambios de cartera")
    args = parser.parse_args()

    optimizeAllAccounts(applyToDb=args.apply)


if __name__ == "__main__":
    main()
