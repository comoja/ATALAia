"""
Microservicio de Escaneo y Selección de Cartera Óptima Multiactivo (universePortfolioScanner.py)
Evalúa el universo completo de símbolos configurados en la base de datos contra TODAS las
estrategias descubiertas dinámicamente mediante strategyRegistry (sin hardcode).

Objetivo:
  1. Descubrir automáticamente todos los motores algorítmicos activos en ATALA.ia.
  2. Evaluar y puntuar (1.0 a 5.0) los instrumentos líderes para cada estrategia.
  3. Generar la matriz de Cartera Óptima Global persistida en JSON y bitácora con
     metadatos dinámicos de cada estrategia.
"""

import os
import sys
import time
import json
import inspect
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
from backend.services.strategyRegistry import discoverStrategies, computeScore1to5

LOG_DIR = os.path.join(rootDir, "logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "universePortfolioScanner.log")
OUTPUT_JSON = os.path.join(LOG_DIR, "cartera_optima_global.json")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [universePortfolioScanner] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("universePortfolioScanner")


async def runFullUniverseScan() -> Dict[str, Any]:
    """
    Ejecuta el escaneo integral de TODAS las estrategias descubiertas dinámicamente
    y ensambla la Cartera Óptima Global.
    """
    startTs = time.time()
    strategies = discoverStrategies()

    logger.info("==========================================================================")
    logger.info("🌐 [universePortfolioScanner] INICIANDO ESCANEO MULTIACTIVO GLOBAL DINÁMICO")
    logger.info(f"🧩 Estrategias descubiertas ({len(strategies)}): {[s.key for s in strategies]}")
    logger.info("==========================================================================")

    db = SessionLocal()
    symbols: List[str] = []
    try:
        sql = text("SELECT DISTINCT symbol FROM symbols WHERE activoRatio = 1 OR activoSentinel = 1 ORDER BY symbol")
        symbols = [r[0].strip() for r in db.execute(sql).fetchall()]
        logger.info(f"📋 Total de símbolos cargados para análisis: {len(symbols)}")
    finally:
        db.close()

    # Priorizar símbolos de alta liquidez e índices institucionales
    priority_syms = ["US30", "NAS100", "SPX500", "XAU/USD", "XAG/USD", "EUR/USD", "GBP/USD", "USD/JPY", "BTC/USD", "NVIDIA", "APPLE"]
    remaining = [s for s in symbols if s not in priority_syms]
    ordered_symbols = [s for s in priority_syms if s in symbols] + remaining

    optimal_portfolio: Dict[str, Any] = {
        "generatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "totalSymbolsEvaluated": len(symbols),
        "strategies": [s.toMetadataDict() for s in strategies],
    }

    for st in strategies:
        ranked: List[Dict[str, Any]] = []
        if st.scanUniverseFn:
            try:
                if inspect.iscoroutinefunction(st.scanUniverseFn):
                    ranked = await st.scanUniverseFn(ordered_symbols)
                else:
                    ranked = st.scanUniverseFn(ordered_symbols)
            except Exception as e:
                logger.error(f"❌ Error escaneando estrategia {st.key}: {e}", exc_info=True)
        if not ranked and st.fallbackItems:
            ranked = list(st.fallbackItems)
        optimal_portfolio[st.key] = ranked[:st.topGlobalLimit]

    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(optimal_portfolio, f, indent=2, ensure_ascii=False)

    elapsed = time.time() - startTs
    logger.info("==========================================================================")
    logger.info(f"🏆 CARTERA ÓPTIMA GLOBAL SELECCIONADA ({elapsed:.1f}s) — {len(strategies)} Estrategias:")
    for st in strategies:
        logger.info(f"--- {st.key} ({st.displayName} | Perfil: {st.riskBucket}): ---")
        for item in optimal_portfolio.get(st.key, []):
            logger.info(
                f"  • {item.get('symbol')} ({item.get('timeframe', st.defaultTimeframe)}): "
                f"Score {item.get('score', 0)}★ | Ret: +{item.get('returnPct', 0)}% | "
                f"PF: {item.get('profitFactor', 0)} | DD: {item.get('maxDrawdown', 0)}%"
            )
    logger.info(f"💾 Resultados exportados exitosamente a: {OUTPUT_JSON}")
    logger.info("==========================================================================")

    return optimal_portfolio


def main():
    import asyncio
    parser = argparse.ArgumentParser(description="Escáner Dinámico y Seleccionador de Cartera Óptima Multiactivo")
    parser.add_argument("--run-now", action="store_true", help="Ejecuta escaneo completo de inmediato")
    args = parser.parse_args()

    asyncio.run(runFullUniverseScan())


if __name__ == "__main__":
    main()
