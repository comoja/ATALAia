"""
Servicio Centralizado de Días Festivos y Bloqueo de Entradas (holidayService.py)

Responsabilidades:
  1. Calcular algorítmicamente los días festivos bursátiles/bancarios de EE.UU. (NYSE + Federal)
     para cualquier año (incluyendo Viernes Santo vía algoritmo gregoriano de Pascua y reglas
     de observancia Sábado->Viernes / Domingo->Lunes).
  2. Mantener la tabla MySQL `dias_festivos` con un horizonte mínimo de 4 años hacia adelante
     (año actual + 4 años siguientes).
  3. Ejecutar la sincronización anual automática cada 1 de enero (vía systemd timer
     `atalaia-holidays-sync.timer` con Persistent=true).
  4. Proveer `isHolidayEntryBlocked(currentDt)` con caché en memoria (TTL 5 min) para bloquear
     NUEVAS entradas en todas las estrategias desde las 15:00 CST del día previo al festivo
     hasta las 02:00 CST del día posterior al festivo (apertura de Londres / normalización de liquidez).
     Las posiciones ya abiertas NO se cierran forzosamente: siguen su curso natural (TP/SL/TSL/BE/CAR).
"""

import os
import sys
import time
import logging
import argparse
import threading
from datetime import date, datetime, time as dt_time, timedelta
from typing import Dict, List, Optional, Tuple

import pytz
from sqlalchemy import text

# Asegurar raíz de ATALAia en sys.path
rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

logger = logging.getLogger("holidayService")

CST_TZ = pytz.timezone("America/Mexico_City")

# Ventana institucional de pausa en días festivos (hora CDMX / CST):
# - Inicio: 15:00 CST del día anterior al festivo (cierre contado NY previo al festivo)
# - Fin:    02:00 CST del día posterior al festivo (apertura Londres / retorno de liquidez interbancaria)
HOLIDAY_PAUSE_START_HOUR = 15
HOLIDAY_PAUSE_START_MINUTE = 0
HOLIDAY_PAUSE_END_HOUR = 2
HOLIDAY_PAUSE_END_MINUTE = 0

DEFAULT_HORIZON_YEARS = 4

_cacheLock = threading.Lock()
_cachedHolidays: Dict[date, str] = {}
_cacheLoadedAt: float = 0.0
_CACHE_TTL_SEC = 300.0


def _easterSunday(year: int) -> date:
    """Algoritmo gregoriano anónimo para calcular el Domingo de Pascua."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _observedDate(d: date) -> date:
    """Regla estándar de mercados EE.UU.: sábado -> viernes previo, domingo -> lunes siguiente."""
    wd = d.weekday()
    if wd == 5:  # Sábado
        return d - timedelta(days=1)
    if wd == 6:  # Domingo
        return d + timedelta(days=1)
    return d


def _nthWeekdayOfMonth(year: int, month: int, weekday: int, n: int) -> date:
    """Retorna el n-ésimo día de la semana (0=Lun..6=Dom) de un mes."""
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + 7 * (n - 1))


def _lastWeekdayOfMonth(year: int, month: int, weekday: int) -> date:
    """Retorna el último día de la semana (0=Lun..6=Dom) de un mes."""
    if month == 12:
        nextMonthFirst = date(year + 1, 1, 1)
    else:
        nextMonthFirst = date(year, month + 1, 1)
    lastDay = nextMonthFirst - timedelta(days=1)
    offset = (lastDay.weekday() - weekday) % 7
    return lastDay - timedelta(days=offset)


def computeUsMarketHolidaysForYear(year: int) -> List[Tuple[date, str, str]]:
    """
    Calcula los días festivos oficiales de mercado/bancos EE.UU. para un año dado.
    Retorna lista ordenada de tuplas (fecha, nombre, mercado).
    """
    goodFriday = _easterSunday(year) - timedelta(days=2)

    rawItems = [
        (_observedDate(date(year, 1, 1)), "New Year's Day", "US_NYSE"),
        (_nthWeekdayOfMonth(year, 1, 0, 3), "Martin Luther King Jr. Day", "US_NYSE"),
        (_nthWeekdayOfMonth(year, 2, 0, 3), "Presidents' Day", "US_NYSE"),
        (goodFriday, "Good Friday", "US_NYSE"),
        (_lastWeekdayOfMonth(year, 5, 0), "Memorial Day", "US_NYSE"),
        (_observedDate(date(year, 6, 19)), "Juneteenth National Independence Day", "US_NYSE"),
        (_observedDate(date(year, 7, 4)), "Independence Day", "US_NYSE"),
        (_nthWeekdayOfMonth(year, 9, 0, 1), "Labor Day", "US_NYSE"),
        (_nthWeekdayOfMonth(year, 10, 0, 2), "Columbus Day", "US_BANK"),
        (_observedDate(date(year, 11, 11)), "Veterans Day", "US_BANK"),
        (_nthWeekdayOfMonth(year, 11, 3, 4), "Thanksgiving Day", "US_NYSE"),
        (_observedDate(date(year, 12, 25)), "Christmas Day", "US_NYSE"),
    ]

    # Si el 1 de enero del año siguiente cae en sábado, su observancia cae el 31 de diciembre de este año
    nextNy = date(year + 1, 1, 1)
    if nextNy.weekday() == 5:
        rawItems.append((date(year, 12, 31), "New Year's Day (Observed)", "US_NYSE"))

    # Filtrar solo fechas que correspondan al año (evitando duplicados si el 31 dic ya se cubrió)
    dedup: Dict[date, Tuple[date, str, str]] = {}
    for dt, name, mkt in rawItems:
        if dt.year == year and dt not in dedup:
            dedup[dt] = (dt, name, mkt)

    return sorted(dedup.values(), key=lambda x: x[0])


def ensureHolidayTableAndSeed(yearsAhead: int = DEFAULT_HORIZON_YEARS, baseYear: Optional[int] = None) -> Dict[str, int]:
    """
    Crea la tabla `dias_festivos` si no existe y rellena los días festivos faltantes
    desde `baseYear` (año actual por defecto) hasta `baseYear + yearsAhead` (inclusive).
    Es 100% idempotente (INSERT IGNORE): nunca sobrescribe ediciones manuales del usuario.
    """
    from backend.database.models import SessionLocal

    nowYear = baseYear if baseYear is not None else datetime.now(CST_TZ).year
    targetYears = list(range(nowYear, nowYear + int(yearsAhead) + 1))

    inserted = 0
    totalActive = 0

    db = SessionLocal()
    try:
        db.execute(text("""
            CREATE TABLE IF NOT EXISTS dias_festivos (
                fecha DATE NOT NULL PRIMARY KEY,
                nombre VARCHAR(100) NOT NULL,
                mercado VARCHAR(30) NOT NULL DEFAULT 'US_NYSE',
                anio INT NOT NULL,
                activo TINYINT(1) NOT NULL DEFAULT 1,
                createdAt DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_dias_festivos_anio_activo (anio, activo)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """))
        db.commit()

        for yr in targetYears:
            holidays = computeUsMarketHolidaysForYear(yr)
            for dt, name, mkt in holidays:
                res = db.execute(text("""
                    INSERT IGNORE INTO dias_festivos (fecha, nombre, mercado, anio, activo)
                    VALUES (:f, :n, :m, :a, 1)
                """), {"f": dt.strftime("%Y-%m-%d"), "n": name, "m": mkt, "a": dt.year})
                inserted += int(res.rowcount or 0)

        db.commit()
        totalActive = int(db.execute(text(
            "SELECT COUNT(*) FROM dias_festivos WHERE activo = 1 AND anio >= :y"
        ), {"y": nowYear}).scalar() or 0)
    finally:
        db.close()

    # Invalidar caché en memoria tras actualizar BD
    invalidateHolidayCache()

    # Sincronizar automáticamente los festivos hacia la tabla `anuncios` (alto impacto)
    try:
        from backend.services.anunciosService import syncHolidaysToAnuncios
        syncHolidaysToAnuncios()
    except Exception as eAnn:
        logger.warning(f"⚠️ [holidayService] No se pudieron sincronizar festivos a anuncios: {eAnn}")

    logger.info(
        f"📅 [holidayService] Sincronización completada ({targetYears[0]}–{targetYears[-1]}): "
        f"{inserted} nuevos festivos insertados | {totalActive} festivos activos en horizonte."
    )
    return {"inserted": inserted, "totalActive": totalActive, "startYear": targetYears[0], "endYear": targetYears[-1]}


def invalidateHolidayCache() -> None:
    global _cacheLoadedAt
    with _cacheLock:
        _cacheLoadedAt = 0.0


def _loadHolidaysMap() -> Dict[date, str]:
    """Carga el mapa {fecha: nombre} desde `dias_festivos` con caché de 5 min y respaldo algorítmico."""
    global _cachedHolidays, _cacheLoadedAt
    nowTs = time.time()
    with _cacheLock:
        if _cachedHolidays and (nowTs - _cacheLoadedAt < _CACHE_TTL_SEC):
            return _cachedHolidays

    loaded: Dict[date, str] = {}
    try:
        from backend.database.models import SessionLocal
        db = SessionLocal()
        try:
            rows = db.execute(text("""
                SELECT fecha, nombre
                FROM dias_festivos
                WHERE activo = 1
                  AND fecha >= DATE_SUB(CURDATE(), INTERVAL 7 DAY)
                  AND fecha <= DATE_ADD(CURDATE(), INTERVAL 5 YEAR)
            """)).fetchall()
            for r in rows:
                fVal = r[0]
                if isinstance(fVal, datetime):
                    fVal = fVal.date()
                elif isinstance(fVal, str):
                    fVal = datetime.strptime(fVal[:10], "%Y-%m-%d").date()
                if isinstance(fVal, date):
                    loaded[fVal] = str(r[1] or "Día Festivo")
        finally:
            db.close()
    except Exception as e:
        logger.warning(f"⚠️ [holidayService] Error consultando tabla dias_festivos ({e}). Usando cálculo algorítmico.")

    if not loaded:
        curYr = datetime.now(CST_TZ).year
        for yr in range(curYr, curYr + DEFAULT_HORIZON_YEARS + 1):
            for dt, name, _ in computeUsMarketHolidaysForYear(yr):
                loaded[dt] = name

    with _cacheLock:
        _cachedHolidays = loaded
        _cacheLoadedAt = nowTs
        return _cachedHolidays


def getHolidaysList(yearsAhead: int = DEFAULT_HORIZON_YEARS) -> List[str]:
    """Retorna lista ordenada de fechas 'YYYY-MM-DD' activas en el horizonte de 4 años."""
    hMap = _loadHolidaysMap()
    curYr = datetime.now(CST_TZ).year
    maxYr = curYr + int(yearsAhead)
    return sorted(dt.strftime("%Y-%m-%d") for dt in hMap.keys() if curYr <= dt.year <= maxYr)


def isHolidayEntryBlocked(currentDt: Optional[datetime] = None) -> Tuple[bool, Optional[str]]:
    """
    Evalúa si el instante actual (CDMX / CST) cae dentro de la ventana de pausa de un día festivo:
      - Desde las 15:00 CST del día ANTERIOR al festivo (H - 1 15:00)
      - Hasta las 02:00 CST del día POSTERIOR al festivo (H + 1 02:00)

    Retorna (True, motivo_legible) si NO se deben abrir nuevas posiciones, o (False, None) si es hábil.
    NOTA: Este chequeo solo bloquea APERTURAS nuevas; las posiciones abiertas continúan su curso natural.
    """
    if currentDt is None:
        nowCst = datetime.now(CST_TZ).replace(tzinfo=None)
    else:
        if currentDt.tzinfo is not None:
            nowCst = currentDt.astimezone(CST_TZ).replace(tzinfo=None)
        else:
            nowCst = currentDt

    today = nowCst.date()
    holidays = _loadHolidaysMap()

    # Verificar el día anterior (por si aún estamos antes de las 02:00 CST post-festivo),
    # el día actual (todo el festivo) y el día siguiente (por si ya son >= 18:00 CST de la víspera).
    for deltaDays in (-1, 0, 1):
        candHoliday = today + timedelta(days=deltaDays)
        if candHoliday not in holidays:
            continue

        pauseStart = datetime.combine(
            candHoliday - timedelta(days=1),
            dt_time(HOLIDAY_PAUSE_START_HOUR, HOLIDAY_PAUSE_START_MINUTE),
        )
        pauseEnd = datetime.combine(
            candHoliday + timedelta(days=1),
            dt_time(HOLIDAY_PAUSE_END_HOUR, HOLIDAY_PAUSE_END_MINUTE),
        )

        if pauseStart <= nowCst < pauseEnd:
            hName = holidays[candHoliday]
            detail = (
                f"Día festivo {hName} ({candHoliday.strftime('%Y-%m-%d')}): "
                f"nuevas entradas pausadas de {pauseStart.strftime('%Y-%m-%d %H:%M')} "
                f"a {pauseEnd.strftime('%Y-%m-%d %H:%M')} CST"
            )
            return True, detail

    return False, None


HOLIDAY_EVE_CLOSE_HOUR = 14
HOLIDAY_EVE_CLOSE_MINUTE = 30


def isHolidayEveClosingWindow(currentDt: Optional[datetime] = None) -> bool:
    """
    Retorna True si estamos en la víspera (jueves >= 14:30 CDMX) de un día festivo
    que cae en VIERNES (ej. Navidad 25 dic en viernes, Viernes Santo, 4 de julio en viernes),
    o durante el viernes festivo mismo. Permite ejecutar el cierre preventivo antes de que
    el broker cierre por el puente de 3 días.
    """
    if currentDt is None:
        nowCst = datetime.now(CST_TZ).replace(tzinfo=None)
    else:
        if currentDt.tzinfo is not None:
            nowCst = currentDt.astimezone(CST_TZ).replace(tzinfo=None)
        else:
            nowCst = currentDt

    today = nowCst.date()
    wd = today.weekday()  # 3=Jueves, 4=Viernes
    holidays = _loadHolidaysMap()

    # Jueves >= 14:30 CDMX cuando el viernes siguiente es festivo oficial
    if wd == 3 and (today + timedelta(days=1)) in holidays:
        if (nowCst.hour, nowCst.minute) >= (HOLIDAY_EVE_CLOSE_HOUR, HOLIDAY_EVE_CLOSE_MINUTE):
            return True

    # Viernes festivo oficial completo
    if wd == 4 and today in holidays:
        return True

    return False


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] [holidayService] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    parser = argparse.ArgumentParser(description="Sincronizador anual de días festivos ATALA.ia (horizonte 4 años)")
    parser.add_argument("--sync", action="store_true", help="Crea tabla dias_festivos y rellena los próximos 4 años")
    parser.add_argument("--years", type=int, default=DEFAULT_HORIZON_YEARS, help="Años hacia adelante a garantizar (default: 4)")
    parser.add_argument("--check", action="store_true", help="Verifica si hoy/ahora está en pausa por día festivo")
    args = parser.parse_args()

    if args.sync or (not args.check):
        res = ensureHolidayTableAndSeed(yearsAhead=args.years)
        print(f"SYNC_OK: {res}")

    if args.check:
        blocked, reason = isHolidayEntryBlocked()
        print(f"BLOCKED={blocked} | REASON={reason}")


if __name__ == "__main__":
    main()
