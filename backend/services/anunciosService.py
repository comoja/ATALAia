"""
Servicio de Anuncios para la Barra Deslizante tipo BMV (anunciosService.py)

Gestiona la tabla MySQL `anuncios`:
  - fechaInicio (DATETIME): instante desde el cual se muestra el anuncio.
  - fechaFin    (DATETIME): instante hasta el cual se muestra el anuncio.
  - mensaje     (VARCHAR(255)): texto del anuncio (límite funcional 200 caracteres).
  - usuario     (VARCHAR(80)): usuario que lo creó, o 'automatico' para eventos del sistema.
  - impacto     (VARCHAR(20)): color hexadecimal según impacto:
      * Bajo impacto   -> '#16a34a' (verde)
      * Medio impacto  -> '#ea580c' (naranja)
      * Alto impacto   -> '#dc2626' (rojo) — siempre usado para días festivos.
  - sourceKey   (VARCHAR(120) UNIQUE NULL): llave idempotente para sincronización automática
      ('HOLIDAY:YYYY-MM-DD', 'ECON:<id>', 'SYMBOL:<sym>:<YYYY-MM-DD>').
"""

import os
import re
import sys
import time
import logging
import threading
from datetime import date, datetime, time as dt_time, timedelta
from typing import Any, Dict, List, Optional, Tuple

import pytz
from sqlalchemy import text

rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

logger = logging.getLogger("anunciosService")

CST_TZ = pytz.timezone("America/Mexico_City")

IMPACT_COLOR_LOW = "#16a34a"     # Verde (Bajo impacto)
IMPACT_COLOR_MEDIUM = "#ea580c"  # Naranja (Mediano impacto)
IMPACT_COLOR_HIGH = "#dc2626"    # Rojo (Alto impacto / Festivos)

MAX_MENSAJE_LEN = 200

_PAIS_CODE_MAP = {
    "ALL": "ALL", "GLOBAL": "ALL", "ONU": "ALL", "UN": "ALL",
    "US": "US", "USA": "US", "USD": "US", "US_NYSE": "US", "NYSE": "US", "NASDAQ": "US", "AMEX": "US",
    "MX": "MX", "MEX": "MX", "MXN": "MX", "BMV": "MX", "MX_BMV": "MX",
    "EU": "EU", "EUR": "EU", "EURO": "EU", "EZ": "EU",
    "GB": "GB", "UK": "GB", "GBP": "GB",
    "CA": "CA", "CAN": "CA", "CAD": "CA",
    "JP": "JP", "JPN": "JP", "JPY": "JP",
    "AU": "AU", "AUS": "AU", "AUD": "AU",
    "NZ": "NZ", "NZL": "NZ", "NZD": "NZ",
    "CH": "CH", "CHE": "CH", "CHF": "CH",
    "CN": "CN", "CHN": "CN", "CNY": "CN", "CNH": "CN",
}

_HOLIDAY_ES_MAP = {
    "new year's day": "Año Nuevo",
    "new year's day (observed)": "Año Nuevo (Observado)",
    "martin luther king jr. day": "Día de Martin Luther King Jr.",
    "presidents' day": "Día de los Presidentes",
    "good friday": "Viernes Santo",
    "memorial day": "Día de los Caídos",
    "juneteenth national independence day": "Día de la Emancipación (Juneteenth)",
    "independence day": "Día de la Independencia",
    "labor day": "Día del Trabajo",
    "columbus day": "Día de la Raza (Columbus Day)",
    "veterans day": "Día de los Veteranos",
    "thanksgiving day": "Día de Acción de Gracias",
    "christmas day": "Navidad",
}

_ECON_TITLE_ES_MAP = {
    "advance gdp price index q/q": "Índice de Precios del PIB Preliminar (t/t)",
    "advance gdp q/q": "PIB Preliminar (t/t)",
    "annual budget release": "Publicación del Presupuesto Anual",
    "autumn forecast statement": "Informe de Previsiones de Otoño",
    "average earnings index 3m/y": "Índice de Ingresos Promedio (3m/a)",
    "average hourly earnings m/m": "Ingresos Promedio por Hora (m/m)",
    "bank of canada rate decision": "Decisión de Tasa del Banco de Canadá",
    "boc gov macklem speaks": "Discurso del Gobernador del BOC Macklem",
    "boc monetary policy report": "Informe de Política Monetaria del BOC",
    "boc press conference": "Conferencia de Prensa del BOC",
    "boc rate statement": "Comunicado de Tasas del BOC",
    "boe gov bailey speaks": "Discurso del Gobernador del BOE Bailey",
    "boe interest rate decision": "Decisión de Tasa de Interés del BOE",
    "boe monetary policy report": "Informe de Política Monetaria del BOE",
    "boj gov ueda speaks": "Discurso del Gobernador del BOJ Ueda",
    "boj monetary policy meeting minutes": "Minutas de Política Monetaria del BOJ",
    "boj outlook report": "Informe de Perspectivas del BOJ",
    "boj policy rate": "Tasa de Política Monetaria del BOJ",
    "boj press conference": "Conferencia de Prensa del BOJ",
    "cash rate": "Tasa de Efectivo",
    "cb consumer confidence": "Confianza del Consumidor (CB)",
    "common cpi y/y": "IPC Común (a/a)",
    "congressional elections": "Elecciones Legislativas",
    "core cpi flash estimate y/y": "IPC Subyacente Preliminar (a/a)",
    "core cpi m/m": "IPC Subyacente (m/m)",
    "core cpi y/y": "IPC Subyacente (a/a)",
    "core pce price index m/m": "Índice de Precios PCE Subyacente (m/m)",
    "core ppi m/m": "IPP Subyacente (m/m)",
    "core retail sales m/m": "Ventas Minoristas Subyacentes (m/m)",
    "cpi flash estimate y/y": "IPC Preliminar (a/a)",
    "cpi m/m": "IPC (m/m)",
    "cpi q/q": "IPC (t/t)",
    "cpi y/y": "IPC (a/a)",
    "ecb financial stability review": "Informe de Estabilidad Financiera del BCE",
    "ecb monetary policy statement": "Comunicado de Política Monetaria del BCE",
    "ecb president lagarde speaks": "Discurso de la Presidenta del BCE Lagarde",
    "ecb press conference": "Conferencia de Prensa del BCE",
    "employment change": "Cambio en el Empleo",
    "employment change q/q": "Cambio en el Empleo (t/t)",
    "employment cost index q/q": "Índice de Costo Laboral (t/t)",
    "eu economic summit": "Cumbre Económica de la UE",
    "eurozone cpi flash estimate yoy": "IPC Preliminar de la Eurozona (a/a)",
    "fed chairman warsh speaks": "Discurso del Presidente de la Fed Warsh",
    "federal funds rate": "Tasa de Fondos Federales (Fed)",
    "flash manufacturing pmi": "PMI Manufacturero Preliminar",
    "flash services pmi": "PMI de Servicios Preliminar",
    "fomc economic projections": "Proyecciones Económicas del FOMC",
    "fomc interest rate decision": "Decisión de Tasa de Interés del FOMC",
    "fomc meeting minutes": "Minutas de la Reunión del FOMC",
    "fomc member waller speaks": "Discurso del Miembro del FOMC Waller",
    "fomc press conference": "Conferencia de Prensa del FOMC",
    "fomc statement": "Comunicado del FOMC",
    "french flash manufacturing pmi": "PMI Manufacturero Preliminar de Francia",
    "french flash services pmi": "PMI de Servicios Preliminar de Francia",
    "gdp m/m": "PIB (m/m)",
    "gdp q/q": "PIB (t/t)",
    "german flash manufacturing pmi": "PMI Manufacturero Preliminar de Alemania",
    "german flash services pmi": "PMI de Servicios Preliminar de Alemania",
    "german prelim cpi m/m": "IPC Preliminar de Alemania (m/m)",
    "german prelim gdp q/q": "PIB Preliminar de Alemania (t/t)",
    "german zew economic sentiment": "Sentimiento Económico ZEW de Alemania",
    "inflation expectations q/q": "Expectativas de Inflación (t/t)",
    "ism manufacturing pmi": "PMI Manufacturero ISM",
    "ism services pmi": "PMI de Servicios ISM",
    "ivey pmi": "PMI Ivey",
    "jolts job openings": "Ofertas de Empleo JOLTS",
    "main refinancing rate": "Tasa Principal de Refinanciación (BCE)",
    "median cpi y/y": "IPC Mediano (a/a)",
    "monetary policy report hearings": "Audiencias del Informe de Política Monetaria",
    "monetary policy statement": "Comunicado de Política Monetaria",
    "monetary policy summary": "Resumen de Política Monetaria",
    "mpc official bank rate votes": "Votación de Tasas del Comité (MPC)",
    "non-farm employment change": "Nóminas No Agrícolas (NFP)",
    "official bank rate": "Tasa Bancaria Oficial",
    "official cash rate": "Tasa Oficial de Efectivo",
    "opec meetings": "Reuniones de la OPEP",
    "opec-jmmc meetings": "Reuniones OPEP-JMMC",
    "overnight rate": "Tasa Interbancaria a Un Día",
    "parliamentary elections": "Elecciones Parlamentarias",
    "philly fed manufacturing index": "Índice Manufacturero de la Fed de Filadelfia",
    "ppi m/m": "IPP (m/m)",
    "prelim gdp price index q/q": "Índice de Precios del PIB Preliminar (t/t)",
    "prelim gdp q/q": "PIB Preliminar (t/t)",
    "prelim uom consumer sentiment": "Confianza del Consumidor U. de Michigan (Prelim.)",
    "prelim uom inflation expectations": "Expectativas de Inflación U. de Michigan (Prelim.)",
    "president trump speaks": "Discurso del Presidente Trump",
    "rba gov bullock speaks": "Discurso de la Gobernadora del RBA Bullock",
    "rba interest rate decision": "Decisión de Tasa de Interés del RBA",
    "rba monetary policy statement": "Comunicado de Política Monetaria del RBA",
    "rba press conference": "Conferencia de Prensa del RBA",
    "rba rate statement": "Comunicado de Tasas del RBA",
    "rbnz gov breman speaks": "Discurso de la Gobernadora del RBNZ Breman",
    "rbnz monetary policy statement": "Comunicado de Política Monetaria del RBNZ",
    "rbnz official cash rate": "Tasa Oficial de Efectivo del RBNZ",
    "rbnz press conference": "Conferencia de Prensa del RBNZ",
    "rbnz rate statement": "Comunicado de Tasas del RBNZ",
    "retail sales m/m": "Ventas Minoristas (m/m)",
    "revised uom consumer sentiment": "Confianza del Consumidor U. de Michigan (Rev.)",
    "revised uom inflation expectations": "Expectativas de Inflación U. de Michigan (Rev.)",
    "snb chairman schlegel speaks": "Discurso del Presidente del SNB Schlegel",
    "snb monetary policy assessment": "Evaluación de Política Monetaria del SNB",
    "snb policy rate": "Tasa de Política Monetaria del SNB",
    "snb press conference": "Conferencia de Prensa del SNB",
    "spanish parliamentary election": "Elecciones Parlamentarias de España",
    "tokyo core cpi y/y": "IPC Subyacente de Tokio (a/a)",
    "tokyo core cpi yoy": "IPC Subyacente de Tokio (a/a)",
    "trimmed cpi y/y": "IPC Recortado (a/a)",
    "trimmed mean cpi m/m": "IPC Media Recortada (m/m)",
    "uk gdp month-over-month": "PIB del Reino Unido (m/m)",
    "unemployment claims": "Solicitudes de Subsidio por Desempleo",
    "unemployment rate": "Tasa de Desempleo",
    "us cpi inflation yoy": "Inflación IPC de EE. UU. (a/a)",
    "us initial jobless claims": "Solicitudes Iniciales de Desempleo EE. UU.",
    "us non-farm payrolls (nfp)": "Nóminas No Agrícolas EE. UU. (NFP)",
    "wage price index q/q": "Índice de Precios Salariales (t/t)",
}


def translateHolidayNameEs(name: str) -> str:
    clean = " ".join(str(name or "").split()).strip()
    if not clean:
        return "Día Festivo"
    low = clean.lower()
    if low in _HOLIDAY_ES_MAP:
        return _HOLIDAY_ES_MAP[low]
    if low.endswith("(observed)"):
        base = low[:-10].strip()
        if base in _HOLIDAY_ES_MAP:
            return f"{_HOLIDAY_ES_MAP[base]} (Observado)"
    return clean


def translateEconomicTitleEs(title: str) -> str:
    clean = " ".join(str(title or "").split()).strip()
    if not clean:
        return "Evento Económico"
    low = clean.lower()
    if low in _ECON_TITLE_ES_MAP:
        return _ECON_TITLE_ES_MAP[low]

    # Reglas generales para títulos futuros en inglés del calendario económico
    m = re.match(r"^([A-Za-z]+)\s+Gov\s+(.+?)\s+Speaks$", clean, re.I)
    if m:
        return f"Discurso del Gobernador del {m.group(1).upper()} {m.group(2)}"
    m = re.match(r"^([A-Za-z]+)\s+(?:Chairman|Chair)\s+(.+?)\s+Speaks$", clean, re.I)
    if m:
        return f"Discurso del Presidente de {m.group(1).upper()} {m.group(2)}"
    m = re.match(r"^([A-Za-z]+)\s+President-Designate\s+(.+?)\s+Speaks$", clean, re.I)
    if m:
        org = "BCE" if m.group(1).upper() == "ECB" else m.group(1).upper()
        return f"Discurso del Presidente Designado del {org} {m.group(2)}"
    m = re.match(r"^Treasury\s+Sec(?:retary)?\s+(.+?)\s+Speaks$", clean, re.I)
    if m:
        return f"Discurso del Secretario del Tesoro {m.group(1)}"
    m = re.match(r"^([A-Za-z]+)\s+President\s+(.+?)\s+Speaks$", clean, re.I)
    if m:
        return f"Discurso del Presidente de {m.group(1).upper()} {m.group(2)}"
    m = re.match(r"^FOMC\s+Member\s+(.+?)\s+Speaks$", clean, re.I)
    if m:
        return f"Discurso del Miembro del FOMC {m.group(1)}"
    m = re.match(r"^President\s+(.+?)\s+Speaks$", clean, re.I)
    if m:
        return f"Discurso del Presidente {m.group(1)}"

    out = clean
    replacements = [
        (r"\bInterest Rate Decision\b", "Decisión de Tasa de Interés"),
        (r"\bMonetary Policy Statement\b", "Comunicado de Política Monetaria"),
        (r"\bMonetary Policy Assessment\b", "Evaluación de Política Monetaria"),
        (r"\bMonetary Policy Report\b", "Informe de Política Monetaria"),
        (r"\bEconomic Projections\b", "Proyecciones Económicas"),
        (r"\bPolicy Rate\b", "Tasa de Política Monetaria"),
        (r"\bParliamentary Election\b", "Elecciones Parlamentarias"),
        (r"\bPress Conference\b", "Conferencia de Prensa"),
        (r"\bMeeting Minutes\b", "Minutas de Reunión"),
        (r"\bRate Statement\b", "Comunicado de Tasas"),
        (r"\bFlash Manufacturing PMI\b", "PMI Manufacturero Preliminar"),
        (r"\bFlash Services PMI\b", "PMI de Servicios Preliminar"),
        (r"\bManufacturing PMI\b", "PMI Manufacturero"),
        (r"\bServices PMI\b", "PMI de Servicios"),
        (r"\bConsumer Confidence\b", "Confianza del Consumidor"),
        (r"\bConsumer Sentiment\b", "Confianza del Consumidor"),
        (r"\bInflation Expectations\b", "Expectativas de Inflación"),
        (r"\bInitial Jobless Claims\b", "Solicitudes Iniciales de Desempleo"),
        (r"\bUnemployment Claims\b", "Solicitudes de Desempleo"),
        (r"\bUnemployment Rate\b", "Tasa de Desempleo"),
        (r"\bEmployment Change\b", "Cambio en el Empleo"),
        (r"\bRetail Sales\b", "Ventas Minoristas"),
        (r"\bCore CPI\b", "IPC Subyacente"),
        (r"\bCore PPI\b", "IPP Subyacente"),
        (r"\bCPI\b", "IPC"),
        (r"\bPPI\b", "IPP"),
        (r"\bGDP\b", "PIB"),
        (r"\bSpeaks\b", "Habla"),
        (r"\bMeetings\b", "Reuniones"),
        (r"\bOPEC\b", "OPEP"),
        (r"\bECB\b", "BCE"),
        (r"\bq/q\b", "(t/t)"),
        (r"\by/y\b", "(a/a)"),
        (r"\bYoY\b", "(a/a)"),
        (r"\bm/m\b", "(m/m)"),
    ]
    for pat, rep in replacements:
        out = re.sub(pat, rep, out, flags=re.I)
    return " ".join(out.split()).strip()


def normalizePaisCode(pais: Optional[str]) -> Optional[str]:
    """Normaliza código de país/divisa a código soportado (ALL, US, MX, EU, GB, CA, JP, AU, NZ, CH, CN) o None."""
    raw = str(pais or "").strip().upper()
    if not raw or raw in ("NONE", "NULL", "N/A"):
        return None
    if raw in _PAIS_CODE_MAP:
        return _PAIS_CODE_MAP[raw]
    if "_" in raw:
        prefix = raw.split("_", 1)[0]
        if prefix in _PAIS_CODE_MAP:
            return _PAIS_CODE_MAP[prefix]
    return None


def inferPaisFromAnuncio(pais: Optional[str], mensaje: str = "", sourceKey: Optional[str] = None) -> Optional[str]:
    """Devuelve código de país explícito o lo infiere solo para avisos automáticos con país/divisa clara."""
    explicit = normalizePaisCode(pais)
    if explicit:
        return explicit
    sk = str(sourceKey or "").strip().upper()
    msg = str(mensaje or "").strip()
    if msg.startswith("[") and "]" in msg[:8]:
        tag = msg[1:msg.index("]")].strip().upper()
        inferred = normalizePaisCode(tag)
        if inferred:
            return inferred
    if sk.startswith("HOLIDAY:"):
        return "US"
    if "IPC_BMV" in sk or "BMV" in msg.upper():
        return "MX"
    return None


_anunciosCacheLock = threading.Lock()
_vigentesCacheByUser: Dict[int, Tuple[float, List[Dict[str, Any]]]] = {}
_VIGENTES_CACHE_TTL_SEC = 15.0


def normalizeImpactColor(impact: Optional[str]) -> str:
    """Convierte etiqueta (LOW/MEDIUM/HIGH/BAJO/MEDIO/ALTO/verde/naranja/rojo) o hex al color oficial."""
    raw = str(impact or "").strip().lower()
    if raw in ("#dc2626", "#ef4444", "high", "alto", "alta", "rojo", "red", "festivo", "holiday"):
        return IMPACT_COLOR_HIGH
    if raw in ("#ea580c", "#f97316", "#f59e0b", "medium", "medio", "media", "mediano", "naranja", "orange"):
        return IMPACT_COLOR_MEDIUM
    if raw in ("#16a34a", "#22c55e", "low", "bajo", "baja", "verde", "green"):
        return IMPACT_COLOR_LOW
    if raw.startswith("#") and len(raw) in (4, 7):
        return raw
    return IMPACT_COLOR_LOW


def impactLabelFromColor(colorHex: str) -> str:
    c = normalizeImpactColor(colorHex)
    if c == IMPACT_COLOR_HIGH:
        return "ALTO"
    if c == IMPACT_COLOR_MEDIUM:
        return "MEDIO"
    return "BAJO"


def truncateMensaje(msg: str, maxLen: int = MAX_MENSAJE_LEN) -> str:
    clean = " ".join(str(msg or "").split()).strip()
    if len(clean) <= maxLen:
        return clean
    return clean[: maxLen - 1].rstrip() + "…"


def invalidateAnunciosCache() -> None:
    with _anunciosCacheLock:
        _vigentesCacheByUser.clear()


def ensureAnunciosTable(dbSession=None) -> None:
    """Crea la tabla `anuncios` si aún no existe."""
    from backend.database.models import SessionLocal

    closeSession = False
    db = dbSession
    if db is None:
        db = SessionLocal()
        closeSession = True
    try:
        db.execute(text("""
            CREATE TABLE IF NOT EXISTS anuncios (
                id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
                fechaInicio DATETIME NOT NULL,
                fechaFin DATETIME NOT NULL,
                mensaje VARCHAR(255) NOT NULL,
                usuario VARCHAR(80) NOT NULL DEFAULT 'automatico',
                impacto VARCHAR(20) NOT NULL DEFAULT '#16a34a',
                pais VARCHAR(10) NULL,
                sourceKey VARCHAR(120) NULL UNIQUE,
                createdAt DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_anuncios_vigencia (fechaInicio, fechaFin)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """))
        col_check = db.execute(text("SHOW COLUMNS FROM anuncios LIKE 'pais'")).fetchall()
        if not col_check:
            db.execute(text("ALTER TABLE anuncios ADD COLUMN pais VARCHAR(10) NULL AFTER impacto"))
        db.commit()
    finally:
        if closeSession:
            db.close()


def syncHolidaysToAnuncios(dbSession=None) -> int:
    """
    Sincroniza los días festivos activos de `dias_festivos` hacia la tabla `anuncios`.
    Cada festivo se muestra como ALTO IMPACTO (#dc2626) durante toda su ventana de pausa
    (desde las 15:00 CST del día anterior hasta las 02:00 CST del día posterior).
    """
    from backend.database.models import SessionLocal
    from backend.services.holidayService import (
        HOLIDAY_PAUSE_START_HOUR,
        HOLIDAY_PAUSE_START_MINUTE,
        HOLIDAY_PAUSE_END_HOUR,
        HOLIDAY_PAUSE_END_MINUTE,
    )

    closeSession = False
    db = dbSession
    if db is None:
        db = SessionLocal()
        closeSession = True

    synced = 0
    try:
        ensureAnunciosTable(db)
        rows = db.execute(text("""
            SELECT fecha, nombre, mercado
            FROM dias_festivos
            WHERE activo = 1 AND fecha >= DATE_SUB(CURDATE(), INTERVAL 7 DAY)
            ORDER BY fecha ASC
        """)).fetchall()

        for r in rows:
            fVal = r[0]
            if isinstance(fVal, datetime):
                hDate = fVal.date()
            elif isinstance(fVal, str):
                hDate = datetime.strptime(fVal[:10], "%Y-%m-%d").date()
            else:
                hDate = fVal
            nombre = translateHolidayNameEs(str(r[1] or "Día Festivo").strip())
            paisCode = normalizePaisCode(r[2] if len(r) > 2 else "US") or "US"

            fIni = datetime.combine(hDate - timedelta(days=1), dt_time(HOLIDAY_PAUSE_START_HOUR, HOLIDAY_PAUSE_START_MINUTE, 0))
            fFin = datetime.combine(hDate + timedelta(days=1), dt_time(HOLIDAY_PAUSE_END_HOUR, HOLIDAY_PAUSE_END_MINUTE, 0))
            msg = truncateMensaje(
                f"FESTIVO ({hDate.strftime('%d/%m/%Y')}): {nombre} — Nuevas entradas pausadas hasta {fFin.strftime('%d/%m %H:%M')} CST"
            )
            sKey = f"HOLIDAY:{hDate.strftime('%Y-%m-%d')}"

            db.execute(text("""
                INSERT INTO anuncios (fechaInicio, fechaFin, mensaje, usuario, impacto, pais, sourceKey)
                VALUES (:fi, :ff, :msg, 'automatico', :imp, :pais, :sk)
                ON DUPLICATE KEY UPDATE
                    fechaInicio = VALUES(fechaInicio),
                    fechaFin = VALUES(fechaFin),
                    mensaje = VALUES(mensaje),
                    impacto = VALUES(impacto),
                    pais = VALUES(pais)
            """), {
                "fi": fIni.strftime("%Y-%m-%d %H:%M:%S"),
                "ff": fFin.strftime("%Y-%m-%d %H:%M:%S"),
                "msg": msg,
                "imp": IMPACT_COLOR_HIGH,
                "pais": paisCode,
                "sk": sKey,
            })
            synced += 1

        db.commit()
        invalidateAnunciosCache()
        return synced
    finally:
        if closeSession:
            db.close()


def syncEconomicCalendarToAnuncios(dbSession=None) -> int:
    """
    Sincroniza eventos recientes y futuros de `economic_calendar` hacia `anuncios`.
    Cada evento se muestra durante todo su día calendario (00:00:00 a 23:59:59)
    con el color correspondiente a su impacto (LOW=#16a34a, MEDIUM=#ea580c, HIGH=#dc2626).
    """
    from backend.database.models import SessionLocal

    closeSession = False
    db = dbSession
    if db is None:
        db = SessionLocal()
        closeSession = True

    synced = 0
    try:
        ensureAnunciosTable(db)
        rows = db.execute(text("""
            SELECT id, timestamp, currency, impact, title, forecast, previous
            FROM economic_calendar
            WHERE timestamp >= DATE_SUB(CURDATE(), INTERVAL 1 DAY)
            ORDER BY timestamp ASC
        """)).fetchall()

        for r in rows:
            evId, tsVal, curr, imp, title, forecast, previous = r
            if isinstance(tsVal, str):
                evDt = datetime.strptime(tsVal[:19], "%Y-%m-%d %H:%M:%S")
            elif isinstance(tsVal, datetime):
                evDt = tsVal
            else:
                continue

            evDay = evDt.date()
            impColor = normalizeImpactColor(imp)
            hasScheduledTime = not (evDt.hour == 0 and evDt.minute == 0 and evDt.second == 0)
            if hasScheduledTime:
                fIni = evDt - timedelta(hours=2)
                afterHours = 2 if impColor == IMPACT_COLOR_HIGH else 1
                fFin = evDt + timedelta(hours=afterHours)
            else:
                fIni = datetime.combine(evDay, dt_time(0, 0, 0))
                fFin = datetime.combine(evDay, dt_time(23, 59, 59))
            hhmm = evDt.strftime("%H:%M")
            currStr = str(curr or "").strip().upper()
            titleStr = translateEconomicTitleEs(str(title or "Evento Económico").strip())

            extraParts = []
            if forecast and str(forecast).strip() not in ("", "None", "N/D"):
                extraParts.append(f"Est: {str(forecast).strip()}")
            if previous and str(previous).strip() not in ("", "None", "N/D"):
                extraParts.append(f"Ant: {str(previous).strip()}")
            extraStr = f" ({' | '.join(extraParts)})" if extraParts else ""

            tagLabel = "GLOBAL" if currStr == "ALL" else currStr
            msg = truncateMensaje(f"[{tagLabel}] {hhmm} CST · {titleStr}{extraStr}")
            paisCode = normalizePaisCode(currStr)
            sKey = f"ECON:{evId}"

            db.execute(text("""
                INSERT INTO anuncios (fechaInicio, fechaFin, mensaje, usuario, impacto, pais, sourceKey)
                VALUES (:fi, :ff, :msg, 'automatico', :imp, :pais, :sk)
                ON DUPLICATE KEY UPDATE
                    fechaInicio = VALUES(fechaInicio),
                    fechaFin = VALUES(fechaFin),
                    mensaje = VALUES(mensaje),
                    impacto = VALUES(impacto),
                    pais = VALUES(pais)
            """), {
                "fi": fIni.strftime("%Y-%m-%d %H:%M:%S"),
                "ff": fFin.strftime("%Y-%m-%d %H:%M:%S"),
                "msg": msg,
                "imp": impColor,
                "pais": paisCode,
                "sk": sKey,
            })
            synced += 1

        db.commit()
        invalidateAnunciosCache()
        return synced
    finally:
        if closeSession:
            db.close()


def ensureSymbolsCatalogTrigger(dbSession=None, recreate: bool = False) -> bool:
    """
    Asegura el trigger MySQL `trg_symbols_after_insert_anuncio` sobre la tabla `symbols`
    para registrar automáticamente un anuncio en `anuncios` cada vez que se incorpore
    una nueva emisora al catálogo de ATALA.ia (incluyendo `pais` si aplica).
    """
    from backend.database.models import SessionLocal

    closeSession = False
    db = dbSession
    if db is None:
        db = SessionLocal()
        closeSession = True
    try:
        existing = db.execute(text(
            "SHOW TRIGGERS WHERE `Table` = 'symbols' AND `Trigger` = 'trg_symbols_after_insert_anuncio'"
        )).fetchall()
        if existing and not recreate:
            return True
        if existing and recreate:
            db.execute(text("DROP TRIGGER IF EXISTS trg_symbols_after_insert_anuncio"))
        db.execute(text("""
            CREATE TRIGGER trg_symbols_after_insert_anuncio
            AFTER INSERT ON symbols
            FOR EACH ROW
            INSERT IGNORE INTO anuncios (fechaInicio, fechaFin, mensaje, usuario, impacto, pais, sourceKey)
            VALUES (
                NOW(),
                CONCAT(CURDATE(), ' 23:59:59'),
                LEFT(
                    CONCAT(
                        'NUEVA EMISORA EN CATÁLOGO ATALA.IA: ',
                        NEW.symbol,
                        IF(
                            NEW.FOREX IS NOT NULL AND NEW.FOREX <> '' AND UPPER(NEW.FOREX) <> UPPER(NEW.symbol),
                            CONCAT(' (', NEW.FOREX, ')'),
                            ''
                        ),
                        IF(
                            NEW.tipo IS NOT NULL AND NEW.tipo <> '',
                            CONCAT(' [', NEW.tipo, ']'),
                            ''
                        )
                    ),
                    200
                ),
                'automatico',
                '#16a34a',
                CASE
                    WHEN UPPER(COALESCE(NEW.TradingView, '')) LIKE 'BMV:%' OR UPPER(COALESCE(NEW.quote_currency, '')) = 'MXN' THEN 'MX'
                    WHEN UPPER(COALESCE(NEW.TradingView, '')) LIKE 'NASDAQ:%'
                      OR UPPER(COALESCE(NEW.TradingView, '')) LIKE 'NYSE:%'
                      OR UPPER(COALESCE(NEW.TradingView, '')) LIKE 'AMEX:%' THEN 'US'
                    ELSE NULL
                END,
                CONCAT('CATALOGO_SYMBOL:', UPPER(NEW.symbol), ':', DATE_FORMAT(CURDATE(), '%Y-%m-%d'))
            )
        """))
        db.commit()
        return True
    except Exception as e:
        logger.warning(f"No se pudo crear trigger trg_symbols_after_insert_anuncio: {e}")
        return False
    finally:
        if closeSession:
            db.close()


def syncAllAutomaticAnuncios() -> Dict[str, int]:
    """Sincroniza festivos + calendario económico y asegura trigger de catálogo hacia `anuncios`."""
    from backend.database.models import SessionLocal

    db = SessionLocal()
    try:
        ensureAnunciosTable(db)
        ensureSymbolsCatalogTrigger(db)
        hCnt = syncHolidaysToAnuncios(db)
        eCnt = syncEconomicCalendarToAnuncios(db)
        return {"holidaysSynced": hCnt, "economicSynced": eCnt}
    finally:
        db.close()


def createAnuncio(
    fechaInicio: str,
    fechaFin: str,
    mensaje: str,
    usuario: str = "automatico",
    impacto: str = IMPACT_COLOR_LOW,
    pais: Optional[str] = None,
    sourceKey: Optional[str] = None,
    dbSession=None,
) -> Dict[str, Any]:
    """Inserta un nuevo anuncio (manual o automático) en la tabla `anuncios`."""
    from backend.database.models import SessionLocal

    cleanMsg = truncateMensaje(mensaje, MAX_MENSAJE_LEN)
    if not cleanMsg:
        raise ValueError("El mensaje no puede estar vacío.")

    def _parseDt(val: str) -> datetime:
        s = str(val or "").strip().replace("T", " ")
        if len(s) == 10:
            s += " 00:00:00"
        elif len(s) == 16:
            s += ":00"
        return datetime.strptime(s[:19], "%Y-%m-%d %H:%M:%S")

    dtIni = _parseDt(fechaInicio)
    dtFin = _parseDt(fechaFin)
    if dtFin <= dtIni:
        raise ValueError("fechaFin debe ser posterior a fechaInicio.")

    cleanUser = str(usuario or "automatico").strip()[:80] or "automatico"
    cleanImpact = normalizeImpactColor(impacto)
    cleanPais = normalizePaisCode(pais)

    closeSession = False
    db = dbSession
    if db is None:
        db = SessionLocal()
        closeSession = True

    try:
        ensureAnunciosTable(db)
        res = db.execute(text("""
            INSERT INTO anuncios (fechaInicio, fechaFin, mensaje, usuario, impacto, pais, sourceKey)
            VALUES (:fi, :ff, :msg, :usr, :imp, :pais, :sk)
        """), {
            "fi": dtIni.strftime("%Y-%m-%d %H:%M:%S"),
            "ff": dtFin.strftime("%Y-%m-%d %H:%M:%S"),
            "msg": cleanMsg,
            "usr": cleanUser,
            "imp": cleanImpact,
            "pais": cleanPais,
            "sk": sourceKey,
        })
        db.commit()
        newId = int(res.lastrowid or 0)
        invalidateAnunciosCache()
        return {
            "id": newId,
            "fechaInicio": dtIni.strftime("%Y-%m-%d %H:%M:%S"),
            "fechaFin": dtFin.strftime("%Y-%m-%d %H:%M:%S"),
            "mensaje": cleanMsg,
            "usuario": cleanUser,
            "impacto": cleanImpact,
            "impactoLabel": impactLabelFromColor(cleanImpact),
            "pais": cleanPais,
        }
    finally:
        if closeSession:
            db.close()


def registrarAnuncioEmisora(symbol: str, estrategia: str = "", usuario: str = "automatico", impacto: str = IMPACT_COLOR_LOW) -> Optional[Dict[str, Any]]:
    """Registra un anuncio para el día en curso cuando se añade una nueva emisora."""
    try:
        now = datetime.now(CST_TZ).replace(tzinfo=None)
        fIni = datetime.combine(now.date(), dt_time(0, 0, 0)).strftime("%Y-%m-%d %H:%M:%S")
        fFin = datetime.combine(now.date(), dt_time(23, 59, 59)).strftime("%Y-%m-%d %H:%M:%S")
        estTxt = f" en {estrategia}" if estrategia else ""
        msg = f"NUEVA EMISORA: Se incorporó {symbol}{estTxt} al monitoreo activo."
        sKey = f"SYMBOL:{str(symbol).upper()}:{estrategia.upper()}:{now.strftime('%Y-%m-%d')}"
        return createAnuncio(fIni, fFin, msg, usuario=usuario, impacto=impacto, sourceKey=sKey)
    except Exception as e:
        logger.debug(f"No se pudo registrar anuncio de emisora {symbol}: {e}")
        return None


def getVigentesAnuncios(
    forceRefresh: bool = False,
    idUsuario: Optional[int] = None,
    username: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Retorna los anuncios vigentes en la fecha y hora actuales, filtrando avisos por cuenta al usuario firmado."""
    nowTs = time.time()
    from backend.database.models import SessionLocal

    db = SessionLocal()
    try:
        uid = int(idUsuario) if (idUsuario is not None and int(idUsuario) > 0) else None
        if uid is None and username:
            u_clean = str(username).strip()
            if u_clean:
                u_row = db.execute(text("""
                    SELECT idUsuario FROM usuario
                    WHERE UPPER(username) = UPPER(:u) OR UPPER(email) = UPPER(:u)
                    LIMIT 1
                """), {"u": u_clean}).fetchone()
                if u_row and u_row[0]:
                    uid = int(u_row[0])

        cache_key = uid or 0
        if not forceRefresh:
            with _anunciosCacheLock:
                cached = _vigentesCacheByUser.get(cache_key)
                if cached is not None and (nowTs - cached[0] < _VIGENTES_CACHE_TTL_SEC):
                    return list(cached[1])

        ensureAnunciosTable(db)
        nowStr = datetime.now(CST_TZ).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S")
        rows = db.execute(text("""
            SELECT id, fechaInicio, fechaFin, mensaje, usuario, impacto, pais, sourceKey
            FROM anuncios
            WHERE :nowDt BETWEEN fechaInicio AND fechaFin
            ORDER BY
                CASE impacto
                    WHEN '#dc2626' THEN 1
                    WHEN '#ea580c' THEN 2
                    ELSE 3
                END ASC,
                fechaInicio ASC,
                id ASC
        """), {"nowDt": nowStr}).fetchall()

        items = []
        # Inyectar en tiempo real los modos activos de RiskGuard (globales + cuentas del usuario firmado)
        try:
            from backend.services.riskGuardService import getActiveGuardModeTickerItems
            guard_items = getActiveGuardModeTickerItems(dbSession=db, idUsuario=uid)
            if guard_items:
                items.extend(guard_items)
        except Exception as _eGuard:
            logger.debug(f"No se pudieron cargar modos RiskGuard para ticker: {_eGuard}")

        for r in rows:
            impColor = normalizeImpactColor(r[5])
            paisCode = inferPaisFromAnuncio(r[6], str(r[3]), r[7])
            items.append({
                "id": int(r[0]),
                "fechaInicio": r[1].strftime("%Y-%m-%d %H:%M:%S") if isinstance(r[1], datetime) else str(r[1]),
                "fechaFin": r[2].strftime("%Y-%m-%d %H:%M:%S") if isinstance(r[2], datetime) else str(r[2]),
                "mensaje": str(r[3]),
                "usuario": str(r[4] or "automatico"),
                "impacto": impColor,
                "impactoLabel": impactLabelFromColor(impColor),
                "pais": paisCode,
                "esAutomatico": str(r[4] or "").lower() == "automatico",
                "estiloInverso": str(r[7] or "").strip().upper().startswith("HOLIDAY:"),
            })

        with _anunciosCacheLock:
            _vigentesCacheByUser[cache_key] = (nowTs, items)
        return list(items)
    finally:
        db.close()


def listRecentAnuncios(limit: int = 80) -> List[Dict[str, Any]]:
    """Lista los anuncios más recientes y próximos (para consulta y administración en UI)."""
    from backend.database.models import SessionLocal

    db = SessionLocal()
    try:
        ensureAnunciosTable(db)
        rows = db.execute(text("""
            SELECT id, fechaInicio, fechaFin, mensaje, usuario, impacto, pais, sourceKey
            FROM anuncios
            WHERE fechaFin >= DATE_SUB(NOW(), INTERVAL 2 DAY)
            ORDER BY fechaInicio ASC, id DESC
            LIMIT :lim
        """), {"lim": int(limit)}).fetchall()

        items = []
        for r in rows:
            impColor = normalizeImpactColor(r[5])
            paisCode = inferPaisFromAnuncio(r[6], str(r[3]), r[7])
            items.append({
                "id": int(r[0]),
                "fechaInicio": r[1].strftime("%Y-%m-%d %H:%M:%S") if isinstance(r[1], datetime) else str(r[1]),
                "fechaFin": r[2].strftime("%Y-%m-%d %H:%M:%S") if isinstance(r[2], datetime) else str(r[2]),
                "mensaje": str(r[3]),
                "usuario": str(r[4] or "automatico"),
                "impacto": impColor,
                "impactoLabel": impactLabelFromColor(impColor),
                "pais": paisCode,
                "esAutomatico": str(r[4] or "").lower() == "automatico",
            })
        return items
    finally:
        db.close()


def deleteAnuncio(anuncioId: int) -> bool:
    from backend.database.models import SessionLocal

    db = SessionLocal()
    try:
        res = db.execute(text("DELETE FROM anuncios WHERE id = :aid"), {"aid": int(anuncioId)})
        db.commit()
        invalidateAnunciosCache()
        return bool(res.rowcount and res.rowcount > 0)
    finally:
        db.close()
