"""
Servicio Centralizado de Protección por Noticias de Alto Impacto (newsGuardService.py)
--------------------------------------------------------------------------------------
Consulta la tabla `economic_calendar` (alimentada desde ForexFactory vía news_service :8007)
con caché en memoria (TTL 5 min) y bloquea ÚNICAMENTE nuevas aperturas en la ventana
[-30 min, +15 min] alrededor de eventos de impacto HIGH que afecten a la divisa del activo.

Nota de zona horaria:
  `calendar_scraper.py` almacena `economic_calendar.timestamp` en hora de Nueva York
  (America/New_York, ET), que es la zona nativa del feed JSON de ForexFactory.
  Por eso todas las comparaciones se realizan en America/New_York.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set, Tuple

import pytz
from sqlalchemy import text

logger = logging.getLogger("newsGuardService")

ET_TZ = pytz.timezone("America/New_York")

_CACHE_TTL_SEC = 300.0
_events_cache_ts: float = 0.0
_events_cache_data: List[Dict[str, object]] = []

KNOWN_CCYS = {"USD", "EUR", "GBP", "JPY", "CHF", "CAD", "AUD", "NZD", "MXN", "CNY", "SGD", "HKD"}

USD_LINKED_TOKENS = (
    "XAU", "XAG", "XTI", "XBR", "BTC", "ETH", "BITCOIN", "ETHEREUM",
    "NAS100", "SPX500", "US30", "SPY", "APPLE", "NVIDIA", "GOOGLE",
    "AMAZON", "TESLA", "MSFT", "AMD",
)

MXN_STOCK_TOKENS = ("AMX", "WALMEX", "CEMEX", "BIMBO", "ASUR", "BBAJIO", "AC", "ALSEA")


def get_symbol_currencies(symbol: str) -> Set[str]:
    """Devuelve el conjunto de divisas macro que afectan al símbolo dado."""
    if not symbol:
        return set()
    raw = str(symbol).strip().upper()
    cleaned = raw.replace("/", "").replace("_", "").replace("-", "").replace(" ", "")
    ccys: Set[str] = set()

    if "/" in raw:
        parts = [p.strip() for p in raw.split("/") if p.strip()]
        for p in parts:
            if p in KNOWN_CCYS:
                ccys.add(p)

    if not ccys and len(cleaned) == 6:
        c1, c2 = cleaned[:3], cleaned[3:]
        if c1 in KNOWN_CCYS:
            ccys.add(c1)
        if c2 in KNOWN_CCYS:
            ccys.add(c2)

    if any(tok in cleaned for tok in USD_LINKED_TOKENS):
        ccys.add("USD")

    if cleaned in MXN_STOCK_TOKENS:
        ccys.add("MXN")
        ccys.add("USD")

    return ccys


def _load_high_impact_events(dbSession=None, now_et: Optional[datetime] = None) -> List[Dict[str, object]]:
    """Carga eventos HIGH dentro de [-2h, +4h] desde MySQL economic_calendar con caché de 5 min."""
    global _events_cache_ts, _events_cache_data
    now_mono = time.time()
    if now_et is None and _events_cache_data is not None and (now_mono - _events_cache_ts) < _CACHE_TTL_SEC:
        return _events_cache_data

    ref_et = now_et if now_et is not None else datetime.now(ET_TZ).replace(tzinfo=None)
    win_start = (ref_et - timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:%S")
    win_end = (ref_et + timedelta(hours=4)).strftime("%Y-%m-%d %H:%M:%S")

    own_db = False
    db = dbSession
    try:
        if db is None:
            from backend.database.models import SessionLocal
            db = SessionLocal()
            own_db = True
        rows = db.execute(text("""
            SELECT timestamp, currency, impact, title
            FROM economic_calendar
            WHERE UPPER(COALESCE(impact, '')) IN ('HIGH', 'ALTA', 'ALTO')
              AND timestamp >= :ws AND timestamp <= :we
            ORDER BY timestamp ASC
        """), {"ws": win_start, "we": win_end}).mappings().fetchall()
        data = [
            {
                "timestamp": r["timestamp"],
                "currency": str(r["currency"] or "").strip().upper(),
                "title": str(r["title"] or "Evento Alto Impacto").strip(),
            }
            for r in rows
            if r.get("timestamp") is not None
        ]
        if now_et is None:
            _events_cache_data = data
            _events_cache_ts = now_mono
        return data
    except Exception as e:
        logger.warning(f"⚠️ [newsGuardService] No se pudo consultar economic_calendar: {e}")
        return _events_cache_data if now_et is None else []
    finally:
        if own_db and db is not None:
            try:
                db.close()
            except Exception:
                pass


def isHighImpactNewsBlocked(
    symbol: str,
    dbSession=None,
    before_min: int = 30,
    after_min: int = 15,
    now_et: Optional[datetime] = None,
) -> Tuple[bool, Optional[str]]:
    """
    Retorna (True, motivo) si existe un evento HIGH en economic_calendar para alguna divisa
    de `symbol` dentro de la ventana [event_time - before_min, event_time + after_min].
    No afecta posiciones ya abiertas ni cierres.
    """
    ccys = get_symbol_currencies(symbol)
    if not ccys:
        return False, None

    ref_et = now_et if now_et is not None else datetime.now(ET_TZ).replace(tzinfo=None)
    events = _load_high_impact_events(dbSession=dbSession, now_et=now_et)

    for ev in events:
        ev_ccy = str(ev.get("currency") or "").upper()
        if ev_ccy not in ccys:
            continue
        ev_ts = ev.get("timestamp")
        if isinstance(ev_ts, str):
            try:
                ev_ts = datetime.strptime(ev_ts[:19], "%Y-%m-%d %H:%M:%S")
            except Exception:
                continue
        if not isinstance(ev_ts, datetime):
            continue
        if (ev_ts - timedelta(minutes=before_min)) <= ref_et <= (ev_ts + timedelta(minutes=after_min)):
            title = str(ev.get("title") or "Noticia Alto Impacto")
            hhmm = ev_ts.strftime("%H:%M")
            return True, (
                f"📰 Bloqueo por Noticia de Alto Impacto (ForexFactory): "
                f"[{ev_ccy}] {title} @ {hhmm} ET (ventana -{before_min}m/+{after_min}m)."
            )

    return False, None
