"""
ATALA.ia — Módulo Canónico de Horarios de Mercado (Histórico y En Vivo)
Garantiza que ninguna estrategia (ni en gráfica, ni en BackTest, ni en vivo)
genere entradas cuando el mercado de la emisora esté cerrado por horario,
fin de semana, mantenimiento diario o días festivos oficiales.
"""

from datetime import datetime, time as dt_time, date as dt_date
from typing import Any, Dict, Optional, Tuple
import logging
import pytz
import pandas as pd

logger = logging.getLogger("ATALAia.MarketHours")

TZ_MX = pytz.timezone("America/Mexico_City")
TZ_NY = pytz.timezone("America/New_York")
TZ_UTC = pytz.UTC

# Acciones de EE.UU. (NYSE / NASDAQ: 09:30 - 16:00 America/New_York)
US_STOCK_SYMBOLS = {
    "AMAZON", "AMZN", "AMD", "APPLE", "AAPL", "EWW", "GOOGLE", "GOOGL", "GOOG",
    "MSFT", "NVIDIA", "NVDA", "QCOMM", "QCOM", "SPY", "TESLA", "TSLA", "META",
    "NFLX", "QQQ", "IWM", "DIA"
}

# Acciones Mexicanas (BMV: 08:30 - 15:00 America/Mexico_City)
MX_STOCK_SYMBOLS = {
    "AC", "ALSEA", "AMX", "ASUR", "BBAJIO", "BIMBO", "CEMEX", "CUERVO", "FEMSA",
    "GAP", "GCC", "GFNORTE", "GMEXICO", "GRUMA", "KIMBER", "KOF", "LIVEPOL",
    "MEGACABLE", "OMA", "ORBIA", "PENOLES", "PINFRA", "TLEVISA", "VESTA",
    "VOLAR", "WALMEX"
}

CRYPTO_KEYWORDS = (
    "BTC", "ETH", "BITCOIN", "ETHEREUM", "SOL", "XRP", "LTC", "DOGE", "ADA",
    "BNB", "AVAX", "DOT", "MATIC", "LINK", "UNI", "SHIB", "CRYPTO"
)

METAL_KEYWORDS = ("XAU", "XAG", "GOLD", "SILVER")
ENERGY_KEYWORDS = ("XTI", "XBR", "OIL", "BRENT", "CRUDE", "WTI", "USOIL", "UKOIL")
INDEX_KEYWORDS = ("NAS100", "SPX500", "US30", "US500", "US100", "USTEC", "GER40", "DAX", "UK100", "JP225")
COMMODITY_KEYWORDS = ("COFFEE", "CORN", "WHEAT", "SOY", "SUGAR", "COCOA", "COTTON")

# Caché en memoria {CLEAN_SYMBOL: tipo} cargada perezosamente de la tabla symbols
_symbol_type_cache: Dict[str, str] = {}
_symbol_type_loaded: bool = False


def _clean_symbol(symbol: Optional[str]) -> str:
    return (symbol or "").upper().replace("/", "").replace("_", "").replace("-", "").strip()


def _load_symbol_types_once() -> None:
    global _symbol_type_loaded
    if _symbol_type_loaded:
        return
    _symbol_type_loaded = True
    try:
        from backend.database.models import SessionLocal
        from sqlalchemy import text
        db = SessionLocal()
        try:
            rows = db.execute(text("SELECT symbol, tipo FROM symbols")).fetchall()
            for r in rows:
                if r[0] and r[1]:
                    _symbol_type_cache[_clean_symbol(str(r[0]))] = str(r[1]).upper().strip()
        finally:
            db.close()
    except Exception as e:
        logger.debug(f"No se pudo precargar tabla symbols para market_hours: {e}")


def get_asset_class(symbol: Optional[str], symbol_type: Optional[str] = None) -> str:
    """
    Clasifica el símbolo en una clase de horario:
      CRYPTO | US_STOCK | MX_STOCK | METAL | ENERGY | INDEX | COMMODITY | FOREX
    """
    sym = _clean_symbol(symbol)
    if not sym:
        return "FOREX"

    if any(k in sym for k in CRYPTO_KEYWORDS):
        return "CRYPTO"

    if sym in US_STOCK_SYMBOLS:
        return "US_STOCK"
    if sym in MX_STOCK_SYMBOLS:
        return "MX_STOCK"

    if any(k in sym for k in METAL_KEYWORDS):
        return "METAL"
    if any(k in sym for k in ENERGY_KEYWORDS):
        return "ENERGY"
    if any(k in sym for k in INDEX_KEYWORDS):
        return "INDEX"
    if any(k in sym for k in COMMODITY_KEYWORDS):
        return "COMMODITY"

    tipo = (symbol_type or "").upper().strip()
    if not tipo:
        _load_symbol_types_once()
        tipo = _symbol_type_cache.get(sym, "")

    if tipo == "CRYPTO":
        return "CRYPTO"
    if tipo == "ACCION":
        return "US_STOCK" if sym in US_STOCK_SYMBOLS else "MX_STOCK"
    if tipo == "METALES":
        return "ENERGY" if any(k in sym for k in ENERGY_KEYWORDS) else "METAL"
    if tipo == "INDICE":
        if any(k in sym for k in ENERGY_KEYWORDS):
            return "ENERGY"
        if "USD" in sym or "EUR" in sym or "HKD" in sym:
            return "FOREX"
        return "INDEX"
    if tipo == "COMODITY":
        return "COMMODITY"

    return "FOREX"


def _easter_sunday(year: int) -> dt_date:
    """Algoritmo de Meeus/Jones/Butcher para Domingo de Pascua (Viernes Santo = -2 días)."""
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
    return dt_date(year, month, day)


def _nth_weekday_of_month(year: int, month: int, weekday: int, n: int) -> dt_date:
    """n-ésimo día de la semana (0=Lun..6=Dom) del mes; n=-1 para el último."""
    if n > 0:
        first = dt_date(year, month, 1)
        offset = (weekday - first.weekday()) % 7
        return dt_date(year, month, 1 + offset + 7 * (n - 1))
    else:
        next_m = dt_date(year + (1 if month == 12 else 0), 1 if month == 12 else month + 1, 1)
        last = next_m - pd.Timedelta(days=1)
        offset = (last.weekday() - weekday) % 7
        return last - pd.Timedelta(days=offset)


def _is_fixed_holiday(d: dt_date, asset_class: str) -> bool:
    """Días festivos oficiales de mercado cerrado por clase de activo."""
    y = d.year
    # Navidad (25 dic) y Año Nuevo (1 ene): todos los mercados tradicionales cerrados
    if (d.month == 1 and d.day == 1) or (d.month == 12 and d.day == 25):
        return True

    good_friday = _easter_sunday(y) - pd.Timedelta(days=2)
    if asset_class in ("US_STOCK", "MX_STOCK", "COMMODITY", "INDEX", "METAL", "ENERGY"):
        if d == good_friday:
            return True

    if asset_class == "US_STOCK":
        us_holidays = {
            _nth_weekday_of_month(y, 1, 0, 3),   # MLK Day
            _nth_weekday_of_month(y, 2, 0, 3),   # Presidents' Day
            _nth_weekday_of_month(y, 5, 0, -1),  # Memorial Day
            dt_date(y, 6, 19),                   # Juneteenth
            dt_date(y, 7, 4),                    # Independence Day
            _nth_weekday_of_month(y, 9, 0, 1),   # Labor Day
            _nth_weekday_of_month(y, 11, 3, 4),  # Thanksgiving
        }
        if d in us_holidays:
            return True

    if asset_class == "MX_STOCK":
        holy_thursday = _easter_sunday(y) - pd.Timedelta(days=3)
        mx_holidays = {
            _nth_weekday_of_month(y, 2, 0, 1),   # Día de la Constitución
            _nth_weekday_of_month(y, 3, 0, 3),   # Natalicio de Benito Juárez
            holy_thursday,                       # Jueves Santo (BMV cierra)
            dt_date(y, 5, 1),                    # Día del Trabajo
            dt_date(y, 9, 16),                   # Independencia de México
            dt_date(y, 11, 2),                   # Día de Muertos (BMV cierra)
            _nth_weekday_of_month(y, 11, 0, 3),  # Revolución Mexicana
            dt_date(y, 12, 12),                  # Día del Empleado Bancario (BMV cierra)
        }
        if d in mx_holidays:
            return True

    return False


def _to_aware_dt(dt_val: Any, assume_tz: str = "America/Mexico_City") -> Optional[datetime]:
    if dt_val is None:
        return None
    try:
        if isinstance(dt_val, (int, float)):
            # Epoch en ms o s
            ts_sec = float(dt_val) / 1000.0 if float(dt_val) > 1e11 else float(dt_val)
            return datetime.fromtimestamp(ts_sec, tz=TZ_UTC)
        if isinstance(dt_val, str):
            s = dt_val.strip()
            if not s:
                return None
            ts = pd.to_datetime(s)
        elif isinstance(dt_val, pd.Timestamp):
            ts = dt_val
        elif isinstance(dt_val, datetime):
            ts = pd.Timestamp(dt_val)
        else:
            ts = pd.to_datetime(dt_val)

        if pd.isna(ts):
            return None
        py_dt = ts.to_pydatetime()
        if py_dt.tzinfo is None:
            tz_obj = pytz.timezone(assume_tz) if isinstance(assume_tz, str) else assume_tz
            return tz_obj.localize(py_dt)
        return py_dt
    except Exception:
        return None


def is_market_open_at(
    symbol: Optional[str],
    dt_val: Any,
    assume_tz: str = "America/Mexico_City",
    symbol_type: Optional[str] = None,
) -> bool:
    """
    Determina si el mercado de `symbol` estuvo/está abierto en el instante `dt_val`.
    - CRYPTO: siempre abierto (24/7).
    - US_STOCK: Lun-Vie 09:30 a 16:00 America/New_York (excluye festivos NYSE).
    - MX_STOCK: Lun-Vie 08:30 a 15:00 America/Mexico_City (excluye festivos BMV).
    - FOREX: Dom 17:00 NY a Vie 17:00 NY (excluye 1 ene y 25 dic).
    - METAL / ENERGY / INDEX: Dom 18:00 NY a Vie 17:00 NY, menos receso diario 17:00-18:00 NY.
    - COMMODITY: Lun-Vie 08:30 a 14:20 NY (excluye fines de semana y festivos).
    """
    asset_class = get_asset_class(symbol, symbol_type=symbol_type)
    if asset_class == "CRYPTO":
        return True

    aware_dt = _to_aware_dt(dt_val, assume_tz=assume_tz)
    if aware_dt is None:
        return True

    dt_ny = aware_dt.astimezone(TZ_NY)
    dt_mx = aware_dt.astimezone(TZ_MX)

    # 1. Acciones EE.UU. (NYSE / NASDAQ)
    if asset_class == "US_STOCK":
        if dt_ny.weekday() >= 5:
            return False
        if _is_fixed_holiday(dt_ny.date(), asset_class):
            return False
        t_ny = dt_ny.time()
        return dt_time(9, 30) <= t_ny < dt_time(16, 0)

    # 2. Acciones Mexicanas (BMV)
    if asset_class == "MX_STOCK":
        if dt_mx.weekday() >= 5:
            return False
        if _is_fixed_holiday(dt_mx.date(), asset_class):
            return False
        t_mx = dt_mx.time()
        return dt_time(8, 30) <= t_mx < dt_time(15, 0)

    # 3. Commodities agrícolas (COFFEE, CORN)
    if asset_class == "COMMODITY":
        if dt_ny.weekday() >= 5:
            return False
        if _is_fixed_holiday(dt_ny.date(), asset_class):
            return False
        t_ny = dt_ny.time()
        return dt_time(4, 15) <= t_ny < dt_time(14, 20)

    # 4. Forex (Dom 17:00 NY -> Vie 17:00 NY)
    if asset_class == "FOREX":
        wd = dt_ny.weekday()
        t_ny = dt_ny.time()
        if wd == 5:  # Sábado
            return False
        if wd == 4 and t_ny >= dt_time(17, 0):  # Viernes >= 17:00 NY
            return False
        if wd == 6 and t_ny < dt_time(17, 0):   # Domingo < 17:00 NY
            return False
        if _is_fixed_holiday(dt_ny.date(), asset_class):
            return False
        return True

    # 5. Metales, Energías e Índices USA (Dom 18:00 NY -> Vie 17:00 NY, receso diario 17:00-18:00 NY)
    wd = dt_ny.weekday()
    t_ny = dt_ny.time()
    if wd == 5:  # Sábado
        return False
    if wd == 4 and t_ny >= dt_time(17, 0):  # Viernes >= 17:00 NY
        return False
    if wd == 6 and t_ny < dt_time(18, 0):   # Domingo < 18:00 NY
        return False
    # Receso diario de mantenimiento CME/CFD (Lun-Jue 17:00 a 18:00 NY)
    if wd in (0, 1, 2, 3) and dt_time(17, 0) <= t_ny < dt_time(18, 0):
        return False
    if _is_fixed_holiday(dt_ny.date(), asset_class):
        return False
    return True


def is_pair_market_open_at(
    pair_a: Optional[str],
    pair_b: Optional[str],
    dt_val: Any,
    assume_tz: str = "America/Mexico_City",
) -> bool:
    """Para RATIOS: ambas patas deben tener el mercado abierto simultáneamente."""
    return is_market_open_at(pair_a, dt_val, assume_tz=assume_tz) and is_market_open_at(pair_b, dt_val, assume_tz=assume_tz)
