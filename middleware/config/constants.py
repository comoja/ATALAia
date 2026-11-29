"""
Centralized configuration for ATALAia middleware.
This file contains all shared constants and settings used across subprojects.
"""
import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).parent.parent.parent.resolve()

def _find_and_load_dotenv():
    """Busca el archivo .env subiendo por los directorios padre hasta encontrarlo."""
    candidate = Path(__file__).resolve()
    for _ in range(6):
        candidate = candidate.parent
        env_file = candidate / ".env"
        if env_file.is_file():
            load_dotenv(dotenv_path=env_file, override=False)
            return str(env_file)
    load_dotenv(dotenv_path=BASE_DIR / ".env", override=False)
    return None

_found_env = _find_and_load_dotenv()

mt5Login = int(os.getenv("MT5_LOGIN", "0"))
mt5Password = os.getenv("MT5_PASSWORD", "")
mt5Server = os.getenv("MT5_SERVER", "")

import numpy as np

SYMBOLS = np.array(["USD/MXN", "XAU/USD"])
timeframes = [6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23]
# Festivos sincronizados dinámicamente desde `dias_festivos` (horizonte de 4 años: 2026-2030+)
_FALLBACK_FESTIVOS = [
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19",
    "2026-07-03", "2026-09-07", "2026-10-12", "2026-11-11", "2026-11-26", "2026-12-25",
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18",
    "2027-07-05", "2027-09-06", "2027-10-11", "2027-11-11", "2027-11-25", "2027-12-24", "2027-12-31",
    "2028-01-17", "2028-02-21", "2028-04-14", "2028-05-29", "2028-06-19", "2028-07-04",
    "2028-09-04", "2028-10-09", "2028-11-10", "2028-11-23", "2028-12-25",
    "2029-01-01", "2029-01-15", "2029-02-19", "2029-03-30", "2029-05-28", "2029-06-19",
    "2029-07-04", "2029-09-03", "2029-10-08", "2029-11-12", "2029-11-22", "2029-12-25",
    "2030-01-01", "2030-01-21", "2030-02-18", "2030-04-19", "2030-05-27", "2030-06-19",
    "2030-07-04", "2030-09-02", "2030-10-14", "2030-11-11", "2030-11-28", "2030-12-25",
]
try:
    from backend.services.holidayService import getHolidaysList as _getHolidaysList
    FESTIVOS = _getHolidaysList(yearsAhead=4) or _FALLBACK_FESTIVOS
except Exception:
    FESTIVOS = _FALLBACK_FESTIVOS

API_KEYS = [
    "98c13fd2d0714dc984ca2791e9e3d521",
    "99cc3d9bead5422c99f5614131c9ba4c",
    "6ac737658dde42fc9874bec8200b01ca",
    "a227afb20ee24294a55afe11e526bf6f"
]

TWELVE_DATA_API_URL = "https://api.twelvedata.com"
URLTDSERIES = "https://api.twelvedata.com/timeSeries"
MaxXminuto = 7
MaxXdia = 750
minutosXdia = 24 * 60

TWELVE_DATA_CREDIT_LIMIT = 750
TWELVE_DATA_CREDIT_EMERGENCY_THRESHOLD = 50

FINNHUB_API_KEY = "d63po69r01ql6dj11hbgd63po69r01ql6dj11hc0"
TRADERMADE_API_KEY = ""
ALPHA_VANTAGE_API_KEY = "YGKNWXFES0X0UL5J"

FOREXCOM_USERNAME = "comoja66@gmail.com"
FOREXCOM_PASSWORD = "Trade123@"
FOREXCOM_APP_KEY = "Ja.Morales"

TIMEZONE = "America/Mexico_City"
DEFAULT_INTERVAL = "15min"
MAX_INTERVAL = "1h"
INTERVAL = "15min"

# Fuente de datos estricta: MetaTrader 5 (vía Wine Bridge en Linux o Nativo en Windows)
DATA_SOURCE = os.getenv("DATA_SOURCE", "forex")
RISK_REWARD = 1.9
VELAS_HISTORIAL = 1000
tiempoEspera = 5
INTERVALmax = "15min"
timeZone = TIMEZONE

CONNECTION_POOL_URL = os.getenv("CONNECTION_POOL_URL", "http://127.0.0.1:8000/api/v1")

# Log de diagnóstico al arrancar (visible en consola)
print(f"[CONFIG] .env cargado desde: {_found_env or 'NO ENCONTRADO (usando defaults)'}")
print(f"[CONFIG] CONNECTION_POOL_URL = {CONNECTION_POOL_URL}")
print(f"[CONFIG] DATA_SOURCE = {DATA_SOURCE} (MetaTrader 5)")

MODEL_PARAMS = {
    "n_estimators": 300,
    "max_depth": 15,
    "random_state": 42,
    "n_jobs": -1
}

MODEL_FEATURES = [
    "rsi", "atr", "emaDist", "emaTrend", "slopeEma50", "volRatio", "cci",
    "lag1", "lag2", "lag3", "volRegime", "macdHist", "macdNorm", "pendienteRsi",
    "sarTrend", "sarDist"
]

ML_TARGET_HORIZON_LOW_VOL = 12
ML_TARGET_HORIZON_HIGH_VOL = 5
ML_TARGET_HORIZON_NORMAL_VOL = 8

PROBA_THRESHOLD_LONG = 0.55
PROBA_THRESHOLD_SHORT = 0.45

RSI_OVERBOUGHT_THRESHOLD = 70
RSI_SOLD_THRESHOLD = 30

MIN_VOLATILITY_PERCENT = 0.10

CONTRARIAN_CONFIDENCE_THRESHOLD = 65
MIN_CONFIDENCE_THRESHOLD = 60

ATR_MULTIPLIER_DEFAULT = 1.5
ATR_MULTIPLIER_HIGH_CONFIDENCE = 1.15

BASE_RISK_REWARD_RATIO = 2.0
HIGH_CONFIDENCE_RISK_REWARD_RATIO = 2.2

MODEL_FILE_PATH = str(BASE_DIR / "Sentinel/ml/trainedModel.joblib")
MODEL_REG_FILE_PATH = str(BASE_DIR / "Sentinel/ml/trainedRegModel.joblib")

# --- Production Settings ---
PRODUCTION_MODE = True

# --- Risk & Safety ---
MAX_SIGNAL_AGE_MINUTES = 45
MAX_RISK_PER_TRADE = 10.0

# --- Temporary Settings ---
bypassRestTime = False
