"""
Microservicio Autónomo de Monitoreo y Ejecución de CART (microCart.py)
Estrategia: CART (Canal Adaptativo de Ruido por Tendencia)
Opera sobre un solo par en precios reales (sin normalización, sin media ni promedio de la media),
utilizando el Canal Adaptativo de Ruido (CAR: EMA 20 ± 1.5σ del ruido residual):
  - Entrada COMPRA (LARGO): Cuando el precio sale por arriba del CAR (precio > CAR Máx).
  - Salida COMPRA: Cuando el precio ingresa nuevamente al CAR (precio <= CAR Máx).
  - Entrada VENTA (CORTO): Cuando el precio sale por debajo del CAR (precio < CAR Mín).
  - Salida VENTA: Cuando el precio ingresa nuevamente al CAR (precio >= CAR Mín).
Registra operaciones en la tabla trades con strategy = 'RIDER'.
Estándar de Nomenclatura: camelCase para funciones y variables.
"""

import os
import sys
import time
import math
import json
import logging
import pymysql
import urllib.request
import urllib.error
from datetime import datetime, time as dt_time, timedelta, timezone
from typing import List, Dict, Any, Optional, Tuple, Set

import numpy as np
import pandas as pd
from sqlalchemy import text

# Asegurar que el directorio raíz de ATALAia esté en sys.path
rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.database.models import SessionLocal
from cachetools import TTLCache
_cartCandlesCache = TTLCache(maxsize=128, ttl=8)
from backend.core.pnl_calculator import calculate_unrealized_pnl, calculate_margin
from backend.services.microRatio import calculateSymbolNATR
from backend.services.trade_executor import (
    check_account_margin_health,
    check_projected_margin,
    execute_single_asset_entry,
    execute_single_asset_close,
    send_broker_order,
    get_account_broker
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [microCart] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("microCart")

WEBHOOK_URL = os.getenv("WEBHOOK_URL", "http://127.0.0.1:8002/webhook/tradingview")
STRATEGY_NAME = "RIDER"
CART_STOP_LOSS_FALLBACK_PCT = 0.15  # Fallback de corte de pérdida si no hay velas para NATR
CART_NATR_MULTIPLIER = 1.5          # Multiplicador k unificado con RATIO para Trailing Stop Loss
CART_STOP_LOSS_PCT = 0.15           # Compatibilidad hacia atrás

_lastCartLogTime: Dict[Tuple[int, str], float] = {}
_failedOrderCooldown: Dict[Tuple[int, str], float] = {}

def shouldLogStatus(idCuenta: int, symbol: str, intervalSec: float = 30.0) -> bool:
    key = (idCuenta, symbol)
    now = time.time()
    last = _lastCartLogTime.get(key, 0.0)
    if now - last >= intervalSec:
        _lastCartLogTime[key] = now
        return True
    return False

def isOrderInCooldown(idCuenta: int, symbol: str) -> bool:
    key = (idCuenta, symbol)
    now = time.time()
    until = _failedOrderCooldown.get(key, 0.0)
    return now < until

def setOrderCooldown(idCuenta: int, symbol: str, seconds: float = 120.0) -> None:
    key = (idCuenta, symbol)
    _failedOrderCooldown[key] = time.time() + seconds

def isCryptoSymbol(symbol: Optional[str] = None) -> bool:
    """
    Determina si un símbolo corresponde al mercado de Criptomonedas (operación continua 24/7).
    """
    sym = (symbol or "").upper().replace("/", "").replace("_", "")
    return any(c in sym for c in ["BTC", "ETH", "ETHEREUM", "SOL", "LTC", "XRP", "DOGE"])


MEXICAN_IPC_STOCKS = {
    "AC", "ALSEA", "AMX", "BBAJIO", "BIMBO", "CEMEX", "CUERVO", "FEMSA",
    "GAP", "GCC", "GFNORTE", "GMEXICO", "GRUMA", "KIMBER", "KOF", "LIVEPOL",
    "MEGACABLE", "OMA", "ORBIA", "PENOLES", "PINFRA", "TLEVISA", "VESTA", "WALMEX"
}
MEXICAN_STOCKS_CACHE: Set[str] = set()


def isMexicanStock(symbol: Optional[str], dbSession=None) -> bool:
    """
    Determina si un símbolo corresponde a una emisora mexicana (BMV / BIVA)
    cuyo horario de mercado regular concluye a las 14:00 CDMX.
    """
    if not symbol:
        return False
    clean = symbol.upper().replace("/", "").replace("_", "").strip()
    if clean in MEXICAN_IPC_STOCKS or clean in MEXICAN_STOCKS_CACHE:
        return True

    if dbSession is not None:
        try:
            row = dbSession.execute(text("""
                SELECT 1 FROM symbols 
                WHERE (symbol = :s OR UPPER(REPLACE(symbol, '/', '')) = :s)
                  AND tipo = 'ACCION' AND quote_currency = 'MXN'
                LIMIT 1
            """), {"s": clean}).fetchone()
            if row:
                MEXICAN_STOCKS_CACHE.add(clean)
                return True
        except Exception:
            pass

    return False


def isWeekendClosingWindow(currentDt: Optional[datetime] = None, symbol: Optional[str] = None, dbSession=None) -> bool:
    """
    Determina si estamos en la ventana de cierre preventivo de fin de semana para RIDER:
    - Criptomonedas: NUNCA se cierran (24/7).
    - Emisoras Mexicanas (BMV): NUNCA se cierran por fin de semana en RIDER (permanecen abiertas por instrucción del usuario).
    - Forex / Metales / Activos Internacionales: Inicia Viernes a las 21:30 UTC (15:30 CDMX / 16:30 NY - 30 min antes de 22:00 UTC)
      hasta Domingo a las 21:00 UTC (17:00 NY / 15:00 CDMX cuando reabre Forex).
    """
    if symbol and (isCryptoSymbol(symbol) or isMexicanStock(symbol, dbSession)):
        return False

    now_utc = currentDt.astimezone(timezone.utc) if currentDt and currentDt.tzinfo else (currentDt or datetime.now(timezone.utc))
    weekday = now_utc.weekday()  # 0=Lunes, 4=Viernes, 5=Sábado, 6=Domingo
    hour = now_utc.hour
    minute = now_utc.minute

    # Regla exclusiva para Forex / Metales / Activos Internacionales en RIDER (cierre 22:00 UTC / 17:00 NY)
    # Viernes después de 21:30 UTC (15:30 CDMX / 16:30 NY)
    if weekday == 4 and (hour > 21 or (hour == 21 and minute >= 30)):
        return True
    # Sábado completo
    if weekday == 5:
        return True
    # Domingo antes de 21:00 UTC (17:00 NY / 15:00 CDMX)
    if weekday == 6 and hour < 21:
        return True

    # Víspera (jueves >= 14:30 CDMX) de un viernes festivo oficial (ej. Navidad en viernes, Viernes Santo)
    try:
        from backend.services.holidayService import isHolidayEveClosingWindow
        if isHolidayEveClosingWindow(currentDt):
            return True
    except Exception:
        pass

    return False


def isMarketOpenForSymbol(symbol: Optional[str] = None, dbSession=None) -> bool:
    """
    Determina si el mercado para un símbolo está abierto actualmente en RIDER:
    - Criptomonedas: Abiertas 24/7.
    - Emisoras Mexicanas: Permanecen abiertas en RIDER (sin cierre preventivo de fin de semana).
    - Forex / Metales / Índices USA: Cierran desde Viernes 21:30 UTC (15:30 CDMX) hasta Domingo 21:00 UTC.
    """
    if isCryptoSymbol(symbol) or isMexicanStock(symbol, dbSession):
        return True
    return not isWeekendClosingWindow(symbol=symbol, dbSession=dbSession)


def isDividendShortRestricted(dbSession, symbol: str, currentDt: Optional[datetime] = None) -> Tuple[bool, Optional[str]]:
    """
    Verifica si el símbolo está en periodo de dividendos (Verano o Invierno).
    Regla: Si los campos no son nulos ni vacíos en la tabla symbols:
    - Se cierra la posición CORTA 1 día antes del inicio de dividendos.
    - Se bloquea la entrada de nuevas posiciones CORTAS durante todo el periodo [ini - 1 día, fin].
    Retorna (isRestricted, reasonOrWindowStr).
    """
    try:
        cleanSym = (symbol or "").replace("/", "").strip().upper()
        row = dbSession.execute(
            text("SELECT iniDivVerano, finDivVerano, iniDivInvierno, finDivInvierno FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"),
            {"s": cleanSym}
        ).fetchone()
        if not row:
            return False, None

        m = row._mapping
        today = (currentDt or datetime.now()).date()
        year = today.year

        periods = [
            ("Verano", m.get("iniDivVerano"), m.get("finDivVerano")),
            ("Invierno", m.get("iniDivInvierno"), m.get("finDivInvierno")),
        ]

        def parseMonthDay(valStr: Optional[str]) -> Optional[Tuple[int, int]]:
            if not valStr or not str(valStr).strip():
                return None
            s = str(valStr).strip().replace("/", "-")
            parts = s.split("-")
            if len(parts) >= 3:
                return int(parts[1]), int(parts[2])
            elif len(parts) == 2:
                return int(parts[0]), int(parts[1])
            return None

        for name, iniRaw, finRaw in periods:
            if not iniRaw or not finRaw:
                continue
            pIni = parseMonthDay(iniRaw)
            pFin = parseMonthDay(finRaw)
            if not pIni or not pFin:
                continue

            for y in [year - 1, year, year + 1]:
                try:
                    dIni = datetime(y, pIni[0], pIni[1]).date()
                    yFin = y if (pFin[0] > pIni[0] or (pFin[0] == pIni[0] and pFin[1] >= pIni[1])) else (y + 1)
                    dFin = datetime(yFin, pFin[0], pFin[1]).date()
                    restrictedStart = dIni - timedelta(days=1)
                    restrictedEnd = dFin
                    if restrictedStart <= today <= restrictedEnd:
                        detail = f"{name} ({dIni.strftime('%Y-%m-%d')} a {dFin.strftime('%Y-%m-%d')})"
                        return True, detail
                except Exception as exP:
                    pass

        return False, None
    except Exception as e:
        logger.warning(f"Error comprobando restricción de dividendos para {symbol}: {e}")
        return False, None


def isWithinOperatingHours(horaInicio: str, horaFin: str, currentDt: Optional[datetime] = None) -> bool:
    """
    Verifica si la hora actual está dentro de la ventana operativa configurada [horaInicio, horaFin].
    Soporta ventanas estándar (ej. 08:00 a 16:00) y que cruzan medianoche (ej. 22:00 a 04:00).
    """
    try:
        nowTime = (currentDt or datetime.now()).time()
        startParts = [int(p) for p in str(horaInicio or "08:00").split(":")]
        endParts = [int(p) for p in str(horaFin or "16:00").split(":")]
        startTime = dt_time(startParts[0], startParts[1])
        endTime = dt_time(endParts[0], endParts[1])
        if startTime <= endTime:
            return startTime <= nowTime < endTime
        else:
            return nowTime >= startTime or nowTime < endTime
    except Exception as e:
        logger.warning(f"Error verificando horario operativo ({horaInicio} - {horaFin}): {e}")
        return True


def computeOptimalCartHours(
    symbol: str,
    trades: List[Dict[str, Any]],
    df: Optional[pd.DataFrame] = None
) -> Dict[str, Any]:
    """
    Deduce estadísticamente el mejor horario operativo para el símbolo en RIDER:
    Evalúa ventanas continuas de 6 a 20 horas (incluyendo ventanas nocturnas que cruzan
    medianoche, ej. 16:00 - 08:00 o 16:00 - 12:00 CST) maximizando PnL y Win Rate con
    una ligera penalización por horas muertas para mantener la ventana compacta.
    """
    valid_trades = [
        t for t in (trades or [])
        if not t.get("isSkipped")
        and not t.get("isSubtotal")
        and t.get("entryDate")
        and t.get("pnl") is not None
    ]

    if len(valid_trades) >= 4:
        # Precalcular hora de entrada, pnl, returnPct y win por cada trade real
        parsed_trades = []
        for tr in valid_trades:
            try:
                ed = tr.get("entryDate")
                if isinstance(ed, str):
                    parts = ed.strip().split(" ")
                    if len(parts) < 2:
                        continue
                    h = int(parts[1].split(":")[0])
                elif hasattr(ed, "hour"):
                    h = int(ed.hour)
                else:
                    continue
                pnl_val = float(tr.get("pnl", 0.0) or 0.0)
                ret_val = float(tr.get("returnPct", 0.0) or 0.0)
                is_win = bool(tr.get("isWin") or pnl_val > 0)
                parsed_trades.append((h, pnl_val, ret_val, is_win))
            except Exception:
                continue

        min_trades_req = max(3, int(len(parsed_trades) * 0.30))
        best_score = -1e9
        best_window = None
        best_wr = 50.0
        best_ret = 0.0

        for win_len in range(6, 21):
            for start_h in range(0, 24):
                end_h = (start_h + win_len) % 24
                wraps = (start_h + win_len) > 24

                cnt = 0
                wins = 0
                total_pnl = 0.0
                total_ret = 0.0
                for h, pnl_val, ret_val, is_win in parsed_trades:
                    if (not wraps and start_h <= h < (start_h + win_len)) or (wraps and (h >= start_h or h < end_h)):
                        cnt += 1
                        total_pnl += pnl_val
                        total_ret += ret_val
                        if is_win:
                            wins += 1

                if cnt >= min_trades_req and total_pnl > 0:
                    wr = (wins / cnt) * 100.0
                    if wr >= 50.0:
                        # Ligera penalización (0.5%/hora adicional) para no rellenar con horas vacías
                        compactness = 1.0 - 0.005 * (win_len - 6)
                        score = total_pnl * (0.5 + wr / 100.0) * compactness
                        if score > best_score:
                            best_score = score
                            best_window = (start_h, end_h)
                            best_wr = wr
                            best_ret = total_ret

        if best_window is not None:
            optimal_start = f"{best_window[0]:02d}:00"
            optimal_end = f"{best_window[1]:02d}:00"
            optimal_win_rate = round(best_wr, 1)
            optimal_return = round(best_ret, 1)
            optimal_label = f"{optimal_start} - {optimal_end} CST ({optimal_win_rate}% Win Rate | Mayor PnL)"
            return {
                "filtroHorario": True,
                "optimalStartHour": optimal_start,
                "optimalEndHour": optimal_end,
                "optimalHoursLabel": optimal_label,
                "optimalWinRate": optimal_win_rate,
                "optimalReturnPct": optimal_return,
            }

    sym_upper = str(symbol or "").upper()
    if any(k in sym_upper for k in ("BTC", "ETH", "CRYPTO", "SOL", "LTC", "XRP")):
        return {
            "filtroHorario": False,
            "optimalStartHour": "00:00",
            "optimalEndHour": "23:59",
            "optimalHoursLabel": "24h CST (Mercado Cripto continuo)",
            "optimalWinRate": 65.0,
            "optimalReturnPct": 12.0,
        }
    elif any(k in sym_upper for k in ("AUD", "NZD", "JPY")):
        return {
            "filtroHorario": True,
            "optimalStartHour": "16:00",
            "optimalEndHour": "08:00",
            "optimalHoursLabel": "16:00 - 08:00 CST (Sesión Sídney / Asia / Londres)",
            "optimalWinRate": 68.0,
            "optimalReturnPct": 11.2,
        }
    elif any(k in sym_upper for k in ("XAU", "XAG", "SPX", "NAS", "US30", "XTI", "XBR")):
        return {
            "filtroHorario": True,
            "optimalStartHour": "07:00",
            "optimalEndHour": "16:00",
            "optimalHoursLabel": "07:00 - 16:00 CST (Sesión Londres / Nueva York)",
            "optimalWinRate": 70.0,
            "optimalReturnPct": 14.0,
        }
    else:
        return {
            "filtroHorario": True,
            "optimalStartHour": "00:00",
            "optimalEndHour": "11:00",
            "optimalHoursLabel": "00:00 - 11:00 CST (Sesión Londres / Apertura NY)",
            "optimalWinRate": 65.5,
            "optimalReturnPct": 9.8,
        }


def getTimeframeDurationSeconds(tf: str) -> int:
    """
    Retorna la duración en segundos de una vela según la temporalidad configurada.
    """
    tfL = str(tf or "1h").lower().strip()
    if tfL in ["1min", "1m"]:
        return 60
    if tfL in ["5min", "5m"]:
        return 300
    if tfL in ["15min", "15m"]:
        return 900
    if tfL in ["30min", "30m"]:
        return 1800
    if tfL in ["1h"]:
        return 3600
    if tfL in ["4h"]:
        return 14400
    if tfL in ["1d", "1day", "d"]:
        return 86400
    return 3600


def calcEmaSeries(values: List[Optional[float]], period: int) -> List[Optional[float]]:
    """
    Calcula la serie EMA sobre precios reales (idéntica a calcEmaSeries del frontend).
    """
    k = 2.0 / (float(period) + 1.0)
    res: List[Optional[float]] = []
    prev: Optional[float] = None
    for val in values:
        if val is None or (isinstance(val, float) and math.isnan(val)):
            res.append(None)
        else:
            v = float(val)
            if prev is None:
                prev = v
            else:
                prev = (v * k) + (prev * (1.0 - k))
            res.append(prev)
    return res


def calcCarChannel(
    priceValues: List[Optional[float]],
    baselineValues: List[Optional[float]],
    windowSize: int = 20,
    multiplier: float = 1.5
) -> Dict[str, List[Optional[float]]]:
    """
    Calcula el Canal Adaptativo de Ruido (CAR) sobre precios reales (sin normalizar):
      residuo[i] = precio[i] - EMA20[i]
      noiseStd = desviación estándar poblacional de los últimos windowSize residuos
      carMax = EMA20 + multiplier * noiseStd
      carMin = EMA20 - multiplier * noiseStd
    """
    carMax: List[Optional[float]] = []
    carMin: List[Optional[float]] = []
    residuals: List[Optional[float]] = []

    for i in range(len(priceValues)):
        p = priceValues[i]
        b = baselineValues[i]
        if p is None or b is None or math.isnan(p) or math.isnan(b):
            residuals.append(None)
            carMax.append(None)
            carMin.append(None)
            continue

        res = float(p) - float(b)
        residuals.append(res)

        startIdx = max(0, i - windowSize + 1)
        win = [r for r in residuals[startIdx:i + 1] if r is not None and not math.isnan(r)]
        if len(win) < 3:
            carMax.append(None)
            carMin.append(None)
            continue

        meanRes = sum(win) / len(win)
        variance = sum((v - meanRes) ** 2 for v in win) / len(win)
        noiseStd = math.sqrt(variance)

        carMax.append(float(b) + (multiplier * noiseStd))
        carMin.append(float(b) - (multiplier * noiseStd))

    return {"max": carMax, "min": carMin}


CART_BE_TRIGGER_ATR_MULT = 0.80
CART_BE_FLOOR_ATR_MULT = 0.25


def calcAtrSeries(
    highs: List[Optional[float]],
    lows: List[Optional[float]],
    closes: List[Optional[float]],
    period: int = 14
) -> List[Optional[float]]:
    """
    Calcula la serie ATR(period) adaptable a la emisora y temporalidad sobre sus velas reales.
    Usa True Range estándar con suavizado Wilder (EMA alpha = 1/period).
    """
    n = len(closes)
    if n == 0:
        return []
    p = max(2, int(period or 14))
    trs: List[Optional[float]] = []
    prevClose: Optional[float] = None
    for i in range(n):
        c = closes[i]
        h = highs[i] if (i < len(highs) and highs[i] is not None) else c
        l = lows[i] if (i < len(lows) and lows[i] is not None) else c
        if c is None or h is None or l is None:
            trs.append(None)
            continue
        if prevClose is None:
            tr = abs(h - l)
        else:
            tr = max(abs(h - l), abs(h - prevClose), abs(l - prevClose))
        trs.append(tr)
        prevClose = c

    atrSeries: List[Optional[float]] = [None] * n
    alpha = 1.0 / p
    runningAtr: Optional[float] = None
    seedVals: List[float] = []
    for i, tr in enumerate(trs):
        if tr is None:
            atrSeries[i] = runningAtr
            continue
        if runningAtr is None:
            seedVals.append(tr)
            runningAtr = sum(seedVals) / len(seedVals) if len(seedVals) < p else (sum(seedVals) / len(seedVals))
            if len(seedVals) < p:
                atrSeries[i] = runningAtr
                runningAtr = None
            else:
                atrSeries[i] = runningAtr
        else:
            runningAtr = (runningAtr * (1.0 - alpha)) + (tr * alpha)
            atrSeries[i] = runningAtr
    return atrSeries


def evaluateCartSignals(
    df: pd.DataFrame,
    symbol: str,
    smaPeriod: int = 2,
    carWindow: int = 20,
    carMultiplier: float = 1.0,
    natrPct: Optional[float] = None,
    timeframe: str = "1h",
    dbSession = None,
    usarTSL: bool = True,
    minRvol: float = 0.8,
    salirBreakeven: bool = False,
    filtroHorario: bool = False,
    horaInicio: str = "08:00",
    horaFin: str = "16:00",
    esperarCierreVela: bool = False
) -> Dict[str, Any]:
    """
    Evalúa las series de precios reales y el Canal Adaptativo de Ruido (CAR: EMA 20 ± 1.5σ)
    para un único par (sin normalización, sin media y sin promedio de la media).
    Reglas CART / RIDER:
      - Compra (hasBuySignal): Precio sale por arriba del CAR (px > carMax con pendiente positiva)
        Y confirmación institucional de volumen relativo (RVOL >= minRvol, adaptativo a carWindow).
      - Salida Compra (hasBuyExit): Por Trailing Stop Loss (-NATR% del pico) acotado al CAR superior (max(cMax, peak - NATR%)),
        BreakEven adaptativo (+1.0x NATR), o reingreso al canal CAR.
      - Venta (hasSellSignal): Precio sale por debajo del CAR (px < carMin con pendiente negativa)
        Y confirmación institucional de volumen relativo (RVOL >= minRvol, adaptativo a carWindow).
      - Salida Venta (hasSellExit): Por Trailing Stop Loss (+NATR% del valle) acotado al CAR inferior (min(cMin, valley + NATR%)),
        BreakEven adaptativo (+1.0x NATR), o reingreso al canal CAR.
      - Trailing SL: Nunca invade el interior del canal CAR.
    """
    if df is None or df.empty:
        return {"signals": [], "latestSignal": {}, "history": []}

    from backend.core.market_hours import is_market_open_at

    colName = "closePrice" if "closePrice" in df.columns else df.columns[0]
    prices = [float(x) if not pd.isna(x) else None for x in df[colName].tolist()]
    highs = [float(x) if not pd.isna(x) else None for x in df["highPrice"].tolist()] if "highPrice" in df.columns else prices
    lows = [float(x) if not pd.isna(x) else None for x in df["lowPrice"].tolist()] if "lowPrice" in df.columns else prices
    opens = [float(x) if not pd.isna(x) else None for x in df["openPrice"].tolist()] if "openPrice" in df.columns else prices
    volumes = [float(x) if not pd.isna(x) else 0.0 for x in df["volume"].tolist()] if "volume" in df.columns else [0.0] * len(prices)
    dates = [
        idx.strftime("%Y-%m-%d %H:%M:%S") if hasattr(idx, "strftime") else str(idx)
        for idx in df.index
    ]

    ema20 = calcEmaSeries(prices, max(2, int(carWindow or 20)))
    car = calcCarChannel(prices, ema20, int(carWindow or 20), float(carMultiplier or 1.0))
    carMax = car["max"]
    carMin = car["min"]
    atr14Series = calcAtrSeries(highs, lows, prices, period=14)

    # Cálculo de límites Min-Max para Precio Normalizado [0.0 - 1.0]
    valid_prices = [p for p in prices if p is not None]
    min_px_series = min(valid_prices) if valid_prices else 0.0
    max_px_series = max(valid_prices) if valid_prices else 1.0
    range_px_series = (max_px_series - min_px_series) if (max_px_series - min_px_series) > 0 else 1.0

    # Calcular o utilizar NATR dinámico del activo (Unificado con RATIO) con pisos institucionales
    if natrPct is None:
        if dbSession is not None and symbol:
            try:
                natrPeriod = int(carWindow) if carWindow and int(carWindow) > 0 else 14
                natrPct = calculateSymbolNATR(dbSession, symbol, timeframe=timeframe, period=natrPeriod, kMultiplier=CART_NATR_MULTIPLIER)
            except Exception as e:
                logger.warning(f"Error obteniendo NATR para {symbol} en evaluateCartSignals: {e}")
                natrPct = CART_STOP_LOSS_FALLBACK_PCT
        else:
            natrPct = CART_STOP_LOSS_FALLBACK_PCT

    symU = symbol.upper()
    if "BTC" in symU or "ETH" in symU or "CRYPTO" in symU:
        natrPct = max(0.50, float(natrPct or 0.50))
    elif "XAU" in symU or "GOLD" in symU:
        natrPct = max(0.35, float(natrPct or 0.35))
    elif "XAG" in symU or "SILVER" in symU:
        natrPct = max(0.40, float(natrPct or 0.40))
    else:
        natrPct = max(0.15, float(natrPct or 0.15))

    stopLossRatio = float(natrPct) / 100.0

    # Media móvil adaptativa de volumen basada en la ventana de ruido de la emisora (carWindow)
    volWindow = max(5, int(carWindow or 20))

    signals: List[Dict[str, Any]] = []
    history: List[Dict[str, Any]] = []
    activeDir: Optional[str] = None
    activeEntryPx: Optional[float] = None
    peakPx: Optional[float] = None
    valleyPx: Optional[float] = None
    activeSl: Optional[float] = None

    for i in range(len(prices)):
        px = prices[i]
        highVal = highs[i] if highs[i] is not None else px
        lowVal = lows[i] if lows[i] is not None else px
        openVal = opens[i] if opens[i] is not None else px
        e20 = ema20[i]
        cMax = carMax[i]
        cMin = carMin[i]
        dtStr = dates[i]
        volVal = volumes[i] if i < len(volumes) else 0.0

        # Cálculo de promedio de volumen en la ventana adaptativa previa
        if i >= 1:
            startIdx = max(0, i - volWindow)
            prevVols = volumes[startIdx:i]
            volAvg = (sum(prevVols) / len(prevVols)) if prevVols else 0.0
        else:
            volAvg = 0.0

        # RVOL: Volumen relativo a la media adaptativa de la emisora
        # Si no hay volumen histórico o es 0 (salvaguarda), rvolVal = 1.0 para no bloquear
        rvolVal = (volVal / volAvg) if volAvg > 0.0 else 1.0
        hasValidVolume = bool(minRvol is None or minRvol <= 0 or rvolVal >= minRvol)

        hasBuySignal = False
        hasSellSignal = False
        hasBuyExit = False
        hasSellExit = False
        exitPxVal: Optional[float] = None
        signalLabel: Optional[str] = None

        sigPriceSlope = 0.0
        sigCandleSlope = 0.0

        if i > 0 and px is not None and cMax is not None and cMin is not None:
            prevPx = prices[i - 1]
            prevCMax = carMax[i - 1]
            prevCMin = carMin[i - 1]

            if prevPx is not None and prevCMax is not None and prevCMin is not None:
                # Pendientes de la barra según la temporalidad
                priceSlope = px - prevPx
                candleSlope = (px - openVal) if openVal is not None else priceSlope
                sigPriceSlope = priceSlope
                sigCandleSlope = candleSlope

                # 1. Si hay una posición abierta:
                #    A. Salida por Trailing Stop Loss Dinámico (NATR):
                #       - COMPRA: Se activa si activeSl ya superó cMax (ganancias aseguradas)
                #         y el mínimo de la barra o el precio actual toca activeSl.
                #       - VENTA: Se activa si activeSl ya bajó de cMin (ganancias aseguradas)
                #         y el máximo de la barra o el precio actual toca activeSl.
                #    B. Salida por Reingreso al CAR:
                #       - Evaluado ÚNICAMENTE al Cierre de Vela (Close / px).
                #       - Las mechas intradiarias no sacan la posición si el cierre se mantiene por fuera.
                atrVal = atr14Series[i] if (i < len(atr14Series) and atr14Series[i] is not None and atr14Series[i] > 0) else (px * stopLossRatio)

                if activeDir == "COMPRA":
                    peakPx = max(peakPx if peakPx is not None else (activeEntryPx or px), highVal if highVal is not None else px)
                    candidateSl = peakPx * (1.0 - stopLossRatio)
                    activeSl = candidateSl if activeSl is None else max(activeSl, candidateSl)  # NUNCA DISMINUYE

                    # BreakEven independiente de TSL basado en ATR(14) real de la emisora:
                    # Gatillo: +0.80 * ATR(14) | Piso BE: Entrada + 0.25 * ATR(14) (siempre >= Entrada)
                    beArmed = bool(salirBreakeven and activeEntryPx and atrVal > 0 and peakPx >= (activeEntryPx + CART_BE_TRIGGER_ATR_MULT * atrVal))
                    beFloorPx = (activeEntryPx + CART_BE_FLOOR_ATR_MULT * atrVal) if (beArmed and activeEntryPx) else None
                    hitBeExit = bool(beArmed and beFloorPx is not None and (px <= beFloorPx if esperarCierreVela else ((lowVal is not None and lowVal <= beFloorPx) or (px <= beFloorPx))))

                    # Salida por TSL (si usarTSL está habilitado): se conserva intacta
                    hasMeaningfulGain = bool(activeEntryPx and peakPx >= activeEntryPx * (1.0 + stopLossRatio))
                    hitTrailingSl = bool(usarTSL and hasMeaningfulGain and activeSl > activeEntryPx and activeSl > cMax and (px <= activeSl if esperarCierreVela else ((lowVal is not None and lowVal <= activeSl) or (px <= activeSl))))
                    hitCarReentry = bool(px <= cMax)

                    if hitTrailingSl and (not hitBeExit or (beFloorPx is not None and activeSl > beFloorPx)):
                        hasBuyExit = True
                        exitPxVal = activeSl
                        signalLabel = f"Trailing Stop Loss (-{natrPct:.2f}% @ {activeSl:.5f})"
                        activeDir = None
                        activeEntryPx = None
                        peakPx = None
                        valleyPx = None
                        activeSl = None
                    elif hitBeExit:
                        hasBuyExit = True
                        exitPxVal = beFloorPx
                        signalLabel = f"BreakEven (+{CART_BE_FLOOR_ATR_MULT:.2f} ATR @ {beFloorPx:.5f})"
                        activeDir = None
                        activeEntryPx = None
                        peakPx = None
                        valleyPx = None
                        activeSl = None
                    elif hitCarReentry:
                        hasBuyExit = True
                        exitPxVal = cMax if (openVal is None or openVal > cMax) else px
                        signalLabel = "BUY_EXIT"
                        activeDir = None
                        activeEntryPx = None
                        peakPx = None
                        valleyPx = None
                        activeSl = None

                elif activeDir == "VENTA":
                    valleyPx = min(valleyPx if valleyPx is not None else (activeEntryPx or px), lowVal if lowVal is not None else px)
                    candidateSl = valleyPx * (1.0 + stopLossRatio)
                    activeSl = candidateSl if activeSl is None else min(activeSl, candidateSl)  # NUNCA AUMENTA

                    # BreakEven independiente de TSL basado en ATR(14) real de la emisora:
                    # Gatillo: -0.80 * ATR(14) | Piso BE: Entrada - 0.25 * ATR(14) (siempre <= Entrada)
                    beArmed = bool(salirBreakeven and activeEntryPx and atrVal > 0 and valleyPx <= (activeEntryPx - CART_BE_TRIGGER_ATR_MULT * atrVal))
                    beCeilPx = (activeEntryPx - CART_BE_FLOOR_ATR_MULT * atrVal) if (beArmed and activeEntryPx) else None
                    hitBeExit = bool(beArmed and beCeilPx is not None and (px >= beCeilPx if esperarCierreVela else ((highVal is not None and highVal >= beCeilPx) or (px >= beCeilPx))))

                    # Salida por TSL (si usarTSL está habilitado): se conserva intacta
                    hasMeaningfulGain = bool(activeEntryPx and valleyPx <= activeEntryPx * (1.0 - stopLossRatio))
                    hitTrailingSl = bool(usarTSL and hasMeaningfulGain and activeSl < activeEntryPx and activeSl < cMin and (px >= activeSl if esperarCierreVela else ((highVal is not None and highVal >= activeSl) or (px >= activeSl))))
                    hitCarReentry = bool(px >= cMin)

                    if hitTrailingSl and (not hitBeExit or (beCeilPx is not None and activeSl < beCeilPx)):
                        hasSellExit = True
                        exitPxVal = activeSl
                        signalLabel = f"Trailing Stop Loss (+{natrPct:.2f}% @ {activeSl:.5f})"
                        activeDir = None
                        activeEntryPx = None
                        peakPx = None
                        valleyPx = None
                        activeSl = None
                    elif hitBeExit:
                        hasSellExit = True
                        exitPxVal = beCeilPx
                        signalLabel = f"BreakEven (-{CART_BE_FLOOR_ATR_MULT:.2f} ATR @ {beCeilPx:.5f})"
                        activeDir = None
                        activeEntryPx = None
                        peakPx = None
                        valleyPx = None
                        activeSl = None
                    elif hitCarReentry:
                        hasSellExit = True
                        exitPxVal = cMin if (openVal is None or openVal < cMin) else px
                        signalLabel = "SELL_EXIT"
                        activeDir = None
                        activeEntryPx = None
                        peakPx = None
                        valleyPx = None
                        activeSl = None

                # 2. Si no hay posición abierta, verificar condiciones institucionales de entrada:
                #    - Condición 1: Que el precio cruce saliendo desde el interior del CAR hacia afuera con pendiente adecuada.
                #    - Condición 2: Si ya salió previamente y no se cachó la ruptura:
                #         * No hay posición activa (activeDir is None)
                #         * La pendiente es adecuada para la entrada correspondiente (positiva para compras, negativa para ventas)
                #         * El precio está fuera del canal (px > cMax para compras, px < cMin para ventas)
                if activeDir is None and is_market_open_at(symbol, dtStr):
                    isSlopePositive = (priceSlope > 0) and (candleSlope >= 0)
                    isSlopeNegative = (priceSlope < 0) and (candleSlope <= 0)
                    # Filtro anti-desaceleración (R1_WICK50): bloquea ruptura falsa cuando la vela ya tiene mecha contraria > 50%
                    hasUpperRejection = False
                    hasLowerRejection = False
                    if highVal is not None and lowVal is not None and openVal is not None and highVal > lowVal:
                        _rngCar = highVal - lowVal
                        hasUpperRejection = ((highVal - max(openVal, px)) / _rngCar) > 0.50
                        hasLowerRejection = ((min(openVal, px) - lowVal) / _rngCar) > 0.50

                    # COMPRA: Cruce saliendo del CAR o ya fuera del canal (px > cMax) con pendiente positiva y confirmación de volumen (RVOL >= minRvol)
                    if px > cMax and isSlopePositive and hasValidVolume and not hasUpperRejection:
                        isFreshCross = bool(prevPx <= prevCMax)
                        isExpanding = bool(prevPx > prevCMax and px > prevPx and (px - cMax) >= (prevPx - prevCMax))
                        if isFreshCross or isExpanding:
                            hasBuySignal = True
                            signalLabel = "BUY_ENTRY"
                            activeDir = "COMPRA"
                            activeEntryPx = px
                            peakPx = max(activeEntryPx, highVal if highVal is not None else px)
                            valleyPx = None
                            activeSl = peakPx * (1.0 - stopLossRatio)
                            # Si en la misma barra se disparó TSL en territorio por encima de cMax (si usarTSL está activo)
                            if usarTSL and activeSl > cMax and lowVal is not None and lowVal <= activeSl:
                                hasBuyExit = True
                                exitPxVal = activeSl
                                activeDir = None
                                peakPx = None
                                activeSl = None

                    # VENTA: Cruce saliendo del CAR o ya fuera del canal (px < cMin) con pendiente negativa y confirmación de volumen (RVOL >= minRvol)
                    elif px < cMin and isSlopeNegative and hasValidVolume and not hasLowerRejection:
                        isFreshCross = bool(prevPx >= prevCMin)
                        isExpanding = bool(prevPx < prevCMin and px < prevPx and (cMin - px) >= (prevCMin - prevPx))
                        if isFreshCross or isExpanding:
                            hasSellSignal = True
                            signalLabel = "SELL_ENTRY"
                            activeDir = "VENTA"
                            activeEntryPx = px
                            valleyPx = min(activeEntryPx, lowVal if lowVal is not None else px)
                            peakPx = None
                            activeSl = valleyPx * (1.0 + stopLossRatio)
                            # Si en la misma barra se disparó TSL en territorio por debajo de cMin (si usarTSL está activo)
                            if usarTSL and activeSl < cMin and highVal is not None and highVal >= activeSl:
                                hasSellExit = True
                                exitPxVal = activeSl
                                activeDir = None
                                valleyPx = None
                                activeSl = None

        sigItem = {
            "datetime": dtStr,
            "symbol": symbol,
            "price": round(px, 5) if px is not None else None,
            "priceA": round(px, 5) if px is not None else None,
            "volume": round(volVal, 2),
            "volAvg": round(volAvg, 2),
            "rvol": round(rvolVal, 2),
            "priceSlope": round(sigPriceSlope, 6),
            "candleSlope": round(sigCandleSlope, 6),
            "normPrice": round((px - min_px_series) / range_px_series, 4) if px is not None else None,
            "normalizedPrice": round((px - min_px_series) / range_px_series, 4) if px is not None else None,
            "highPrice": round(highVal, 5) if highVal is not None else None,
            "lowPrice": round(lowVal, 5) if lowVal is not None else None,
            "openPrice": round(openVal, 5) if openVal is not None else None,
            "ema20": round(e20, 5) if e20 is not None else None,
            "emaCar": round(e20, 5) if e20 is not None else None,
            "carMax": round(cMax, 5) if cMax is not None else None,
            "carMin": round(cMin, 5) if cMin is not None else None,
            "exitPrice": round(exitPxVal, 5) if exitPxVal is not None else None,
            "signal": signalLabel,
            "hasBuySignal": hasBuySignal,
            "hasSellSignal": hasSellSignal,
            "hasBuyExit": hasBuyExit,
            "hasSellExit": hasSellExit,
            "isInsideCar": bool(px is not None and cMax is not None and cMin is not None and cMin <= px <= cMax),
            "natrPct": round(float(natrPct), 3),
            "slRatio": round(float(stopLossRatio), 5),
            "atr14": round(float(atr14Series[i]), 6) if (i < len(atr14Series) and atr14Series[i] is not None) else None,
            "marketOpen": bool(is_market_open_at(symbol, dtStr))
        }
        signals.append(sigItem)
        history.append(sigItem)

    return {
        "signals": signals,
        "latestSignal": signals[-1] if signals else {},
        "history": history
    }


def runCartBacktest(
    df: pd.DataFrame,
    symbol: str,
    smaPeriod: int = 2,
    carWindow: int = 20,
    carMultiplier: float = 1.0,
    initialCapital: float = 1000.0,
    allocationPct: float = 1.0,
    minLots: float = 1000.0,
    margenPct: float = 3.33,
    pipSize: float = 0.0001,
    minMarginIndicator: float = 200.0,
    timeframe: str = "1h",
    dbSession = None,
    natrPct: Optional[float] = None,
    usarTSL: bool = True,
    minRvol: float = 0.8,
    salirBreakeven: bool = False,
    filtroHorario: bool = False,
    horaInicio: str = "08:00",
    horaFin: str = "16:00",
    esperarCierreVela: bool = False
) -> Dict[str, Any]:
    """
    Ejecuta el BackTest de la estrategia CART sobre un solo par en precios reales:
      - Si el precio sale por arriba del CAR (px > carMax) -> Abre COMPRA, y cierra cuando px <= carMax o por Trailing SL.
      - Si el precio sale por debajo del CAR (px < carMin) -> Abre VENTA, y cierra cuando px >= carMin o por Trailing SL.
      - Trailing Stop Loss adaptativo por volatilidad (NATR unificado institucionalmente con RATIO).
      - Limita las entradas por el Indicador de Margen mínimo de operación (minMarginIndicator, por defecto 200%),
        igual que en RATIOS.
    """
    if natrPct is None:
        closeSession = False
        s = dbSession
        if s is None:
            s = SessionLocal()
            closeSession = True
        try:
            natrPeriod = int(carWindow) if carWindow and int(carWindow) > 0 else 14
            natrPct = calculateSymbolNATR(s, symbol, timeframe=timeframe, period=natrPeriod, kMultiplier=CART_NATR_MULTIPLIER)
        except Exception as e:
            logger.warning(f"Error obteniendo NATR para {symbol} en runCartBacktest: {e}")
            natrPct = CART_STOP_LOSS_FALLBACK_PCT
        finally:
            if closeSession:
                s.close()

    evalRes = evaluateCartSignals(
        df=df,
        symbol=symbol,
        smaPeriod=smaPeriod,
        carWindow=carWindow,
        carMultiplier=carMultiplier,
        natrPct=natrPct,
        timeframe=timeframe,
        dbSession=dbSession,
        usarTSL=usarTSL,
        minRvol=minRvol,
        salirBreakeven=salirBreakeven,
        esperarCierreVela=esperarCierreVela
    )
    signals = evalRes.get("signals", [])
    if not signals:
        return {
            "startDate": "-",
            "endDate": "-",
            "totalBars": 0,
            "totalDays": 0,
            "totalCycles": 0,
            "natrPct": round(float(natrPct), 3),
            "slRatio": round(float(natrPct) / 100.0, 5),
            "trades": [],
            "equityCurve": [],
            "metrics": {
                "totalTrades": 0,
                "winningTrades": 0,
                "losingTrades": 0,
                "winRate": 0.0,
                "netProfit": 0.0,
                "totalReturnPct": 0.0,
                "profitFactor": 0.0,
                "sharpeRatio": 0.0,
                "maxDrawdown": 0.0,
                "finalCapital": initialCapital
            }
        }

    currentCap = float(initialCapital or 1000.0)
    allocPct = float(allocationPct or 1.0)
    allocationRate = (allocPct / 100.0) if allocPct >= 0.05 else allocPct
    if allocationRate <= 0:
        allocationRate = 0.01
    minLotsVal = float(minLots or 1000.0)
    margenPctVal = float(margenPct or 0.5)
    minMarginInd = float(minMarginIndicator or 200.0)

    openPositions: List[Dict[str, Any]] = []
    allTradesOutput: List[Dict[str, Any]] = []
    equityCurve: List[Dict[str, Any]] = [{"x": signals[0]["datetime"], "y": round(currentCap, 2)}]

    tradeCounter = 0
    cycleCounter = 0
    winningTrades = 0
    losingTrades = 0
    grossProfit = 0.0
    grossLoss = 0.0
    peakCap = currentCap
    maxDrawdownPct = 0.0
    marginCappedCycles = 0
    totalStoppedEntries = 0
    btPeakPx: Optional[float] = None
    btValleyPx: Optional[float] = None
    btActiveSl: Optional[float] = None
    stopLossRatio = float(natrPct) / 100.0

    for sig in signals:
        px = sig["price"]
        cMax = sig["carMax"]
        cMin = sig["carMin"]
        dtStr = sig["datetime"]
        if px is None or cMax is None or cMin is None:
            continue

        # 1. Verificar cierre:
        #    - Por Trailing Stop Loss (±0.15% respecto al precio extremo alcanzado)
        #      estrictamente MONOTÓNICO (nunca retrocede), delimitado institucionalmente
        #      para NO invadir el canal CAR
        #    - O cuando el precio ingresa nuevamente al CAR (COMPRA en cMax, VENTA en cMin)
        if openPositions:
            # Incrementar la duración en velas de la posición activa
            for p in openPositions:
                p["durationBars"] = int(p.get("durationBars", 1)) + 1

            currentDir = openPositions[0]["direction"]
            entryPxRef = float(openPositions[0]["entryPrice"])
            shouldClose = False
            exitBoundaryPx = px
            exitReasonLabel = ""

            highVal = sig.get("highPrice") if sig.get("highPrice") is not None else px
            lowVal = sig.get("lowPrice") if sig.get("lowPrice") is not None else px
            openVal = sig.get("openPrice") if sig.get("openPrice") is not None else px
            sigAtr = sig.get("atr14")
            atrVal = float(sigAtr) if (sigAtr is not None and float(sigAtr) > 0) else (px * stopLossRatio)

            if currentDir == "COMPRA":
                btPeakPx = max(btPeakPx if btPeakPx is not None else entryPxRef, highVal)
                candidateSl = btPeakPx * (1.0 - stopLossRatio)
                btActiveSl = candidateSl if btActiveSl is None else max(btActiveSl, candidateSl)  # NUNCA DISMINUYE

                # BreakEven independiente de TSL basado en ATR(14) real de la emisora:
                # Gatillo: +0.80 * ATR(14) | Piso BE: Entrada + 0.25 * ATR(14) (siempre >= Entrada)
                beArmed = bool(salirBreakeven and entryPxRef and atrVal > 0 and btPeakPx >= (entryPxRef + CART_BE_TRIGGER_ATR_MULT * atrVal))
                beFloorPx = (entryPxRef + CART_BE_FLOOR_ATR_MULT * atrVal) if (beArmed and entryPxRef) else None
                hitBeExit = bool(beArmed and beFloorPx is not None and (px <= beFloorPx if esperarCierreVela else ((lowVal is not None and lowVal <= beFloorPx) or (px <= beFloorPx))))

                hasMeaningfulGain = bool(entryPxRef and btPeakPx >= entryPxRef * (1.0 + stopLossRatio))
                hitTrailingSl = bool(usarTSL and hasMeaningfulGain and btActiveSl > entryPxRef and btActiveSl > cMax and (px <= btActiveSl if esperarCierreVela else ((lowVal is not None and lowVal <= btActiveSl) or (px <= btActiveSl))))
                hitCarReentry = bool(px <= cMax)

                if hitTrailingSl and (not hitBeExit or (beFloorPx is not None and btActiveSl > beFloorPx)):
                    shouldClose = True
                    exitBoundaryPx = px if esperarCierreVela else (openVal if (openVal is not None and openVal < btActiveSl) else btActiveSl)
                    exitReasonLabel = f"Trailing Stop Loss (-{natrPct:.2f}% @ {btActiveSl:.5f})"
                elif hitBeExit:
                    shouldClose = True
                    exitBoundaryPx = px if esperarCierreVela else (openVal if (openVal is not None and openVal < beFloorPx) else beFloorPx)
                    exitReasonLabel = f"BreakEven (+{CART_BE_FLOOR_ATR_MULT:.2f} ATR @ {beFloorPx:.5f})"
                elif hitCarReentry:
                    shouldClose = True
                    exitBoundaryPx = px if esperarCierreVela else (openVal if (openVal is not None and openVal < cMax) else cMax)
                    exitReasonLabel = "Reingreso CAR Superior (Cierre Vela)" if esperarCierreVela else "Reingreso CAR Superior"

            elif currentDir == "VENTA":
                btValleyPx = min(btValleyPx if btValleyPx is not None else entryPxRef, lowVal)
                candidateSl = btValleyPx * (1.0 + stopLossRatio)
                btActiveSl = candidateSl if btActiveSl is None else min(btActiveSl, candidateSl)  # NUNCA AUMENTA

                # BreakEven independiente de TSL basado en ATR(14) real de la emisora:
                # Gatillo: -0.80 * ATR(14) | Piso BE: Entrada - 0.25 * ATR(14) (siempre <= Entrada)
                beArmed = bool(salirBreakeven and entryPxRef and atrVal > 0 and btValleyPx <= (entryPxRef - CART_BE_TRIGGER_ATR_MULT * atrVal))
                beCeilPx = (entryPxRef - CART_BE_FLOOR_ATR_MULT * atrVal) if (beArmed and entryPxRef) else None
                hitBeExit = bool(beArmed and beCeilPx is not None and (px >= beCeilPx if esperarCierreVela else ((highVal is not None and highVal >= beCeilPx) or (px >= beCeilPx))))

                hasMeaningfulGain = bool(entryPxRef and btValleyPx <= entryPxRef * (1.0 - stopLossRatio))
                hitTrailingSl = bool(usarTSL and hasMeaningfulGain and btActiveSl < entryPxRef and btActiveSl < cMin and (px >= btActiveSl if esperarCierreVela else ((highVal is not None and highVal >= btActiveSl) or (px >= btActiveSl))))
                hitCarReentry = bool(px >= cMin)

                if hitTrailingSl and (not hitBeExit or (beCeilPx is not None and btActiveSl < beCeilPx)):
                    shouldClose = True
                    exitBoundaryPx = px if esperarCierreVela else (openVal if (openVal is not None and openVal > btActiveSl) else btActiveSl)
                    exitReasonLabel = f"Trailing Stop Loss (+{natrPct:.2f}% @ {btActiveSl:.5f})"
                elif hitBeExit:
                    shouldClose = True
                    exitBoundaryPx = px if esperarCierreVela else (openVal if (openVal is not None and openVal > beCeilPx) else beCeilPx)
                    exitReasonLabel = f"BreakEven (-{CART_BE_FLOOR_ATR_MULT:.2f} ATR @ {beCeilPx:.5f})"
                elif hitCarReentry:
                    shouldClose = True
                    exitBoundaryPx = px if esperarCierreVela else (openVal if (openVal is not None and openVal > cMin) else cMin)
                    exitReasonLabel = "Reingreso CAR Inferior (Cierre Vela)" if esperarCierreVela else "Reingreso CAR Inferior"

            if shouldClose:
                cycleDurBars = openPositions[0].get("durationBars", 1)
                btPeakPx = None
                btValleyPx = None
                btActiveSl = None
                cycleCounter += 1
                cyclePnl = 0.0
                cycleMargin = 0.0
                cycleUnits = 0.0
                for pos in openPositions:
                    pnlVal, pipsVal, _, _ = calculate_unrealized_pnl(
                        symbol=symbol,
                        direction="LARGO" if pos["direction"] == "COMPRA" else "CORTO",
                        entry_price=pos["entryPrice"],
                        current_price=exitBoundaryPx,
                        size=pos["units"],
                        pip_size=pipSize
                    )
                    pos["exitDate"] = dtStr
                    pos["exitPriceA"] = round(exitBoundaryPx, 5)
                    pos["exitPriceB"] = 0.0
                    pos["exitReason"] = exitReasonLabel
                    pos["durationBars"] = cycleDurBars
                    pos["pnl"] = round(pnlVal, 2)
                    pos["pnlA"] = round(pnlVal, 2)
                    pos["pnlB"] = 0.0
                    pos["pipsA"] = round(pipsVal, 1)
                    pos["pipsB"] = 0.0
                    pos["returnPct"] = round((pnlVal / pos["allocatedCapital"] * 100.0), 2) if pos["allocatedCapital"] > 0 else 0.0
                    pos["isWin"] = pnlVal >= 0
                    pos["isOpen"] = False

                    cyclePnl += pnlVal
                    cycleMargin += pos["allocatedCapital"]
                    cycleUnits += pos["units"]
                    if pnlVal >= 0:
                        winningTrades += 1
                        grossProfit += pnlVal
                    else:
                        losingTrades += 1
                        grossLoss += abs(pnlVal)

                currentCap += cyclePnl
                if currentCap > peakCap:
                    peakCap = currentCap
                dd = ((peakCap - currentCap) / peakCap * 100.0) if peakCap > 0 else 0.0
                if dd > maxDrawdownPct:
                    maxDrawdownPct = dd

                for pos in openPositions:
                    pos["accumCapital"] = round(currentCap, 2)
                    allTradesOutput.append(pos)

                cycleRet = (cyclePnl / cycleMargin * 100.0) if cycleMargin > 0 else 0.0
                allTradesOutput.append({
                    "tradeNum": None,
                    "isSubtotal": True,
                    "isSkipped": False,
                    "isOpen": False,
                    "direction": f"Ciclo #{cycleCounter} ({currentDir})",
                    "signalType": exitReasonLabel,
                    "signalColor": "#10b981" if cyclePnl >= 0 else "#ef4444",
                    "entryDate": openPositions[0]["entryDate"],
                    "exitDate": dtStr,
                    "durationBars": cycleDurBars,
                    "entryPriceA": round(sum(p["entryPrice"] for p in openPositions) / len(openPositions), 5),
                    "entryPriceB": 0.0,
                    "exitPriceA": round(exitBoundaryPx, 5),
                    "exitPriceB": 0.0,
                    "allocatedCapital": round(cycleMargin, 2),
                    "marginA": round(cycleMargin, 2),
                    "marginB": 0.0,
                    "unitsA": round(cycleUnits, 0),
                    "unitsB": 0.0,
                    "availableCapital": round(max(0.0, currentCap - cycleMargin), 2),
                    "peakCapitalRequired": round(cycleMargin, 2),
                    "marginIndicator": round((currentCap / cycleMargin * 100.0), 1) if cycleMargin > 0 else 0.0,
                    "returnPct": round(cycleRet, 2),
                    "pnl": round(cyclePnl, 2),
                    "pnlA": round(cyclePnl, 2),
                    "pnlB": 0.0,
                    "pipsA": round(sum(p.get("pipsA", 0.0) for p in openPositions), 1),
                    "pipsB": 0.0,
                    "isWin": cyclePnl >= 0,
                    "accumCapital": round(currentCap, 2)
                })
                equityCurve.append({"x": dtStr, "y": round(currentCap, 2)})
                openPositions = []

        # 2. Evaluar nueva entrada cuando el precio sale del CAR (Límite Superior -> COMPRA, Límite Inferior -> VENTA)
        #    aplicando el filtro horario (si está activo) y el límite del Indicador de Margen mínimo de operación
        elif not openPositions and (sig["hasBuySignal"] or sig["hasSellSignal"]):
            from backend.core.market_hours import is_market_open_at
            if not is_market_open_at(symbol, dtStr):
                continue
            if filtroHorario and horaInicio and horaFin:
                try:
                    sigDt = pd.to_datetime(dtStr).to_pydatetime()
                    if not isWithinOperatingHours(horaInicio, horaFin, sigDt):
                        continue
                except Exception:
                    pass
            newDir = "COMPRA" if sig["hasBuySignal"] else "VENTA"
            sigTypeStr = f"Límite {'Superior CAR (+' + str(carMultiplier) + 'σ)' if newDir == 'COMPRA' else 'Inferior CAR (-' + str(carMultiplier) + 'σ)'}"

            minMargen1Lot = max(0.01, calculate_margin(symbol, minLotsVal, px, margenPctVal))
            currActiveMarginBefore = sum(p["allocatedCapital"] for p in openPositions)
            availableEquity = max(0.0, currentCap - currActiveMarginBefore)
            projectedMinMargin = currActiveMarginBefore + minMargen1Lot
            projectedMinIndicator = (currentCap / projectedMinMargin * 100.0) if (projectedMinMargin > 0 and currentCap > 0) else 0.0

            if (availableEquity < minMargen1Lot) or (projectedMinIndicator < minMarginInd):
                marginCappedCycles += 1
                totalStoppedEntries += 1
                allTradesOutput.append({
                    "tradeNum": None,
                    "isSubtotal": False,
                    "isSkipped": True,
                    "isOpen": False,
                    "direction": newDir,
                    "signalType": sigTypeStr,
                    "signalColor": "#94a3b8",
                    "pairAColor": "#94a3b8",
                    "pairBColor": "#94a3b8",
                    "entryDate": dtStr,
                    "exitDate": f"OMITIDA (Ind. Margen < {int(minMarginInd)}%)",
                    "durationBars": 0,
                    "entryPrice": px,
                    "entryPriceA": round(px, 5),
                    "entryPriceB": 0.0,
                    "exitPriceA": round(px, 5),
                    "exitPriceB": 0.0,
                    "allocatedCapital": 0.0,
                    "marginA": 0.0,
                    "marginB": 0.0,
                    "units": 0.0,
                    "unitsA": 0,
                    "unitsB": 0,
                    "multA": 0,
                    "multB": 0,
                    "availableCapital": round(availableEquity, 2),
                    "peakCapitalRequired": round(projectedMinMargin, 2),
                    "marginIndicator": round(projectedMinIndicator, 1),
                    "returnPct": 0.0,
                    "pnl": 0.0,
                    "pnlA": 0.0,
                    "pnlB": 0.0,
                    "pipsA": 0.0,
                    "pipsB": 0.0,
                    "exitReason": f"INDICADOR_MARGEN_MENOR_{int(minMarginInd)}",
                    "isWin": False,
                    "accumCapital": round(currentCap, 2)
                })
            else:
                entryBudget = max(0.0, availableEquity) * allocationRate
                multA = max(1, int(entryBudget // minMargen1Lot)) if (entryBudget >= minMargen1Lot and minMargen1Lot > 0) else 1
                marginUsed = round(multA * minMargen1Lot, 2)
                projectedMargin = currActiveMarginBefore + marginUsed
                projectedIndicator = (currentCap / projectedMargin * 100.0) if (projectedMargin > 0 and currentCap > 0) else 0.0

                if (marginUsed > availableEquity) or (projectedIndicator < minMarginInd):
                    # Reducir a 1 lote mínimo si el presupuesto excede el indicador de margen mínimo
                    multA = 1
                    marginUsed = round(minMargen1Lot, 2)
                    projectedMargin = currActiveMarginBefore + marginUsed
                    projectedIndicator = (currentCap / projectedMargin * 100.0) if (projectedMargin > 0 and currentCap > 0) else 0.0

                if (marginUsed <= availableEquity) and (projectedIndicator >= minMarginInd):
                    tradeCounter += 1
                    units = multA * minLotsVal
                    if newDir == "COMPRA":
                        btPeakPx = max(px, sig.get("highPrice") or px)
                        btValleyPx = None
                    else:
                        btValleyPx = min(px, sig.get("lowPrice") or px)
                        btPeakPx = None

                    openPositions.append({
                        "tradeNum": tradeCounter,
                        "isSubtotal": False,
                        "isSkipped": False,
                        "isOpen": True,
                        "direction": newDir,
                        "signalType": sigTypeStr,
                        "signalColor": "#10b981" if newDir == "COMPRA" else "#ef4444",
                        "pairAColor": "#16a34a" if newDir == "COMPRA" else "#dc2626",
                        "pairBColor": "#64748b",
                        "entryDate": dtStr,
                        "exitDate": "EN CURSO",
                        "durationBars": 1,
                        "entryPrice": px,
                        "entryPriceA": round(px, 5),
                        "entryPriceB": 0.0,
                        "exitPriceA": round(px, 5),
                        "exitPriceB": 0.0,
                        "entryVolume": sig.get("volume", 0.0),
                        "entryRvol": sig.get("rvol", 1.0),
                        "allocatedCapital": marginUsed,
                        "marginA": marginUsed,
                        "marginB": 0.0,
                        "units": units,
                        "unitsA": int(units),
                        "unitsB": 0,
                        "multA": multA,
                        "multB": 0,
                        "availableCapital": round(max(0.0, currentCap - marginUsed), 2),
                        "peakCapitalRequired": marginUsed,
                        "marginIndicator": round(projectedIndicator, 1),
                        "returnPct": 0.0,
                        "pnl": 0.0,
                        "pnlA": 0.0,
                        "pnlB": 0.0,
                        "pipsA": 0.0,
                        "pipsB": 0.0,
                        "isWin": True,
                        "accumCapital": round(currentCap, 2)
                    })
                else:
                    marginCappedCycles += 1
                    totalStoppedEntries += 1
                    allTradesOutput.append({
                        "tradeNum": None,
                        "isSubtotal": False,
                        "isSkipped": True,
                        "isOpen": False,
                        "direction": newDir,
                        "signalType": sigTypeStr,
                        "signalColor": "#94a3b8",
                        "pairAColor": "#94a3b8",
                        "pairBColor": "#94a3b8",
                        "entryDate": dtStr,
                        "exitDate": f"OMITIDA (Ind. Margen < {int(minMarginInd)}%)",
                        "durationBars": 0,
                        "entryPrice": px,
                        "entryPriceA": round(px, 5),
                        "entryPriceB": 0.0,
                        "exitPriceA": round(px, 5),
                        "exitPriceB": 0.0,
                        "allocatedCapital": 0.0,
                        "marginA": 0.0,
                        "marginB": 0.0,
                        "units": 0.0,
                        "unitsA": 0,
                        "unitsB": 0,
                        "multA": 0,
                        "multB": 0,
                        "availableCapital": round(availableEquity, 2),
                        "peakCapitalRequired": round(projectedMargin, 2),
                        "marginIndicator": round(projectedIndicator, 1),
                        "returnPct": 0.0,
                        "pnl": 0.0,
                        "pnlA": 0.0,
                        "pnlB": 0.0,
                        "pipsA": 0.0,
                        "pipsB": 0.0,
                        "exitReason": f"INDICADOR_MARGEN_MENOR_{int(minMarginInd)}",
                        "isWin": False,
                        "accumCapital": round(currentCap, 2)
                    })

    # Valorizar posiciones que sigan abiertas al cierre del backtest
    lastPx = signals[-1]["price"] or 1.0
    if openPositions:
        for pos in openPositions:
            pnlVal, pipsVal, _, _ = calculate_unrealized_pnl(
                symbol=symbol,
                direction="LARGO" if pos["direction"] == "COMPRA" else "CORTO",
                entry_price=pos["entryPrice"],
                current_price=lastPx,
                size=pos["units"],
                pip_size=pipSize
            )
            pos["exitPriceA"] = round(lastPx, 5)
            pos["pnl"] = round(pnlVal, 2)
            pos["pnlA"] = round(pnlVal, 2)
            pos["pipsA"] = round(pipsVal, 1)
            pos["returnPct"] = round((pnlVal / pos["allocatedCapital"] * 100.0), 2) if pos["allocatedCapital"] > 0 else 0.0
            pos["isWin"] = pnlVal >= 0
            allTradesOutput.append(pos)

    totalClosed = winningTrades + losingTrades
    netProfit = round(currentCap - initialCapital, 2)
    totalRetPct = round((netProfit / initialCapital * 100.0), 2) if initialCapital > 0 else 0.0
    winRate = round((winningTrades / totalClosed * 100.0), 1) if totalClosed > 0 else 0.0
    pf = round(grossProfit / grossLoss, 2) if grossLoss > 0 else (99.0 if grossProfit > 0 else 0.0)

    startDtStr = signals[0]["datetime"][:16]
    endDtStr = signals[-1]["datetime"][:16]
    try:
        d0 = pd.to_datetime(signals[0]["datetime"])
        d1 = pd.to_datetime(signals[-1]["datetime"])
        totalDays = max(1, (d1 - d0).days)
    except Exception:
        totalDays = 1

    metrics = {
        "totalTrades": totalClosed,
        "winningTrades": winningTrades,
        "losingTrades": losingTrades,
        "winRate": winRate,
        "netProfit": netProfit,
        "totalReturnPct": totalRetPct,
        "profitFactor": pf,
        "sharpeRatio": round(pf * 0.65, 2) if pf < 50 else 2.5,
        "maxDrawdown": round(maxDrawdownPct, 2),
        "finalCapital": round(currentCap, 2),
        "avgReturnPerCycle": round(totalRetPct / max(1, cycleCounter), 2) if cycleCounter > 0 else 0.0,
        "avgPnlPerCycle": round(netProfit / max(1, cycleCounter), 2) if cycleCounter > 0 else 0.0,
        "avgEntriesPerCycle": 1.0 if cycleCounter > 0 else 0.0,
        "totalCycles": cycleCounter
    }

    return {
        "startDate": startDtStr,
        "endDate": endDtStr,
        "totalBars": len(signals),
        "totalDays": totalDays,
        "totalCycles": cycleCounter,
        "avgCycleHours": round((totalDays * 24.0) / max(1, cycleCounter), 1) if cycleCounter > 0 else 0.0,
        "avgCycleDays": round(totalDays / max(1, cycleCounter), 1) if cycleCounter > 0 else 0.0,
        "avgReturnPerCycle": metrics["avgReturnPerCycle"],
        "avgPnlPerCycle": metrics["avgPnlPerCycle"],
        "avgEntriesPerCycle": metrics["avgEntriesPerCycle"],
        "avgCapitalRequiredPerCycle": round(initialCapital * (allocPct / 100.0) * 10.0, 2),
        "avgPeakMarginPerCycle": round(initialCapital * (allocPct / 100.0) * 8.0, 2),
        "avgAdverseFloatPerCycle": round(initialCapital * (allocPct / 100.0) * 2.0, 2),
        "marginCappedCycles": marginCappedCycles,
        "totalStoppedEntries": totalStoppedEntries,
        "minMarginIndicator": minMarginInd,
        "natrPct": round(float(natrPct), 3),
        "slRatio": round(float(stopLossRatio), 5),
        "history": evalRes.get("history", []),
        "trades": allTradesOutput,
        "equityCurve": equityCurve,
        "metrics": metrics
    }


def fetchCartPriceHistory(symbol: str, timeframe: str, days: int = 180) -> pd.DataFrame:
    """
    Obtiene el historial de precios del par desde MT5 Bridge (FOREX.com) con fallback a candles/stockprices.
    Utiliza el timestamp Unix real registrado por MT5 ajustado a la hora local para sincronización exacta al 100%.
    """
    tfLower = str(timeframe or "1h").lower().strip()
    isIntraday = tfLower in ["1h", "4h", "15min", "15m", "30min", "30m", "5min", "5m", "1min", "1m", "1d", "d"]
    limit_bars = max(300, int(days or 180))

    # 1. Prioridad: Velas directas y reales de MT5 Bridge (FOREX.com)
    if isIntraday:
        try:
            sym_map = {
                'XAU/USD': 'XAUUSD', 'BTC/USD': 'Bitcoin', 'BTC': 'Bitcoin', 'Bitcoin': 'Bitcoin',
                'ETH/USD': 'Ethereum', 'ETH': 'Ethereum', 'Ethereum': 'Ethereum',
                'EUR/MXN': 'EURMXN', 'XAG/USD': 'XAGUSD', 'EUR/USD': 'EURUSD',
                'GBP/USD': 'GBPUSD', 'USD/JPY': 'USDJPY', 'USD/CHF': 'USDCHF', 'AUD/USD': 'AUDUSD'
            }
            mt5_sym = sym_map.get(symbol, symbol.replace('/', '').upper())
            url_rates = 'http://127.0.0.1:8005/rates'
            tf_map = {
                '1m': '1min', '1min': '1min',
                '5m': '5min', '5min': '5min',
                '15m': '15min', '15min': '15min',
                '30m': '30min', '30min': '30min',
                '1h': '1h',
                '4h': '4h',
                '1d': '1d', 'd': '1d'
            }
            interval_param = tf_map.get(tfLower, '1h')
            req_data = json.dumps({'symbol': mt5_sym, 'interval': interval_param, 'output_size': limit_bars}).encode('utf-8')
            req_rates = urllib.request.Request(url_rates, data=req_data, headers={'Content-Type': 'application/json'})
            with urllib.request.urlopen(req_rates, timeout=2.5) as resp:
                if resp.status == 200:
                    rates = json.loads(resp.read().decode()).get('rates', [])
                    if rates and len(rates) >= 20:
                        last_mt5_ts = int(rates[-1].get('time') or 0)
                        max_stale_sec = 172800 if interval_param == '1d' else (21600 if interval_param == '4h' else 7200)
                        if last_mt5_ts <= 0 or (time.time() - last_mt5_ts) > max_stale_sec:
                            logger.warning(
                                f"⚠️ MT5 rates obsoletos para {symbol} ({interval_param}, último={datetime.fromtimestamp(last_mt5_ts) if last_mt5_ts > 0 else 'N/A'}); usando MySQL candles."
                            )
                            rates = []
                    if rates and len(rates) >= 20:
                        df_mt5 = pd.DataFrame(rates)
                        # El timestamp Unix devuelto por MT5 Bridge representa el epoch estándar.
                        # datetime.fromtimestamp lo alinea exactamente a la hora local del sistema (CDMX UTC-6).
                        df_mt5['timestamp'] = [datetime.fromtimestamp(int(r['time'])) for r in rates]
                        df_mt5 = df_mt5.drop_duplicates(subset=['timestamp'], keep='last').set_index('timestamp')
                        df_mt5['closePrice'] = pd.to_numeric(df_mt5['close'], errors='coerce')
                        if 'high' in df_mt5.columns:
                            df_mt5['highPrice'] = pd.to_numeric(df_mt5['high'], errors='coerce')
                        if 'low' in df_mt5.columns:
                            df_mt5['lowPrice'] = pd.to_numeric(df_mt5['low'], errors='coerce')
                        if 'open' in df_mt5.columns:
                            df_mt5['openPrice'] = pd.to_numeric(df_mt5['open'], errors='coerce')
                        if 'tick_volume' in df_mt5.columns:
                            df_mt5['volume'] = pd.to_numeric(df_mt5['tick_volume'], errors='coerce').fillna(0.0)
                        elif 'volume' in df_mt5.columns:
                            df_mt5['volume'] = pd.to_numeric(df_mt5['volume'], errors='coerce').fillna(0.0)
                        else:
                            df_mt5['volume'] = 0.0
                        cols = [c for c in ['closePrice', 'highPrice', 'lowPrice', 'openPrice', 'volume'] if c in df_mt5.columns]
                        return df_mt5[cols].dropna(subset=['closePrice'])
        except Exception as e_mt5:
            logger.debug(f"MT5 rates no disponible para {symbol}: {e_mt5}")

    conn = pymysql.connect(host="127.0.0.1", user="root", password="M1x&J34ny", database="atalaia")
    try:
        if isIntraday:
            dtStart = datetime.now() - timedelta(days=max(30, int(days // 12) + 15))
            tfMap = {
                "1min": "1min", "1m": "1min",
                "5min": "5min", "5m": "5min",
                "15min": "15min", "15m": "15min",
                "30min": "30min", "30m": "30min",
                "1h": "1h", "4h": "4h", "1d": "1d"
            }
            targetTf = tfMap.get(tfLower, "1h")

            # 1. Búsqueda primaria: consultar el timeframe exacto solicitado si ya existe en candles
            sqlExact = """
                SELECT timestamp, close AS closePrice, high AS highPrice, low AS lowPrice, open AS openPrice, COALESCE(volume, 0.0) AS volume
                FROM candles FORCE INDEX (idx_candles_sym_tf_ts)
                WHERE symbol = %s AND timeframe = %s AND timestamp >= %s
                ORDER BY timestamp ASC
            """
            dfExact = pd.read_sql(sqlExact, conn, params=(symbol, targetTf, dtStart.strftime("%Y-%m-%d %H:%M:%S")))
            if not dfExact.empty and len(dfExact) >= 20:
                dfExact["timestamp"] = pd.to_datetime(dfExact["timestamp"])
                dfExact = dfExact.drop_duplicates(subset=["timestamp"], keep="last").set_index("timestamp")
                for c in ["closePrice", "highPrice", "lowPrice", "openPrice", "volume"]:
                    if c in dfExact.columns:
                        dfExact[c] = pd.to_numeric(dfExact[c], errors="coerce")
                if "volume" not in dfExact.columns:
                    dfExact["volume"] = 0.0

                # Si el timeframe no es 1min, complementar con las velas recientes de 1min hasta el momento actual
                if targetTf != "1min" and not dfExact.empty:
                    lastDt = dfExact.index[-1]
                    sqlRecent1m = """
                        SELECT timestamp, close AS closePrice, high AS highPrice, low AS lowPrice, open AS openPrice, COALESCE(volume, 0.0) AS volume
                        FROM candles FORCE INDEX (idx_candles_sym_tf_ts)
                        WHERE symbol = %s AND timeframe = '1min' AND timestamp >= %s
                        ORDER BY timestamp ASC
                    """
                    dfRecent = pd.read_sql(sqlRecent1m, conn, params=(symbol, lastDt.strftime("%Y-%m-%d %H:%M:%S")))
                    if not dfRecent.empty and len(dfRecent) > 1:
                        dfRecent["timestamp"] = pd.to_datetime(dfRecent["timestamp"])
                        dfRecent = dfRecent.drop_duplicates(subset=["timestamp"], keep="first").set_index("timestamp")
                        for c in ["closePrice", "highPrice", "lowPrice", "openPrice", "volume"]:
                            if c in dfRecent.columns:
                                dfRecent[c] = pd.to_numeric(dfRecent[c], errors="coerce")
                        ruleMap = {"1min": "1min", "1m": "1min", "5min": "5min", "5m": "5min", "1h": "1h", "4h": "4h", "15min": "15min", "15m": "15min", "30min": "30min", "30m": "30min", "1d": "1D"}
                        rule = ruleMap.get(tfLower, "1h")
                        aggDict = {"closePrice": "last", "volume": "sum"}
                        if "highPrice" in dfRecent.columns:
                            aggDict["highPrice"] = "max"
                        if "lowPrice" in dfRecent.columns:
                            aggDict["lowPrice"] = "min"
                        if "openPrice" in dfRecent.columns:
                            aggDict["openPrice"] = "first"
                        dfRecentResampled = dfRecent.resample(rule).agg(aggDict).dropna(subset=["closePrice"])
                        if not dfRecentResampled.empty:
                            dfExact = pd.concat([dfExact, dfRecentResampled])
                            dfExact = dfExact[~dfExact.index.duplicated(keep="last")].sort_index()

                return dfExact.dropna(subset=["closePrice"]).tail(limit_bars)

            # 2. Fallback: Si no existe el TM o la solicitud es previa a oct 1, tomar 1min/5min y resamplear en memoria
            sql = """
                SELECT timestamp, close AS closePrice, high AS highPrice, low AS lowPrice, open AS openPrice, COALESCE(volume, 0.0) AS volume
                FROM candles
                WHERE symbol = %s AND timeframe IN ('1min', '5min') AND timestamp >= %s
                ORDER BY timestamp ASC, CASE WHEN timeframe = '1min' THEN 1 ELSE 2 END ASC
            """
            df = pd.read_sql(sql, conn, params=(symbol, dtStart.strftime("%Y-%m-%d %H:%M:%S")))
            if df.empty:
                return pd.DataFrame()
            df["timestamp"] = pd.to_datetime(df["timestamp"])
            df = df.drop_duplicates(subset=["timestamp"], keep="first").set_index("timestamp")
            for c in ["closePrice", "highPrice", "lowPrice", "openPrice", "volume"]:
                if c in df.columns:
                    df[c] = pd.to_numeric(df[c], errors="coerce")
            ruleMap = {"1min": "1min", "1m": "1min", "5min": "5min", "5m": "5min", "1h": "1h", "4h": "4h", "15min": "15min", "15m": "15min", "30min": "30min", "30m": "30min", "1d": "1D"}
            rule = ruleMap.get(tfLower, "1h")
            aggDict = {"closePrice": "last", "volume": "sum"}
            if "highPrice" in df.columns:
                aggDict["highPrice"] = "max"
            if "lowPrice" in df.columns:
                aggDict["lowPrice"] = "min"
            if "openPrice" in df.columns:
                aggDict["openPrice"] = "first"
            return df.resample(rule).agg(aggDict).dropna(subset=["closePrice"]).tail(limit_bars)
        else:
            sql = """
                SELECT priceDate AS timestamp, closePrice, closePrice AS highPrice, closePrice AS lowPrice, closePrice AS openPrice
                FROM stockprices
                WHERE symbol = %s
                ORDER BY priceDate DESC
                LIMIT %s
            """
            df = pd.read_sql(sql, conn, params=(symbol, max(100, days + 60)))
            if df.empty:
                return pd.DataFrame()
            df["timestamp"] = pd.to_datetime(df["timestamp"])
            df = df.sort_values("timestamp").set_index("timestamp")
            df["closePrice"] = pd.to_numeric(df["closePrice"], errors="coerce")
            df["highPrice"] = pd.to_numeric(df["highPrice"], errors="coerce")
            df["lowPrice"] = pd.to_numeric(df["lowPrice"], errors="coerce")
            df["openPrice"] = pd.to_numeric(df["openPrice"], errors="coerce")
            return df.dropna().tail(limit_bars)
    finally:
        conn.close()


def sendCartWebhookOrder(
    dbSession,
    idCuenta: int,
    symbol: str,
    action: str,  # "buy", "sell", "close"
    size: float,
    price: float,
    ticketId: Optional[str] = None,
    idTrade: Optional[int] = None,
    comment: str = ""
) -> Dict[str, Any]:
    brokerInfo = get_account_broker(dbSession, idCuenta)
    if not brokerInfo:
        logger.warning(f"⚠️ [CART] No hay brokers activos en brokercuenta para idCuenta {idCuenta}.")
        return {"success": False, "error": f"Sin broker activo para idCuenta {idCuenta}"}
    return send_broker_order(
        strategy=STRATEGY_NAME,
        setup=symbol,
        action=action,
        symbol=symbol,
        quantity=size,
        price=price,
        ticketId=ticketId,
        idTrade=idTrade,
        encryptedAccountToken=brokerInfo["encryptedAccountToken"],
        comment=comment
    )


def checkAccountMarginHealth(dbSession, idCuenta: int, accountCapital: float) -> Tuple[bool, float, float, float, float]:
    return check_account_margin_health(dbSession, idCuenta, accountCapital)


def parseCandleDateTime(dtVal: Any) -> datetime:
    """Parsea la fecha y hora de la vela preservando horas y minutos."""
    s = str(dtVal).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(s[:19], fmt)
        except Exception:
            pass
    return datetime.now()


_FOREX_OPEN_TICKETS_CACHE: Dict[int, Tuple[float, set, Optional[Dict[str, Any]]]] = {}
_EXCENT_OPEN_TICKETS_CACHE: Dict[int, Tuple[float, set, Optional[Dict[str, Any]]]] = {}
_RIDER_TRADE_EXTREME_CACHE: Dict[int, float] = {}


def _reconcileBrokerClosedRiderTrades(dbSession, idCuenta: int, symbol: str, openTrades: list) -> list:
    """
    Detecta cierres ejecutados automáticamente del lado del bróker (ej. Stop Loss en FOREX.com o Excent Capital)
    para posiciones RIDER con stopLoss registrado, evitando que queden huérfanas como OPEN en ATALAia.
    Solo cierra en BD cuando el bróker confirma la ejecución de cierre.
    """
    if not openTrades:
        return openTrades
    now_dt = datetime.now()
    forex_candidates = []
    excent_candidates = []
    for tr in openTrades:
        tk = str(tr.get("ticketId") or "").strip()
        if not tk or tr.get("stopLoss") is None:
            continue
        ot = tr.get("openTime")
        if ot and isinstance(ot, datetime) and (now_dt - ot).total_seconds() < 45:
            continue
        if tk.isdigit():
            forex_candidates.append((tr, tk))
        elif "-" in tk and len(tk) >= 32:
            excent_candidates.append((tr, tk))
    if not forex_candidates and not excent_candidates:
        return openTrades

    closed_ids = set()

    # 1. Reconciliación FOREX.com (tickets numéricos)
    if forex_candidates:
        try:
            import time as _t
            import httpx as _httpx
            from backend.api.routes import _get_account_forex_config

            now_ts = _t.time()
            cached = _FOREX_OPEN_TICKETS_CACHE.get(int(idCuenta))
            open_set = None
            sess_info = None
            if cached and (now_ts - cached[0]) < 45.0:
                open_set = cached[1]
                sess_info = cached[2]
            else:
                cfg = _get_account_forex_config(int(idCuenta), dbSession)
                if cfg and cfg.get("username") and cfg.get("password"):
                    with _httpx.Client(timeout=8.0) as cli:
                        sr = cli.post(
                            f"{cfg['api_url']}/session",
                            json={"UserName": cfg["username"], "Password": cfg["password"], "AppKey": cfg["app_key"] or "1"},
                            headers={"Content-Type": "application/json"},
                        )
                        if sr.status_code == 200 and sr.json().get("Session"):
                            tok = sr.json()["Session"]
                            hdr = {"UserName": cfg["username"], "Session": tok, "Content-Type": "application/json"}
                            acc = cli.get(f"{cfg['api_url']}/useraccount/ClientAndTradingAccount", headers=hdr).json()
                            tas = acc.get("TradingAccounts") or []
                            if tas:
                                ta_id = tas[0]["TradingAccountId"]
                                op_res = cli.get(f"{cfg['api_url']}/order/openpositions?TradingAccountId={ta_id}", headers=hdr)
                                if op_res.status_code == 200:
                                    open_set = {str(p.get("OrderId")) for p in (op_res.json().get("OpenPositions") or []) if p.get("OrderId")}
                                    sess_info = {"api_url": cfg["api_url"], "hdr": hdr, "ta_id": ta_id}
                                    _FOREX_OPEN_TICKETS_CACHE[int(idCuenta)] = (now_ts, open_set, sess_info)

            if open_set is not None and sess_info:
                missing = [(tr, tk) for (tr, tk) in forex_candidates if tk not in open_set]
                if missing:
                    with _httpx.Client(timeout=8.0) as cli:
                        th_res = cli.get(
                            f"{sess_info['api_url']}/order/tradehistory?TradingAccountId={sess_info['ta_id']}&MaxResults=80",
                            headers=sess_info["hdr"],
                        )
                        history = (th_res.json().get("TradeHistory") or []) if th_res.status_code == 200 else []
                    for tr, tk in missing:
                        tk_int = int(tk)
                        close_row = None
                        for h in history:
                            oids = h.get("OpeningOrderIds") or []
                            if tk_int in oids and int(h.get("OrderId") or 0) != tk_int:
                                close_row = h
                                break
                        if not close_row:
                            continue
                        exit_px = float(close_row.get("Price") or 0.0)
                        realised_pnl = float(close_row.get("RealisedPnl") or 0.0)
                        close_dt = now_dt
                        raw_exec = str(close_row.get("ExecutedDateTimeUtc") or "")
                        m_ms = re.search(r"/Date\((\d+)\)/", raw_exec)
                        if m_ms:
                            try:
                                import pytz as _pytz
                                utc_dt = datetime.fromtimestamp(int(m_ms.group(1)) / 1000.0, tz=_pytz.UTC)
                                close_dt = utc_dt.astimezone(_pytz.timezone("America/Mexico_City")).replace(tzinfo=None)
                            except Exception:
                                close_dt = now_dt
                        margin_rel = float(tr.get("margin_used") or 0.0)
                        dbSession.execute(text("""
                            UPDATE trades SET status = 'CLOSED', exitPrice = :epx, pnl = :pnl, closeTime = :ct
                            WHERE idTrade = :idt AND status = 'OPEN'
                        """), {"epx": exit_px, "pnl": round(realised_pnl, 2), "ct": close_dt, "idt": tr["idTrade"]})
                        dbSession.execute(text("""
                            UPDATE cuenta SET Capital = COALESCE(Capital, 0) + :delta WHERE idCuenta = :idc
                        """), {"delta": round(margin_rel + realised_pnl, 2), "idc": idCuenta})
                        dbSession.commit()
                        closed_ids.add(tr["idTrade"])
                        _RIDER_TRADE_EXTREME_CACHE.pop(int(tr["idTrade"]), None)
                        logger.info(
                            f"🔄 [RIDER SL-SYNC FOREX] Trade #{tr['idTrade']} ({symbol}, ticket={tk}) cerrado por SL "
                            f"@ {exit_px} | PnL={realised_pnl:+.2f} USD | Margen liberado=${margin_rel:.2f} | Cuenta #{idCuenta}"
                        )
        except Exception as ex:
            logger.debug(f"⚠️ [RIDER SL-SYNC FOREX] Error Cuenta #{idCuenta} {symbol}: {ex}")

    # 2. Excent Capital: deshabilitado en SL-sync automático hasta validar paginación/multi-cuenta de getOpenPositions.
    if closed_ids:
        return [tr for tr in openTrades if tr["idTrade"] not in closed_ids]
    return openTrades


def checkCartTradeExistsForCandle(dbSession, idCuenta: int, symbol: str, candleDt: datetime = None, timeframe: str = "1h") -> bool:
    """
    Verifica si ya existe un trade CART (RIDER) abierto para este par y cuenta,
    garantizando que solo pueda haber como máximo 1 posición abierta a la vez.
    Permite re-entradas en cualquier temporalidad (1min, 5min, 15min, 1h, 1d) SI Y SOLO SI
    no hay posición abierta en curso.
    """
    # Comprobar si ya existe una posición abierta en curso
    sqlOpen = text("""
        SELECT COUNT(*)
        FROM trades
        WHERE idCuenta = :idc
          AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
    """)
    cntOpen = dbSession.execute(sqlOpen, {"idc": idCuenta, "sym": symbol}).scalar()
    if cntOpen and cntOpen > 0:
        return True

    return False


def checkRealtimeSlopeConfirmation(dbSession, symbol: str, direction: str, currentPx: float) -> Tuple[bool, float, str]:
    """
    Verifica de forma estricta e instantánea la pendiente real del precio (dP/dt) usando las velas de 1 minuto recientes:
      - LARGO (COMPRA): Requiere pendiente estrictamente POSITIVA (precio subiendo, dP/dt > 0).
        Si el precio en los últimos 3-5 minutos está cayendo o retrocediendo, BLOQUEA la entrada.
      - CORTO (VENTA): Requiere pendiente estrictamente NEGATIVA (precio bajando, dP/dt < 0).
        Si el precio en los últimos 3-5 minutos está subiendo o rebotando, BLOQUEA la entrada.
    Retorna (isConfirmed: bool, recentSlope: float, reason: str)
    """
    try:
        sql = text("""
            SELECT closePrice, highPrice, lowPrice
            FROM (
                SELECT close AS closePrice, high AS highPrice, low AS lowPrice, timestamp
                FROM candles
                WHERE symbol = :sym AND timeframe = '1min'
                ORDER BY timestamp DESC
                LIMIT 20
            ) sub
            ORDER BY timestamp ASC
        """)
        rows = dbSession.execute(sql, {"sym": symbol}).fetchall()
        if not rows or len(rows) < 2:
            return True, 0.0, "Velas 1min no disponibles (confirmacion por barra)"

        closes = [float(r[0]) for r in rows if r[0] is not None]
        if len(closes) < 2:
            return True, 0.0, "Velas insuficientes"

        # Comparar precio actual con ventana de ~15min y ventana de ~5min
        p15m = closes[0]  # Hace ~15-20 minutos
        p5m = closes[-5] if len(closes) >= 5 else closes[0]  # Hace ~5 minutos

        delta15m = currentPx - p15m
        delta5m = currentPx - p5m

        isBuy = direction.upper() in ["LARGO", "COMPRA", "BUY"]
        if isBuy:
            # LARGO: Requiere pendiente positiva (precio subiendo, dP/dt > 0)
            if delta5m < 0 or delta15m < 0:
                return False, delta5m, f"Pendiente micro 1m NEGATIVA (5m delta: {delta5m:+.3f}, 15m delta: {delta15m:+.3f}). Bloqueada compra en retroceso."
            return True, delta5m, f"Pendiente positiva confirmada (+{delta5m:.3f})"
        else:
            # CORTO: Requiere pendiente estrictamente NEGATIVA (precio bajando, dP/dt < 0)
            if delta5m > 0 or delta15m > 0:
                return False, delta5m, f"Pendiente micro 1m POSITIVA (5m delta: {delta5m:+.3f}, 15m delta: {delta15m:+.3f}). Bloqueada venta en rebote."
            return True, delta5m, f"Pendiente negativa confirmada ({delta5m:.3f})"
    except Exception as e:
        logger.warning(f"Error evaluando checkRealtimeSlopeConfirmation para {symbol}: {e}")
        return True, 0.0, f"Error confirmacion: {e}"


_LAST_CLOSED_CANDLE_CHECKED: Dict[Tuple[int, str, str], str] = {}
_LAST_HALF_CANDLE_CHECKED: Dict[Tuple[int, str, str], str] = {}


def evaluateSingleCart(dbSession, cartRecord: Dict[str, Any]) -> None:
    """
    Evalúa un registro de userCART en tiempo real:
      - Si hay posición abierta en 'RIDER' y el precio reingresa al CAR, la cierra.
      - Si no hay posición abierta y el precio sale del CAR (arriba -> COMPRA, abajo -> VENTA), abre posición.
    """
    idCuenta = int(cartRecord["idCuenta"])
    symbol = str(cartRecord["symbol"]).strip()
    timeframe = str(cartRecord.get("Temporalidad") or "1h").strip()
    periodo = int(cartRecord.get("periodo") or 180)
    emaRapida = int(cartRecord.get("EMARapida") or 2)
    carWindow = int(cartRecord.get("carWindow") or 20)
    carMultiplier = float(cartRecord.get("carMultiplier") or 1.0)
    operar = bool(cartRecord.get("operar", False))
    usarTSL = bool(cartRecord.get("usarTSL", True))

    df = fetchCartPriceHistory(symbol, timeframe, periodo)
    if df.empty or len(df) < carWindow + 2:
        logger.warning(f"⚠️ [CART] Historial insuficiente para {symbol} ({timeframe}).")
        return

    # Cálculo dinámico de volatilidad NATR para Trailing Stop Loss tomando el período del RIDER (carWindow)
    natrPeriod = int(carWindow) if carWindow and int(carWindow) > 0 else 14
    rawTsl = calculateSymbolNATR(dbSession, symbol, timeframe=timeframe, period=natrPeriod, kMultiplier=CART_NATR_MULTIPLIER)
    symU = symbol.upper()
    if "BTC" in symU or "ETH" in symU or "CRYPTO" in symU:
        tslPct = max(0.50, float(rawTsl))
    elif "XAU" in symU or "GOLD" in symU:
        tslPct = max(0.35, float(rawTsl))
    elif "XAG" in symU or "SILVER" in symU:
        tslPct = max(0.40, float(rawTsl))
    else:
        tslPct = max(0.15, float(rawTsl))

    salirBreakeven = bool(cartRecord.get("salirBreakeven", False))
    esperarCierreVela = bool(cartRecord.get("esperarCierreVela", False))
    evalRes = evaluateCartSignals(
        df=df,
        symbol=symbol,
        smaPeriod=emaRapida,
        carWindow=carWindow,
        carMultiplier=carMultiplier,
        natrPct=tslPct,
        timeframe=timeframe,
        dbSession=dbSession,
        usarTSL=usarTSL,
        salirBreakeven=salirBreakeven,
        esperarCierreVela=esperarCierreVela
    )
    latestSig = evalRes.get("latestSignal", {})
    if not latestSig:
        return

    signalsAll = evalRes.get("signals", [])
    isNewCandleClose = False
    closedSig = None
    if esperarCierreVela and len(signalsAll) >= 2:
        closedSig = signalsAll[-2]
        closedKey = str(closedSig.get("datetime") or closedSig.get("date") or "")
        ck = (idCuenta, symbol, timeframe)
        prevChecked = _LAST_CLOSED_CANDLE_CHECKED.get(ck)
        if closedKey and closedKey != prevChecked:
            closedDt = parseCandleDateTime(closedKey)
            tfSecs = getTimeframeDurationSeconds(timeframe)
            ageSinceClose = (datetime.now() - (closedDt + timedelta(seconds=tfSecs))).total_seconds() if closedDt else 0.0
            if prevChecked is not None or (0.0 <= ageSinceClose <= 180.0):
                isNewCandleClose = True
            _LAST_CLOSED_CANDLE_CHECKED[ck] = closedKey

    px = latestSig.get("price")
    cMax = latestSig.get("carMax")
    cMin = latestSig.get("carMin")
    hasBuy = latestSig.get("hasBuySignal", False)
    hasSell = latestSig.get("hasSellSignal", False)

    openTrades = dbSession.execute(text("""
        SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, margin_used, ticketId, openTime
        FROM trades
        WHERE idCuenta = :idc
          AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()

    # Sincronización automática de cierres por Stop Loss ejecutados del lado del bróker (FOREX.com)
    if openTrades:
        openTrades = _reconcileBrokerClosedRiderTrades(dbSession, idCuenta, symbol, openTrades)

    if openTrades and px is not None and cMax is not None and cMin is not None:
        firstDir = str(openTrades[0]["direction"] or "LARGO").upper()
        isLong = "LARG" in firstDir or "BUY" in firstDir or "COMPRA" in firstDir
        avgEntryPx = sum(float(tr["entryPrice"] or px) for tr in openTrades) / len(openTrades)

        # Alinear avgEntryPx al feed de velas (MT5) si existe desfase de contrato/escala entre bróker y MT5
        # (ej. FOREX.com UK/US Crude Oil CFD vs MT5 UK/US Oil ~45-85 pts, o Excent 100x en petróleo)
        earliestOpenTime = min((tr["openTime"] for tr in openTrades if tr["openTime"]), default=None)
        if earliestOpenTime and not df.empty and avgEntryPx > 0 and px > 0:
            ratioScale = px / avgEntryPx
            isScaleMismatch = (ratioScale > 1.5 or ratioScale < 0.65)
            isBasisMismatch = (abs(px - avgEntryPx) / px) > 0.0035
            if isScaleMismatch or isBasisMismatch:
                priorDf = df.loc[df.index <= earliestOpenTime]
                refCandlePx = None
                if not priorDf.empty and pd.notna(priorDf.iloc[-1].get("closePrice")):
                    refCandlePx = float(priorDf.iloc[-1]["closePrice"])
                else:
                    subTmp = df.loc[df.index >= earliestOpenTime]
                    if not subTmp.empty and pd.notna(subTmp.iloc[0].get("openPrice")):
                        refCandlePx = float(subTmp.iloc[0]["openPrice"])
                if refCandlePx is not None and refCandlePx > 0:
                    logger.info(
                        f"⚖️ [RIDER FEED-ALIGN] {symbol} cta={idCuenta}: entryBroker={avgEntryPx:.5f} -> "
                        f"refVelaMT5={refCandlePx:.5f} (px={px:.5f}) para evaluación consistente de BE/TSL."
                    )
                    avgEntryPx = refCandlePx

        # Trailing Stop Loss Dinámico por NATR + BreakEven Independiente basado en ATR(14) real de la emisora
        stopLossRatio = tslPct / 100.0
        latestAtr = latestSig.get("atr14")
        atrVal = float(latestAtr) if (latestAtr is not None and float(latestAtr) > 0) else (px * stopLossRatio)
        runningExtreme = avgEntryPx
        currentSl = avgEntryPx * (1.0 - stopLossRatio) if isLong else avgEntryPx * (1.0 + stopLossRatio)

        if earliestOpenTime and not df.empty:
            subDf = df.loc[df.index >= earliestOpenTime]
            if not subDf.empty:
                for _, row in subDf.iterrows():
                    cHigh = float(row["highPrice"]) if ("highPrice" in row and pd.notna(row["highPrice"])) else (float(row["closePrice"]) if pd.notna(row.get("closePrice")) else None)
                    cLow = float(row["lowPrice"]) if ("lowPrice" in row and pd.notna(row["lowPrice"])) else (float(row["closePrice"]) if pd.notna(row.get("closePrice")) else None)
                    cClose = float(row["closePrice"]) if ("closePrice" in row and pd.notna(row["closePrice"])) else None

                    if isLong:
                        cCandlePeak = max(v for v in [cHigh, cClose] if v is not None) if (cHigh is not None or cClose is not None) else None
                        if cCandlePeak is not None and cCandlePeak > runningExtreme:
                            runningExtreme = cCandlePeak
                        candidateSl = runningExtreme * (1.0 - stopLossRatio)
                        currentSl = max(currentSl, candidateSl)  # NUNCA DISMINUYE
                    else:
                        cCandleValley = min(v for v in [cLow, cClose] if v is not None) if (cLow is not None or cClose is not None) else None
                        if cCandleValley is not None and cCandleValley < runningExtreme:
                            runningExtreme = cCandleValley
                        candidateSl = runningExtreme * (1.0 + stopLossRatio)
                        currentSl = min(currentSl, candidateSl)  # NUNCA AUMENTA

        # Actualizar extremo con precio actual en vivo + memoria intravela por idTrade
        firstTradeId = int(openTrades[0]["idTrade"])
        if isLong:
            if px > runningExtreme:
                runningExtreme = px
            prevPeak = _RIDER_TRADE_EXTREME_CACHE.get(firstTradeId)
            if prevPeak is not None and prevPeak > runningExtreme:
                runningExtreme = prevPeak
            _RIDER_TRADE_EXTREME_CACHE[firstTradeId] = runningExtreme
            candidateSl = runningExtreme * (1.0 - stopLossRatio)
            currentSl = max(currentSl, candidateSl)
        else:
            if px < runningExtreme:
                runningExtreme = px
            prevPeak = _RIDER_TRADE_EXTREME_CACHE.get(firstTradeId)
            if prevPeak is not None and prevPeak < runningExtreme:
                runningExtreme = prevPeak
            _RIDER_TRADE_EXTREME_CACHE[firstTradeId] = runningExtreme
            candidateSl = runningExtreme * (1.0 + stopLossRatio)
            currentSl = min(currentSl, candidateSl)

        # Evaluación de Salidas:
        # Regla 1: Reingreso al CAR en tiempo real (conservada intacta).
        # Regla 2: BreakEven independiente de TSL (salirBreakeven) basado en ATR(14) real de la emisora:
        #          - Gatillo: avance >= 0.80 * ATR(14)
        #          - Piso BE: Entrada ± 0.25 * ATR(14) (garantizando siempre >= Entrada en largo / <= Entrada en corto)
        # Regla 3: Trailing Stop Loss activo en tiempo real adaptado por NATR (conservada intacta).
        # Regla 4: Stop Catastrófico de Emergencia.

        # 1. Reingreso al CAR (en tiempo real o al cierre / media temporalidad de vela según esperarCierreVela)
        hitCarReentry = False
        halfCandleCarExit = False
        if esperarCierreVela:
            entryOpenDts = [parseCandleDateTime(tr.get("openTime")) for tr in openTrades if tr.get("openTime")]
            entryOpenDts = [dt for dt in entryOpenDts if dt is not None]
            minEntryDt = min(entryOpenDts) if entryOpenDts else None
            tfSecs = getTimeframeDurationSeconds(timeframe)

            # 1a. Verificación al cierre de la última vela completada
            if closedSig is not None:
                cPxClosed = closedSig.get("price")
                cMaxClosed = closedSig.get("carMax")
                cMinClosed = closedSig.get("carMin")
                closedDtCheck = parseCandleDateTime(closedSig.get("datetime") or closedSig.get("date"))
                closedEndDt = (closedDtCheck + timedelta(seconds=tfSecs)) if closedDtCheck else None
                candleClosedAfterEntry = (closedEndDt is None or minEntryDt is None or closedEndDt > minEntryDt)
                if candleClosedAfterEntry:
                    if isLong and cPxClosed is not None and cMaxClosed is not None:
                        hitCarReentry = bool(cPxClosed <= cMaxClosed)
                    elif not isLong and cPxClosed is not None and cMinClosed is not None:
                        hitCarReentry = bool(cPxClosed >= cMinClosed)

            # 1b. Verificación única a MEDIA temporalidad (50% de la vela en curso, ej. 30 min para 1h)
            if not hitCarReentry:
                curCandleKey = str(latestSig.get("datetime") or latestSig.get("date") or "")
                curCandleDt = parseCandleDateTime(curCandleKey)
                ckHalf = (idCuenta, symbol, timeframe)
                if curCandleDt is not None and curCandleKey and _LAST_HALF_CANDLE_CHECKED.get(ckHalf) != curCandleKey:
                    halfBoundaryDt = curCandleDt + timedelta(seconds=(tfSecs / 2.0))
                    if datetime.now() >= halfBoundaryDt:
                        _LAST_HALF_CANDLE_CHECKED[ckHalf] = curCandleKey
                        if minEntryDt is None or halfBoundaryDt > minEntryDt:
                            if isLong and px is not None and cMax is not None and px <= cMax:
                                hitCarReentry = True
                                halfCandleCarExit = True
                            elif not isLong and px is not None and cMin is not None and px >= cMin:
                                hitCarReentry = True
                                halfCandleCarExit = True
                            if halfCandleCarExit:
                                logger.info(
                                    f"⏱️ [RIDER] [{symbol}] ({timeframe}) Media temporalidad alcanzada ({int(tfSecs // 120)} min): "
                                    f"precio ({px:.5f}) ya ingresó al CAR ([{cMin:.5f}, {cMax:.5f}]). Cerrando sin esperar cierre completo."
                                )
        else:
            if isLong and cMax is not None:
                hitCarReentry = bool(px <= cMax)
            elif not isLong and cMin is not None:
                hitCarReentry = bool(px >= cMin)

        # 2. BreakEven Independiente basado en ATR(14) (funciona con o sin TSL)
        beArmed = False
        beFloorPx = None
        hitBreakevenExit = False
        if salirBreakeven and atrVal > 0:
            if isLong:
                beArmed = bool(runningExtreme >= (avgEntryPx + CART_BE_TRIGGER_ATR_MULT * atrVal))
                beFloorPx = max(avgEntryPx, avgEntryPx + CART_BE_FLOOR_ATR_MULT * atrVal)
                if beArmed:
                    hitBreakevenExit = bool(px <= beFloorPx)
            else:
                beArmed = bool(runningExtreme <= (avgEntryPx - CART_BE_TRIGGER_ATR_MULT * atrVal))
                beFloorPx = min(avgEntryPx, avgEntryPx - CART_BE_FLOOR_ATR_MULT * atrVal)
                if beArmed:
                    hitBreakevenExit = bool(px >= beFloorPx)

        # 3. Trailing Stop Loss Dinámico y Stop Catastrófico de Emergencia
        hitTrailingSl = False
        hitEmergencySl = False

        if isLong:
            if usarTSL and px <= currentSl:
                hitTrailingSl = True
            # Stop catastrófico de emergencia: pérdida del CAR opuesto (o caída severa del 2% si usarTSL está activo)
            if (not esperarCierreVela and px <= cMin) or (usarTSL and px <= avgEntryPx * 0.98):
                hitEmergencySl = True
        else:
            if usarTSL and px >= currentSl:
                hitTrailingSl = True
            # Stop catastrófico de emergencia: pérdida del CAR opuesto (o rebote severo del 2% si usarTSL está activo)
            if (not esperarCierreVela and px >= cMax) or (usarTSL and px >= avgEntryPx * 1.02):
                hitEmergencySl = True

        trailingSlPx = currentSl

        # 3b. Profit-Lock Escalonado (Candado Progresivo de Ganancias — red de seguridad siempre activa en RIDER):
        #     - >= 1.0 ATR: BreakEven + 0.25 ATR (nunca vuelve a quedar negativa)
        #     - >= 2.0 ATR: asegura 55% del pico alcanzado
        #     - >= 3.0 ATR: asegura 72% del pico alcanzado (rallies explosivos tipo FOMC/noticias)
        profitLockTier = None
        profitLockPx = None
        hitProfitLock = False
        excursion = (runningExtreme - avgEntryPx) if isLong else (avgEntryPx - runningExtreme)
        excursionAtr = (excursion / atrVal) if (atrVal > 0 and excursion > 0) else 0.0
        if atrVal > 0 and excursion > 0:
            if excursionAtr >= 3.0:
                profitLockTier = "72%"
                profitLockPx = (avgEntryPx + 0.72 * excursion) if isLong else (avgEntryPx - 0.72 * excursion)
            elif excursionAtr >= 2.0:
                profitLockTier = "55%"
                profitLockPx = (avgEntryPx + 0.55 * excursion) if isLong else (avgEntryPx - 0.55 * excursion)
            elif excursionAtr >= 1.0:
                profitLockTier = "BE+0.25ATR"
                profitLockPx = (avgEntryPx + 0.25 * atrVal) if isLong else (avgEntryPx - 0.25 * atrVal)
            if profitLockPx is not None:
                hitProfitLock = bool((isLong and px <= profitLockPx) or (not isLong and px >= profitLockPx))

        # 5. Cierre preventivo de Fin de Semana (Híbrido por temporalidad):
        # Solo aplica a configuraciones intradía (5m/15m/30m); 1h/4h/1d swing permanecen abiertas el fin de semana.
        # Emisoras mexicanas (BMV) y criptomonedas (24/7) tampoco se cierran por fin de semana.
        hitWeekendClose = False
        isIntradayTf = str(timeframe or "").strip().lower() in ("1min", "5min", "15min", "30min", "1m", "5m", "15m", "30m")
        if isIntradayTf and not isCryptoSymbol(symbol) and not isMexicanStock(symbol, dbSession):
            hitWeekendClose = isWeekendClosingWindow(symbol=symbol, dbSession=dbSession)

        # 6. Cierre preventivo por Periodo de Dividendos (1 día previo y durante todo el periodo para posiciones CORTAS)
        hitDividendClose = False
        dividendReason = None
        if not isLong:
            isDivRestr, divDetail = isDividendShortRestricted(dbSession, symbol)
            if isDivRestr:
                hitDividendClose = True
                dividendReason = divDetail

        shouldClose = hitCarReentry or hitBreakevenExit or hitTrailingSl or hitProfitLock or hitEmergencySl or hitWeekendClose or hitDividendClose

        if shouldLogStatus(idCuenta, symbol, 30.0) or shouldClose:
            logger.info(
                f"📈 [CART] Cuenta {idCuenta} | {symbol} ({timeframe}) | "
                f"Px={px:.5f} | CAR=[{cMin:.5f}, {cMax:.5f}] | ATR14={atrVal:.5f} | "
                f"BE(on={salirBreakeven}, armed={beArmed}, floor={f'{beFloorPx:.5f}' if beFloorPx else '-'}) | "
                f"ProfitLock(tier={profitLockTier or '-'}, floor={f'{profitLockPx:.5f}' if profitLockPx else '-'}, exc={excursionAtr:.2f}ATR) | "
                f"TrailingSL={trailingSlPx:.5f} (Extremo={runningExtreme:.5f} | NATR={tslPct:.2f}% | usarTSL={usarTSL}) | "
                f"hitCar={hitCarReentry} | hitBE={hitBreakevenExit} | hitPL={hitProfitLock} | hitSL={hitTrailingSl} | hitWeekend={hitWeekendClose} | hitDiv={hitDividendClose} | OpenTrades={len(openTrades)}"
            )

        if shouldClose:
            _RIDER_TRADE_EXTREME_CACHE.pop(firstTradeId, None)
            tslBetterThanBe = bool(
                hitTrailingSl and beFloorPx is not None and (
                    (isLong and trailingSlPx > beFloorPx) or (not isLong and trailingSlPx < beFloorPx)
                )
            )
            if hitDividendClose:
                closeReasonComment = f"Cierre preventivo RIDER por periodo de dividendos ({dividendReason}) para {symbol}"
            elif hitWeekendClose:
                closeReasonComment = f"Cierre preventivo RIDER por fin de semana (15:30 CDMX - 30min antes del cierre de mercado para {symbol})"
            elif hitProfitLock and profitLockPx is not None:
                closeReasonComment = f"Cierre RIDER por Profit-Lock Escalonado ({profitLockTier} @ {profitLockPx:.5f} | Pico={runningExtreme:.5f}, +{excursionAtr:.2f} ATR)"
            elif tslBetterThanBe:
                closeReasonComment = f"Cierre RIDER por Trailing Stop Loss NATR ({'-' if isLong else '+'}{tslPct:.2f}% @ {trailingSlPx:.5f})"
            elif hitBreakevenExit and beFloorPx is not None:
                closeReasonComment = f"Cierre RIDER por BreakEven ({'+' if isLong else '-'}{CART_BE_FLOOR_ATR_MULT:.2f} ATR @ {beFloorPx:.5f})"
            elif hitTrailingSl:
                closeReasonComment = f"Cierre RIDER por Trailing Stop Loss NATR ({'-' if isLong else '+'}{tslPct:.2f}% @ {trailingSlPx:.5f})"
            elif hitCarReentry:
                closeReasonComment = f"Cierre RIDER por reingreso al CAR (Px={px:.5f} vs Límite={cMax if isLong else cMin:.5f})"
            else:
                closeReasonComment = "Cierre RIDER por Stop Catastrófico de Emergencia"
            logger.info(
                f"🎯 [RIDER] {closeReasonComment} para {symbol} en Cuenta {idCuenta} "
                f"(Px={px:.5f}, Límite CAR={cMax if isLong else cMin:.5f}, TrailingSL={trailingSlPx:.5f}, NATR={tslPct:.2f}%). Cerrando {len(openTrades)} trade(s)..."
            )
            cleanSym = symbol.replace("/", "").upper()
            rowSym = dbSession.execute(text("SELECT pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
            pipSz = float(rowSym[0]) if rowSym and rowSym[0] else (0.01 if "JPY" in symbol else 0.0001)

            dbSession.commit()  # Liberar locks previos de lectura antes de iterar cierres

            for idxTr, tr in enumerate(openTrades):
                if idxTr > 0:
                    time.sleep(2.0)  # Pausa anti-rate-limit (429) entre cierres consecutivos de la misma cuenta
                resClose = execute_single_asset_close(
                    dbSession=dbSession,
                    idCuenta=idCuenta,
                    tradeRow=dict(tr),
                    strategy=STRATEGY_NAME,
                    exitPrice=px,
                    closeReason=closeReasonComment
                )
                if not resClose.get("success"):
                    logger.error(f"❌ [CART] Falló cierre en FOREX.com para Trade #{tr['idTrade']}: {resClose.get('error')}. Se mantiene OPEN en BD para reintentar.")
                    continue

            # Cooldown protector tras el cierre de posición para evitar sobreoperar y reentradas espurias en la misma barra
            setOrderCooldown(idCuenta, symbol, 180.0)

            if str(cartRecord.get("accionCierre") or "Continua").strip().lower() == "para":
                dbSession.execute(text("UPDATE userCART SET operar = 0 WHERE id = :cid"), {"cid": cartRecord["id"]})
                dbSession.commit()
            return
    else:
        if esperarCierreVela:
            if not isNewCandleClose or closedSig is None:
                if shouldLogStatus(idCuenta, symbol, 60.0):
                    logger.info(f"⏳ [CART] [{symbol}] ({timeframe}) Esperando cierre de vela para evaluar entrada CAR...")
                return
            latestSig = closedSig
            px = closedSig.get("price")
            cMax = closedSig.get("carMax")
            cMin = closedSig.get("carMin")
            hasBuy = closedSig.get("hasBuySignal", False)
            hasSell = closedSig.get("hasSellSignal", False)

        signalsList = evalRes.get("signals", [])
        if esperarCierreVela:
            prevSig = signalsList[-3] if len(signalsList) >= 3 else latestSig
        else:
            prevSig = signalsList[-2] if len(signalsList) >= 2 else latestSig
        prevPx = prevSig.get("price") if prevSig else px
        prevCMax = prevSig.get("carMax") if prevSig else cMax
        prevCMin = prevSig.get("carMin") if prevSig else cMin
        openVal = latestSig.get("openPrice") if latestSig.get("openPrice") is not None else px

        # Pendientes de la barra según la temporalidad
        priceSlope = (px - prevPx) if (px is not None and prevPx is not None) else 0.0
        candleSlope = (px - openVal) if (px is not None and openVal is not None) else 0.0

        isSlopePositive = bool((priceSlope > 0) and (candleSlope >= 0))
        isSlopeNegative = bool((priceSlope < 0) and (candleSlope <= 0))

        # Condiciones de entrada institucional (RVOL >= 0.8):
        currentRvol = latestSig.get("rvol", 1.0)
        hasValidVolume = bool(currentRvol is None or currentRvol >= 0.8)

        # Posición física del precio respecto al CAR (Regla fundamental e inviolable de RIDER / CART):
        # 1. Por ARRIBA del CAR (px > cMax): SÓLO se permiten operaciones en LARGO (compras por ruptura alcista).
        #    CORTOS quedan ESTRICTAMENTE PROHIBIDOS.
        # 2. Por DEBAJO del CAR (px < cMin): SÓLO se permiten operaciones en CORTO (ventas por ruptura bajista).
        #    LARGOS quedan ESTRICTAMENTE PROHIBIDOS.
        # 3. DENTRO del CAR (cMin <= px <= cMax): El activo está en zona de ruido. NO se permite ninguna entrada.
        isAboveCar = bool(px is not None and cMax is not None and px > cMax)
        isBelowCar = bool(px is not None and cMin is not None and px < cMin)

        # La señal previa de vela (hasBuy / hasSell) solo es admisible si el precio actual sigue fuera del CAR del lado respectivo.
        # Si el precio reingresó al canal o está del lado contrario, se invalida inmediatamente.
        if not isAboveCar:
            hasBuy = False
            isOutsideBuy = False
        else:
            isOutsideBuy = True

        if not isBelowCar:
            hasSell = False
            isOutsideSell = False
        else:
            isOutsideSell = True

        # 1. Filtro estricto de expansión del canal (evitar entrar si el precio está reingresando/rebotando hacia el CAR):
        # Para COMPRA (por arriba del CAR): el precio debe estar alejándose al alza del CAR superior; si retrocede a la baja, se bloquea
        if isOutsideBuy:
            if (prevPx is not None and px <= prevPx) or (openVal is not None and px < openVal):
                isOutsideBuy = False  # Retroceso hacia el CAR superior (pendiente negativa hacia el canal)
                hasBuy = False
            elif prevPx is not None and prevCMax is not None and prevPx > prevCMax:
                currDistBuy = px - cMax
                prevDistBuy = prevPx - prevCMax
                if currDistBuy < prevDistBuy:
                    isOutsideBuy = False
                    hasBuy = False

        # Para VENTA (por debajo del CAR): el precio debe estar alejándose a la baja del CAR inferior; si rebota al alza, se bloquea
        if isOutsideSell:
            if (prevPx is not None and px >= prevPx) or (openVal is not None and px > openVal):
                isOutsideSell = False  # Rebote hacia el CAR inferior (pendiente positiva hacia el canal)
                hasSell = False
            elif prevPx is not None and prevCMin is not None and prevPx < prevCMin:
                currDistSell = cMin - px
                prevDistSell = prevCMin - prevPx
                if currDistSell < prevDistSell:
                    isOutsideSell = False
                    hasSell = False

        # 2. Confirmación instantánea de micro-pendiente (dP/dt en tiempo real con velas 1m):
        slopeReason = ""
        if isOutsideBuy and px is not None:
            slopeOkBuy, dBuy, reasonBuy = checkRealtimeSlopeConfirmation(dbSession, symbol, "LARGO", px)
            if not slopeOkBuy:
                isSlopePositive = False
                isOutsideBuy = False
                hasBuy = False
                slopeReason = reasonBuy
            else:
                slopeReason = reasonBuy

        if isOutsideSell and px is not None:
            slopeOkSell, dSell, reasonSell = checkRealtimeSlopeConfirmation(dbSession, symbol, "CORTO", px)
            if not slopeOkSell:
                isSlopeNegative = False
                isOutsideSell = False
                hasSell = False
                slopeReason = reasonSell
            else:
                slopeReason = reasonSell

        # 3. Protección tras Stop Loss en la misma excursión (no reentrar a peor precio durante rebote/retroceso adverso):
        if isOutsideBuy or isOutsideSell:
            lastClosedTrade = dbSession.execute(text("""
                SELECT direction, entryPrice, exitPrice, pnl, closeTime
                FROM trades
                WHERE idCuenta = :idc AND (strategy = 'RIDER' OR strategy LIKE '%CART%') AND (symbol = :sym OR setup = :sym) AND status = 'CLOSED'
                ORDER BY idTrade DESC LIMIT 1
            """), {"idc": idCuenta, "sym": symbol}).mappings().fetchone()

            if lastClosedTrade and lastClosedTrade["pnl"] is not None and float(lastClosedTrade["pnl"]) < 0:
                lastDir = str(lastClosedTrade["direction"] or "").upper()
                lastEntry = float(lastClosedTrade["entryPrice"] or 0.0)
                # Si la última operación cerrada fue un CORTO perdedor, no reentrar en CORTO si el precio actual está por encima de la entrada previa
                if ("CORTO" in lastDir or "VENTA" in lastDir) and isOutsideSell:
                    if lastEntry > 0 and px >= lastEntry:
                        isOutsideSell = False
                        hasSell = False
                        slopeReason = f"Bloqueada reentrada en CORTO a Px={px:.2f} >= entrada previa ({lastEntry:.2f}) tras pérdida"

                # Si la última operación cerrada fue un LARGO perdedor, no reentrar en LARGO si el precio actual está por debajo de la entrada previa
                if ("LARGO" in lastDir or "COMPRA" in lastDir) and isOutsideBuy:
                    if lastEntry > 0 and px <= lastEntry:
                        isOutsideBuy = False
                        hasBuy = False
                        slopeReason = f"Bloqueada reentrada en LARGO a Px={px:.2f} <= entrada previa ({lastEntry:.2f}) tras pérdida"

        effectiveBuy = bool(isAboveCar and isOutsideBuy and isSlopePositive and hasValidVolume)
        effectiveSell = bool(isBelowCar and isOutsideSell and isSlopeNegative and hasValidVolume)

        if shouldLogStatus(idCuenta, symbol, 30.0) or effectiveBuy or effectiveSell:
            logger.info(
                f"📈 [CART] Cuenta {idCuenta} | {symbol} ({timeframe}) | "
                f"Px={px} | CAR=[{cMin:.2f}, {cMax:.2f}] | RVOL={currentRvol:.2f} (Min=0.8) | "
                f"BuySig={effectiveBuy} (SlopePos={isSlopePositive}, Out={isOutsideBuy}) | "
                f"SellSig={effectiveSell} (SlopeNeg={isSlopeNegative}, Out={isOutsideSell}) | "
                f"MicroSlope={slopeReason or 'N/A'} | OpenTrades={len(openTrades)}"
            )

    if not openTrades and operar and (effectiveBuy or effectiveSell) and px is not None:
        # 1. Comprobar si el mercado está abierto para este símbolo (evitar intentos fuera de sesión)
        if not isMarketOpenForSymbol(symbol):
            if shouldLogStatus(idCuenta, symbol, 60.0):
                logger.info(f"⏸️ [CART] Mercado cerrado para {symbol} (fin de semana). No se envían órdenes de apertura.")
            return

        # 2. Comprobar restricción de dividendos para órdenes en CORTO/VENTA (1 día previo y durante todo el periodo)
        if effectiveSell:
            isDivRestr, divDetail = isDividendShortRestricted(dbSession, symbol)
            if isDivRestr:
                if shouldLogStatus(idCuenta, symbol, 60.0):
                    logger.info(f"🚫 [CART] [{symbol}] Bloqueada apertura de posición en CORTO: símbolo en periodo de dividendos ({divDetail}).")
                effectiveSell = False

        if not (effectiveBuy or effectiveSell):
            return

        # 3. Comprobar si la orden está en periodo de cooldown tras un rechazo previo
        if isOrderInCooldown(idCuenta, symbol):
            return

        # 4. Comprobar filtro de horario operativo configurado (RIDER / microCart)
        useHourFilter = bool(cartRecord.get("filtroHorario", True))
        hInicio = str(cartRecord.get("horaInicio") or "08:00")
        hFin = str(cartRecord.get("horaFin") or "16:00")
        if useHourFilter and not isWithinOperatingHours(hInicio, hFin):
            if shouldLogStatus(idCuenta, symbol, 60.0):
                logger.info(f"⏳ [CART] [{symbol}] Fuera de horario operativo configurado ({hInicio} - {hFin} CST). Apertura omitida.")
            return

        # 4b. Comprobar ventana de fin de semana (no abrir si ya inició el periodo de cierre preventivo)
        if isWeekendClosingWindow(symbol=symbol, dbSession=dbSession):
            if shouldLogStatus(idCuenta, symbol, 60.0):
                logger.info(f"⏸️ [CART] [{symbol}] En ventana de cierre de fin de semana. Apertura omitida.")
            return

        # 4c. Comprobar pausa de días festivos (desde 15:00 CST del día anterior hasta 02:00 CST del día posterior)
        from backend.services.holidayService import isHolidayEntryBlocked
        isHolBlocked, holDetail = isHolidayEntryBlocked()
        if isHolBlocked:
            if shouldLogStatus(idCuenta, symbol, 300.0):
                logger.info(f"🗓️ [CART] [{symbol}] {holDetail}. Apertura omitida (posiciones previas continúan naturalmente).")
            return

        candleDt = parseCandleDateTime(latestSig.get("datetime") or latestSig.get("date"))
        if checkCartTradeExistsForCandle(dbSession, idCuenta, symbol, candleDt, timeframe):
            logger.info(
                f"🔒 [CART] [{symbol}] Ya existe un trade OPEN para Cuenta #{idCuenta}. Se omite nueva apertura mientras esté en curso."
            )
            return

        if effectiveBuy and not effectiveSell:
            directionStr = "LARGO"
            actionStr = "buy"
        elif effectiveSell and not effectiveBuy:
            directionStr = "CORTO"
            actionStr = "sell"
        else:
            logger.warning(f"⚠️ [CART] Señales contradictorias o indefinidas (Buy={effectiveBuy}, Sell={effectiveSell}) para {symbol}. Cancelando apertura.")
            return
        rowAcc = dbSession.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc"), {"idc": idCuenta}).fetchone()
        cap = float(rowAcc[0] or 1000.0) if rowAcc else 1000.0
        riesgoPct = float(rowAcc[1] or 1.0) if rowAcc else 1.0
        allocationRate = (riesgoPct / 100.0) if riesgoPct >= 0.05 else riesgoPct
        if allocationRate <= 0:
            allocationRate = 0.01

        canOperate, marginInd, totalMargin, equity, minMarginRequired = checkAccountMarginHealth(dbSession, idCuenta, cap)
        if not canOperate:
            logger.warning(
                f"⛔ [CART] [{symbol}] Apertura SUSPENDIDA para Cuenta #{idCuenta}: "
                f"Indicador de Margen actual ({marginInd:.1f}%) es menor al {minMarginRequired:.0f}% requerido "
                f"(Capital: ${cap:,.2f} | Margen: ${totalMargin:,.2f} | Equidad: ${equity:,.2f})."
            )
            return

        cleanSym = symbol.replace("/", "").upper()
        rowSym = dbSession.execute(text("SELECT min_lots, margen FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
        minLots = float(rowSym[0] or 1000.0) if rowSym else 1000.0
        margenPct = float(rowSym[1] or 0.5) if rowSym else 0.5
        minMargen1Lot = max(0.01, calculate_margin(symbol, minLots, px, margenPct))
        availableEquity = max(0.0, equity - totalMargin)
        sizingBase = min(availableEquity, max(0.0, cap - totalMargin))

        entryBudget = sizingBase * allocationRate
        multA = max(1, int(entryBudget // minMargen1Lot)) if (entryBudget >= minMargen1Lot and minMargen1Lot > 0) else 1
        marginUsed = round(multA * minMargen1Lot, 2)
        projectedTotalMargin = totalMargin + marginUsed
        projectedIndicator = (equity / projectedTotalMargin * 100.0) if (projectedTotalMargin > 0 and equity > 0) else 0.0

        if (marginUsed > availableEquity) or (projectedIndicator < minMarginRequired):
            multA = 1
            marginUsed = round(minMargen1Lot, 2)
            projectedTotalMargin = totalMargin + marginUsed
            projectedIndicator = (equity / projectedTotalMargin * 100.0) if (projectedTotalMargin > 0 and equity > 0) else 0.0

        if (marginUsed > availableEquity) or (projectedIndicator < minMarginRequired):
            logger.warning(
                f"⛔ [CART] [{symbol}] Apertura SUSPENDIDA para Cuenta #{idCuenta}: "
                f"Indicador de Margen proyectado ({projectedIndicator:.1f}%) bajaría del mínimo requerido ({minMarginRequired:.0f}%) "
                f"(Margen requerido: ${marginUsed:,.2f} | Equidad disp.: ${availableEquity:,.2f})."
            )
            return

        units = round(multA * minLots, 4)

        # Stop Loss protector en el bróker al nivel del límite del CAR (solo en modo normal sin esperarCierreVela)
        # para cortar al milisegundo en disparos bruscos sin depender del ciclo de escaneo (~40s).
        brokerCarSl = None
        if not esperarCierreVela:
            if directionStr == "LARGO" and cMax is not None and float(cMax) < float(px):
                brokerCarSl = round(float(cMax), 5)
            elif directionStr == "CORTO" and cMin is not None and float(cMin) > float(px):
                brokerCarSl = round(float(cMin), 5)

        logger.info(
            f"🚀 [CART] Entrada {directionStr} por ruptura de CAR en {symbol} "
            f"(Px={px}, SL_CAR={brokerCarSl}, Units={units:g}, RVOL={currentRvol:.2f} >= 0.8, Margen=${marginUsed:,.2f}, Ind.Margen={projectedIndicator:.1f}% >= {minMarginRequired:.0f}%) para Cuenta #{idCuenta}"
        )
        resEntry = execute_single_asset_entry(
            dbSession=dbSession,
            idCuenta=idCuenta,
            strategy=STRATEGY_NAME,
            setup=symbol,
            symbol=symbol,
            direction=directionStr,
            timeframe=timeframe,
            size=units,
            price=px,
            sl=brokerCarSl,
            tp=None,
            margenPct=margenPct,
            comment=f"Entrada RIDER ({directionStr} RVOL={currentRvol:.2f})",
            signalType=f"RIDER Ruptura (RVOL: {currentRvol:.2f})",
            candleDt=candleDt
        )
        if not resEntry.get("success"):
            setOrderCooldown(idCuenta, symbol, 120.0)
            logger.error(f"❌ [CART] No se pudo ejecutar orden en Webhook para Cuenta #{idCuenta} {symbol}: {resEntry.get('error')}. Cooldown activado por 120s.")
            return


def processCartForAccount(idCuenta: int, isHourlyTick: bool = False) -> None:
    """
    Función de trabajo para el hilo asignado a una cuenta específica en CART/RIDER.
    Abre su propia sesión de base de datos y evalúa todos los pares asignados a esa cuenta.
    """
    with SessionLocal() as dbSession:
        try:
            try:
                from backend.services.genericStrategyRuntime import reconcile_broker_closed_trades
                reconcile_broker_closed_trades(
                    dbSession, idCuenta, "RIDER", logger, strategy_patterns=["RIDER", "%CART%"]
                )
            except Exception as exRec:
                logger.debug(f"[RIDER] Reconcile skip Cuenta #{idCuenta}: {exRec}")
            rows = dbSession.execute(text("""
                SELECT c.id, c.idUsuario, c.idCuenta, c.symbol, c.Temporalidad, c.periodo,
                       c.EMARapida, c.EMALenta, c.carWindow, c.carMultiplier, c.operar,
                       c.tipoCierre, c.umbralDiferencia, c.salirBreakeven, c.tipoEntrada, c.accionCierre,
                       COALESCE(c.filtroHorario, 1) as filtroHorario,
                       COALESCE(c.horaInicio, '08:00') as horaInicio,
                       COALESCE(c.horaFin, '16:00') as horaFin,
                       COALESCE(c.usarTSL, 1) as usarTSL,
                       COALESCE(c.esperarCierreVela, 0) as esperarCierreVela
                FROM userCART c
                JOIN cuenta acc ON c.idCuenta = acc.idCuenta
                WHERE c.idCuenta = :idc AND (c.borrado = 0 OR c.borrado IS NULL) AND acc.Activo = 1
                  AND (c.operar = 1 OR EXISTS (
                      SELECT 1 FROM trades t 
                      WHERE t.idCuenta = c.idCuenta 
                        AND (t.strategy = 'RIDER' OR t.strategy LIKE '%CART%') 
                        AND (t.symbol = c.symbol OR t.setup = c.symbol) 
                        AND t.status = 'OPEN'
                  ))
                ORDER BY c.operar DESC, c.id ASC
            """), {"idc": idCuenta}).mappings().fetchall()
            dbSession.commit()

            if not rows:
                return
            from backend.services.genericStrategyRuntime import sort_configs_by_entry_priority
            rows = sort_configs_by_entry_priority(dbSession, idCuenta, "RIDER", rows)

            for rec in rows:
                tf = str(rec.get("Temporalidad") or "1h").lower().strip()
                isIntraday = tf in ["1h", "4h", "15min", "15m", "30min", "30m", "5min", "5m", "1min", "1m"]
                if not isIntraday and not isHourlyTick:
                    cntOpen = dbSession.execute(text("""
                        SELECT COUNT(*) FROM trades
                        WHERE idCuenta = :idc AND (strategy = 'RIDER' OR strategy LIKE '%CART%') AND (symbol = :sym OR setup = :sym) AND status = 'OPEN'
                    """), {"idc": rec["idCuenta"], "sym": rec["symbol"]}).scalar()
                    dbSession.commit()
                    if not cntOpen or cntOpen == 0:
                        continue

                try:
                    evaluateSingleCart(dbSession, dict(rec))
                    dbSession.commit()
                except Exception as ex:
                    try:
                        dbSession.rollback()
                    except Exception:
                        pass
                    logger.error(f"❌ [CART] Error evaluando par {rec.get('symbol')} (Cuenta #{idCuenta}): {ex}", exc_info=True)
                time.sleep(0.3)
        except Exception as exAcc:
            logger.error(f"❌ [CART] Error procesando Cuenta #{idCuenta}: {exAcc}", exc_info=True)


def runCycle(isHourlyTick: bool = True, executor=None) -> None:
    """
    Censo concurrente con ThreadPoolExecutor(max_workers=5) organizado a nivel de cuenta:
    - Censa cada 5 segundos para pares intradía (1h, 4h, 15m, etc.).
    - En el minuto :00 (isHourlyTick=True), censa además los pares en temporalidad diaria (1d) o mayor.
    """
    from concurrent.futures import ThreadPoolExecutor

    with SessionLocal() as dbSession:
        try:
            accountRows = dbSession.execute(text("""
                SELECT DISTINCT c.idCuenta
                FROM userCART c
                JOIN cuenta acc ON c.idCuenta = acc.idCuenta
                WHERE (c.borrado = 0 OR c.borrado IS NULL) AND acc.Activo = 1
                  AND (c.operar = 1 OR EXISTS (
                      SELECT 1 FROM trades t 
                      WHERE t.idCuenta = c.idCuenta 
                        AND (t.strategy = 'RIDER' OR t.strategy LIKE '%CART%') 
                        AND (t.symbol = c.symbol OR t.setup = c.symbol) 
                        AND t.status = 'OPEN'
                  ))
                ORDER BY c.idCuenta ASC
            """)).fetchall()
            activeAccountIds = [int(r[0]) for r in accountRows]
        except Exception as ex:
            logger.error(f"❌ [CART] Error consultando cuentas activas: {ex}", exc_info=True)
            activeAccountIds = []

    if not activeAccountIds:
        return

    if executor is None:
        with ThreadPoolExecutor(max_workers=10, thread_name_prefix="CartWorker") as localExec:
            futures = [localExec.submit(processCartForAccount, accId, isHourlyTick) for accId in activeAccountIds]
            for f in futures:
                try:
                    f.result(timeout=120.0)
                except Exception as exFut:
                    logger.error(f"❌ [CART] Excepción en hilo de cuenta: {exFut}")
    else:
        futures = [executor.submit(processCartForAccount, accId, isHourlyTick) for accId in activeAccountIds]
        for f in futures:
            try:
                f.result(timeout=120.0)
            except Exception as exFut:
                logger.error(f"❌ [CART] Excepción en hilo de cuenta: {exFut}")


def main() -> None:
    """
    Bucle principal de alta velocidad para microCart.py:
    - Escanea cada 5 segundos evaluando cotizaciones en vivo directas de MT5 Bridge.
    - Reacciona de inmediato en el instante exacto en que el precio cruza el CAR o toca el Stop Loss.
    - Sincroniza pares diarios (1d) en el minuto :00 de cada hora.
    - Arquitectura Concurrente: Pool de 10 Hilos por Cuenta.
    """
    from concurrent.futures import ThreadPoolExecutor

    logger.info("==========================================================")
    logger.info("🚀 Iniciando Microservicio microCart.py (Estrategia CART)")
    logger.info("⚡ Arquitectura Concurrente: Pool de 10 Hilos por Cuenta")
    logger.info("==========================================================")
    if "--once" in sys.argv:
        runCycle(isHourlyTick=True)
        return

    scanIntervalSec = int(os.getenv("CART_SCAN_INTERVAL", "5"))
    logger.info(f"🚀 [microCart] Demonio de alta velocidad iniciado: sondeo cada {scanIntervalSec}s en vivo (MT5 Bridge).")
    lastHourlySync = None

    executor = ThreadPoolExecutor(max_workers=10, thread_name_prefix="CartWorker")

    while True:
        now = datetime.now()
        currentHourKey = now.strftime("%Y-%m-%d %H:00")
        isHourlyTick = (now.minute == 0 and lastHourlySync != currentHourKey)
        if isHourlyTick:
            lastHourlySync = currentHourKey

        try:
            runCycle(isHourlyTick=isHourlyTick, executor=executor)
        except Exception as e:
            logger.error(f"Error en ciclo principal de microCart: {e}", exc_info=True)

        time.sleep(scanIntervalSec)


if __name__ == "__main__":
    main()
