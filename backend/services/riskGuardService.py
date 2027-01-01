#!/usr/bin/env python3
"""
Servicio Centralizado de Guardias de Capital y Riesgo (ATALA.ia)
================================================================
Tres protecciones duras antes de abrir cualquier nueva posición (nunca cierra
posiciones ya abiertas):
  1. Bloqueo de temporalidades ruidosas (1min / 5min): mínimo 15min.
  2. Guardia de Riesgo Máximo en Dólares por Trade: rechaza entradas donde
     la pérdida real al Stop Loss (con el lote calculado) exceda el
     `riesgoPorOperacion` (%) de la cuenta (+15% de holgura por redondeo).
  3. Daily Loss Limit global por cuenta: si la pérdida realizada del día
     (operaciones cerradas hoy) alcanza el límite diario (2 × porcentajePerdida,
     acotado a [2.0%, 5.0%], por defecto 3.0%), pausa nuevas entradas hasta
     el día siguiente 00:00.
"""

import logging
from typing import Optional, Tuple

from sqlalchemy import text

from backend.core.pnl_calculator import calculate_unrealized_pnl

logger = logging.getLogger("riskGuardService")

BLOCKED_TIMEFRAMES = {"1m", "1min", "5m", "5min"}
DEFAULT_RISK_PCT = 2.0
MAX_RISK_PCT_CAP = 5.0
RISK_ROUNDING_TOLERANCE = 1.15  # 15% de holgura por redondeo a minLots
DEFAULT_DAILY_LOSS_PCT = 3.0


def isTimeframeBlocked(timeframe: Optional[str]) -> Tuple[bool, str]:
    tf = str(timeframe or "").strip().lower()
    if tf in BLOCKED_TIMEFRAMES:
        return True, f"⛔ [TIMEFRAME] Temporalidad '{timeframe}' bloqueada por ruido/spread (mínimo 15min)."
    return False, ""


def isDailyLossLimitBlocked(
    idCuenta: int,
    dbSession=None,
) -> Tuple[bool, str]:
    """
    Evalúa si la cuenta alcanzó su límite de pérdida diaria realizada (hoy).
    Límite diario = clamp(2 × cuenta.porcentajePerdida, 2.0%, 5.0%), default 3.0%.
    Base de capital = cuenta.Capital + margen retenido en posiciones OPEN.
    """
    if not idCuenta or int(idCuenta) <= 0:
        return False, ""

    own_session = False
    db = dbSession
    if db is None:
        from database.models import SessionLocal
        db = SessionLocal()
        own_session = True

    try:
        acc = db.execute(
            text("""
                SELECT Nombre, COALESCE(Capital, 0) AS cap,
                       COALESCE(porcentajePerdida, 1.5) AS pctPerdida
                FROM cuenta
                WHERE idCuenta = :idc
                LIMIT 1
            """),
            {"idc": int(idCuenta)},
        ).mappings().fetchone()
        if not acc:
            return False, ""

        free_cap = float(acc["cap"] or 0.0)
        pct_perdida = float(acc["pctPerdida"] or 1.5)
        daily_limit_pct = max(2.0, min(5.0, pct_perdida * 2.0)) if pct_perdida > 0 else DEFAULT_DAILY_LOSS_PCT

        mrg_row = db.execute(
            text("""
                SELECT COALESCE(SUM(COALESCE(margin_used, 0)), 0) AS mrg
                FROM trades
                WHERE idCuenta = :idc AND status = 'OPEN'
            """),
            {"idc": int(idCuenta)},
        ).fetchone()
        locked_margin = float(mrg_row[0] or 0.0) if mrg_row else 0.0
        base_cap = free_cap + locked_margin
        if base_cap <= 0.0:
            return False, ""

        pnl_row = db.execute(
            text("""
                SELECT COALESCE(SUM(COALESCE(pnl, 0)), 0) AS day_pnl, COUNT(*) AS cnt
                FROM trades
                WHERE idCuenta = :idc
                  AND status = 'CLOSED'
                  AND DATE(closeTime) = CURDATE()
                  AND COALESCE(strategy, '') NOT IN ('Depósito', 'Retiro', 'Deposito')
            """),
            {"idc": int(idCuenta)},
        ).fetchone()
        today_pnl = float(pnl_row[0] or 0.0) if pnl_row else 0.0
        today_cnt = int(pnl_row[1] or 0) if pnl_row else 0

        limit_usd = round(base_cap * (daily_limit_pct / 100.0), 2)
        if today_pnl <= -limit_usd and limit_usd > 0.0:
            return True, (
                f"🛑 [DAILY LOSS LIMIT] Cuenta #{idCuenta} ({acc['Nombre']}) alcanzó pérdida diaria "
                f"realizada de -${abs(today_pnl):,.2f} ({today_cnt} ops cerradas hoy) >= límite "
                f"-{daily_limit_pct:.1f}% (-${limit_usd:,.2f} de ${base_cap:,.2f}). "
                f"Nuevas entradas pausadas hasta mañana 00:00."
            )
        return False, ""
    except Exception as exc:
        logger.debug(f"isDailyLossLimitBlocked omitido para Cuenta #{idCuenta}: {exc}")
        return False, ""
    finally:
        if own_session:
            try:
                db.close()
            except Exception:
                pass


def isTradeRiskUsdBlocked(
    symbol: str,
    direction: str,
    entryPrice: float,
    slPrice: Optional[float],
    size: float,
    equity: float,
    accountCapital: float,
    riskPct: Optional[float] = None,
    dbSession=None,
) -> Tuple[bool, str]:
    """
    Calcula la pérdida real en USD si el precio alcanza el Stop Loss con el lote dado.
    Bloquea la entrada si excede `baseCap * (riskPct / 100) * 1.15`.
    """
    try:
        px = float(entryPrice or 0.0)
        sl = float(slPrice or 0.0)
        sz = float(size or 0.0)
        if px <= 0.0 or sl <= 0.0 or sz <= 0.0 or abs(px - sl) < 1e-10:
            return False, ""

        base_cap = max(float(equity or 0.0), float(accountCapital or 0.0))
        if base_cap <= 0.0:
            return False, ""

        rp = float(riskPct or 0.0)
        if rp <= 0.0:
            rp = DEFAULT_RISK_PCT
        rp = min(rp, MAX_RISK_PCT_CAP)

        pip_size = 0.0001
        if dbSession is not None:
            try:
                row = dbSession.execute(
                    text("""
                        SELECT pip FROM symbols
                        WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                        LIMIT 1
                    """),
                    {"sym": symbol},
                ).fetchone()
                if row and row[0] is not None and float(row[0]) > 0:
                    pip_size = float(row[0])
            except Exception:
                pass

        sl_pnl, _, _, _ = calculate_unrealized_pnl(
            symbol=symbol,
            direction=direction,
            entry_price=px,
            current_price=sl,
            size=sz,
            pip_size=pip_size,
        )
        risk_usd = abs(float(sl_pnl or 0.0))
        max_allowed = base_cap * (rp / 100.0) * RISK_ROUNDING_TOLERANCE
        if risk_usd > max_allowed:
            return True, (
                f"⛔ [MAX RISK GUARD] {symbol}: SL a {sl} con lote {sz} implica pérdida real de "
                f"${risk_usd:,.2f} (> ${max_allowed:,.2f} máx = {rp:.2f}% de ${base_cap:,.2f} +15% tol). "
                f"Entrada bloqueada para proteger capital."
            )
        return False, ""
    except Exception as exc:
        logger.debug(f"isTradeRiskUsdBlocked omitido para {symbol}: {exc}")
        return False, ""


MAX_CONCURRENT_STRATEGIES_PER_SYMBOL = 2


def isCrossfireSymbolBlocked(
    idCuenta: int,
    symbol: str,
    strategy: str = "",
    maxConcurrent: int = MAX_CONCURRENT_STRATEGIES_PER_SYMBOL,
    dbSession=None,
) -> Tuple[bool, str]:
    """
    Limita fuego cruzado: impide abrir más de `maxConcurrent` (default 2) posiciones
    simultáneas (status='OPEN') en el mismo activo dentro de la misma cuenta
    entre estrategias direccionales (excluye RATIO/RATIOS y CONCILIACION).
    """
    strat_u = str(strategy or "").strip().upper()
    if not idCuenta or int(idCuenta) <= 0 or not symbol or strat_u in ("RATIO", "RATIOS", "CONCILIACION"):
        return False, ""

    clean_sym = str(symbol).replace("/", "").replace("_", "").strip().upper()
    if not clean_sym:
        return False, ""

    own_session = False
    db = dbSession
    if db is None:
        from database.models import SessionLocal
        db = SessionLocal()
        own_session = True

    try:
        rows = db.execute(
            text("""
                SELECT strategy
                FROM trades
                WHERE idCuenta = :idc
                  AND status = 'OPEN'
                  AND UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :sym
                  AND UPPER(COALESCE(strategy, '')) NOT IN ('RATIO', 'RATIOS', 'CONCILIACION')
            """),
            {"idc": int(idCuenta), "sym": clean_sym},
        ).fetchall()
        open_cnt = len(rows)
        if open_cnt >= int(maxConcurrent):
            open_strats = ", ".join(sorted({str(r[0] or "?") for r in rows}))
            return True, (
                f"🛡️ [CROSSFIRE GUARD] Cuenta #{idCuenta} {symbol} ({strategy}): ya existen "
                f"{open_cnt} posiciones abiertas en este activo ({open_strats}; máx {maxConcurrent}). "
                f"Entrada bloqueada para evitar fuego cruzado."
            )
        return False, ""
    except Exception as exc:
        logger.debug(f"isCrossfireSymbolBlocked omitido para Cuenta #{idCuenta} {symbol}: {exc}")
        return False, ""
    finally:
        if own_session:
            try:
                db.close()
            except Exception:
                pass


# =============================================================================
# MÓDULO 1: FILTRO AUTOMÁTICO DE RÉGIMEN DE MERCADO (TENDENCIA VS RANGO MUERTO)
# =============================================================================
REGIME_MIN_ADX = 18.0
REGIME_MIN_ATR_RATIO = 0.70
REGIME_MIN_VOL_RATIO = 0.40
REGIME_VOL_ADX_BYPASS = 22.0


def _compute_adx_atr_series(highs, lows, closes, period: int = 14):
    """Calcula ADX(14) y ATR(14) con suavizado Wilder sobre listas de precios."""
    n = len(closes)
    if n < period + 2:
        return None, None, None
    trs, plus_dm, minus_dm = [], [], []
    for i in range(1, n):
        h, l, pc = highs[i], lows[i], closes[i - 1]
        tr = max(h - l, abs(h - pc), abs(l - pc))
        up = h - highs[i - 1]
        dn = lows[i - 1] - l
        pdm = up if (up > dn and up > 0.0) else 0.0
        mdm = dn if (dn > up and dn > 0.0) else 0.0
        trs.append(tr)
        plus_dm.append(pdm)
        minus_dm.append(mdm)

    atr_s = sum(trs[:period]) / period
    pdm_s = sum(plus_dm[:period]) / period
    mdm_s = sum(minus_dm[:period]) / period
    atrs = [atr_s]
    dxs = []
    for i in range(period, len(trs)):
        atr_s = (atr_s * (period - 1) + trs[i]) / period
        pdm_s = (pdm_s * (period - 1) + plus_dm[i]) / period
        mdm_s = (mdm_s * (period - 1) + minus_dm[i]) / period
        atrs.append(atr_s)
        if atr_s > 1e-12:
            pdi = 100.0 * (pdm_s / atr_s)
            mdi = 100.0 * (mdm_s / atr_s)
            denom = pdi + mdi
            dx = 100.0 * abs(pdi - mdi) / denom if denom > 1e-12 else 0.0
        else:
            dx = 0.0
        dxs.append(dx)

    if len(dxs) < period:
        return None, None, None
    adx = sum(dxs[:period]) / period
    for dx in dxs[period:]:
        adx = (adx * (period - 1) + dx) / period

    atr_now = atrs[-1]
    atr_window = atrs[-50:] if len(atrs) >= 50 else atrs
    atr_mean = sum(atr_window) / max(1, len(atr_window))
    atr_ratio = (atr_now / atr_mean) if atr_mean > 1e-12 else 1.0
    return adx, atr_now, atr_ratio


def isMarketRegimeBlocked(
    symbol: str,
    timeframe: Optional[str] = "15min",
    strategy: str = "",
    dbSession=None,
) -> Tuple[bool, str]:
    """
    Evita disparar estrategias direccionales en rangos muertos o mercado sin liquidez:
      - Bloquea si ADX(14) < 18 Y ATR(14) < 70% de su media(50) (rango muerto comprimido).
      - Bloquea si Volumen < 40% del promedio(20) y ADX(14) < 22 (mercado seco sin tendencia).
    Excluye RATIO/RATIOS y CONCILIACION.
    """
    strat_u = str(strategy or "").strip().upper()
    if not symbol or strat_u in ("RATIO", "RATIOS", "CONCILIACION"):
        return False, ""

    tf = str(timeframe or "15min").strip().lower()
    if tf in ("1m", "1min", "5m", "5min", ""):
        tf = "15min"

    own_session = False
    db = dbSession
    if db is None:
        from database.models import SessionLocal
        db = SessionLocal()
        own_session = True

    try:
        rows = db.execute(
            text("""
                SELECT high, low, close, COALESCE(volume, 0) AS vol
                FROM candles
                WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                  AND timeframe = :tf
                ORDER BY timestamp DESC
                LIMIT 80
            """),
            {"sym": symbol, "tf": tf},
        ).fetchall()
        if len(rows) < 35 and tf != "15min":
            rows = db.execute(
                text("""
                    SELECT high, low, close, COALESCE(volume, 0) AS vol
                    FROM candles
                    WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                      AND timeframe = '15min'
                    ORDER BY timestamp DESC
                    LIMIT 80
                """),
                {"sym": symbol},
            ).fetchall()
        if len(rows) < 35:
            return False, ""

        rows = list(reversed(rows))
        highs = [float(r[0]) for r in rows if r[0] is not None and r[1] is not None and r[2] is not None]
        lows = [float(r[1]) for r in rows if r[0] is not None and r[1] is not None and r[2] is not None]
        closes = [float(r[2]) for r in rows if r[0] is not None and r[1] is not None and r[2] is not None]
        vols = [float(r[3] or 0.0) for r in rows if r[0] is not None and r[1] is not None and r[2] is not None]

        adx, _atr_now, atr_ratio = _compute_adx_atr_series(highs, lows, closes, period=14)
        if adx is None:
            return False, ""

        # Régimen estacional dinámico (Normal / Transición Verano / Baja Liquidez Festivo)
        smode = getSeasonalRegimeMode()
        eff_min_adx = float(smode.get("min_adx", REGIME_MIN_ADX))
        is_low_liq = (smode.get("mode") == "LOW_LIQ")

        # Confirmación de 2 velas cerradas en modo Baja Liquidez (evita mechas aisladas de apertura)
        adx_prev = adx
        if is_low_liq and len(highs) >= 36:
            _p_adx, _, _ = _compute_adx_atr_series(highs[:-1], lows[:-1], closes[:-1], period=14)
            if _p_adx is not None:
                adx_prev = _p_adx

        if is_low_liq and strat_u in FAST_BREAKOUT_STRATS:
            if min(adx, adx_prev) < 26.0 or atr_ratio < 0.85:
                return True, (
                    f"📉 [REGIME GUARD · BAJA LIQUIDEZ] {symbol} ({strategy} {tf}) sin expansión sostenida: "
                    f"ADX={adx:.1f}/{adx_prev:.1f} (<26) o ATR={atr_ratio*100:.0f}% (<85%). Entrada omitida."
                )

        if (adx < eff_min_adx or (is_low_liq and adx_prev < eff_min_adx)) and atr_ratio < (0.80 if is_low_liq else REGIME_MIN_ATR_RATIO):
            return True, (
                f"📉 [REGIME GUARD] {symbol} ({tf}) en rango muerto: ADX={adx:.1f} (<{eff_min_adx:.0f}) "
                f"y ATR={atr_ratio*100:.0f}% de su media. Entrada omitida."
            )

        if len(vols) >= 21:
            # Usar la última vela cerrada (índice -2) para evitar vela en formación con volumen parcial
            prev_vols = [v for v in vols[-22:-2] if v > 0]
            last_closed_vol = vols[-2]
            if len(prev_vols) >= 10 and last_closed_vol > 0:
                avg_vol = sum(prev_vols) / len(prev_vols)
                vol_ratio = last_closed_vol / avg_vol if avg_vol > 0 else 1.0
                if vol_ratio < REGIME_MIN_VOL_RATIO and adx < REGIME_VOL_ADX_BYPASS:
                    return True, (
                        f"📉 [REGIME GUARD] {symbol} ({tf}) sin liquidez: Vol={vol_ratio*100:.0f}% del promedio "
                        f"(<{REGIME_MIN_VOL_RATIO*100:.0f}%) y ADX={adx:.1f} (<{REGIME_VOL_ADX_BYPASS:.0f}). Entrada omitida."
                    )

        return False, ""
    except Exception as exc:
        logger.debug(f"isMarketRegimeBlocked omitido para {symbol}: {exc}")
        return False, ""
    finally:
        if own_session:
            try:
                db.close()
            except Exception:
                pass


# =============================================================================
# MÓDULO 2: FILTRO AUTOMÁTICO DE HORARIOS MUERTOS (POR TIPO DE ACTIVO)
# =============================================================================
CRYPTO_WEEKEND_BLOCKED_STRATS = {"PATRON4H", "SPEEDBOT", "VWAP"}
CRYPTO_TOKENS = ("BTC", "ETH", "ETHEREUM", "SOL", "XRP", "ADA", "DOGE", "LTC")
ASIA_ACTIVE_TOKENS = ("JPY", "AUD", "NZD", "SGD", "HKD")


def isDeadSessionBlocked(
    symbol: str,
    strategy: str = "",
    now_ny=None,
) -> Tuple[bool, str]:
    """
    Bloquea entradas direccionales en horarios muertos de baja liquidez (hora Nueva York):
      - Cripto en fin de semana (sábado/domingo) para estrategias intradía (PATRON4H, SPEEDBOT, VWAP).
      - Apertura dominical (Dom 17:00-23:59 NY y Lun 00:00-01:59 NY) hasta apertura de Londres.
      - Sesión asiática muerta (Lun-Vie 17:00-01:59 NY) para activos exclusivos de Londres/NY
        (permite pares con JPY/AUD/NZD/SGD y cripto entre semana).
    Excluye RATIO/RATIOS y CONCILIACION.
    """
    strat_u = str(strategy or "").strip().upper()
    if not symbol or strat_u in ("RATIO", "RATIOS", "CONCILIACION"):
        return False, ""

    try:
        from datetime import datetime
        import pytz

        tz_ny = pytz.timezone("America/New_York")
        dt = now_ny if now_ny is not None else datetime.now(tz_ny)
        if dt.tzinfo is None:
            dt = tz_ny.localize(dt)
        else:
            dt = dt.astimezone(tz_ny)

        wd = dt.weekday()  # 0=Lun .. 4=Vie, 5=Sab, 6=Dom
        hr = dt.hour
        sym_u = str(symbol).upper().strip()
        is_crypto = any(tok in sym_u for tok in CRYPTO_TOKENS)
        is_asia_pair = any(tok in sym_u for tok in ASIA_ACTIVE_TOKENS)

        # 1. Cripto en fin de semana (sábado o domingo) en estrategias intradía sensibles a rango
        if is_crypto:
            if wd in (5, 6) and strat_u in CRYPTO_WEEKEND_BLOCKED_STRATS:
                return True, (
                    f"🕒 [DEAD SESSION] {symbol} ({strategy}): cripto en fin de semana (baja liquidez institucional). "
                    f"Entrada bloqueada hasta lunes."
                )
            return False, ""

        smode_ds = getSeasonalRegimeMode(now_ny=dt)
        london_hr = int(smode_ds.get("london_open_ny_hour", 2))

        # 2. Apertura dominical (Dom >= 17:00 NY) o madrugada del lunes antes de Londres
        if (wd == 6 and hr >= 17) or (wd == 0 and hr < london_hr):
            return True, (
                f"🕒 [DEAD SESSION] {symbol} ({strategy}): apertura dominical/pre-Londres "
                f"({dt.strftime('%a %H:%M')} NY). Esperando liquidez de Londres ({london_hr:02d}:00 NY)."
            )

        # 3. Sesión asiática muerta (en baja liquidez retrasa 60m hasta 03:00 NY)
        if not is_asia_pair and (hr >= 17 or hr < london_hr):
            return True, (
                f"🕒 [DEAD SESSION] {symbol} ({strategy}): fuera de sesión activa Londres+NY "
                f"({dt.strftime('%H:%M')} NY; ventana activa {london_hr:02d}:00-17:00 NY)."
            )

        return False, ""
    except Exception as exc:
        logger.debug(f"isDeadSessionBlocked omitido para {symbol}: {exc}")
        return False, ""


# =============================================================================
# MÓDULO 3: COOLDOWN AUTOMÁTICO POR RACHA PERDEDORA (MISMO DÍA)
# =============================================================================
MAX_CONSECUTIVE_DAILY_LOSSES = 2


def isLossStreakCooldownBlocked(
    idCuenta: int,
    strategy: str,
    symbol: str,
    maxConsecutiveLosses: int = MAX_CONSECUTIVE_DAILY_LOSSES,
    dbSession=None,
) -> Tuple[bool, str]:
    """
    Si un mismo (idCuenta, strategy, symbol) cierra `maxConsecutiveLosses` (default 2)
    operaciones consecutivas en pérdida hoy, pausa ese activo en esa estrategia hasta
    mañana 00:00 (sin modificar `operar` en BD).
    """
    strat_u = str(strategy or "").strip().upper()
    if not idCuenta or int(idCuenta) <= 0 or not symbol or strat_u in ("RATIO", "RATIOS", "CONCILIACION"):
        return False, ""

    clean_sym = str(symbol).replace("/", "").replace("_", "").strip().upper()
    own_session = False
    db = dbSession
    if db is None:
        from database.models import SessionLocal
        db = SessionLocal()
        own_session = True

    try:
        strat_aliases = ("RIDER", "CART") if strat_u in ("RIDER", "CART") else (strat_u,)
        placeholders = ", ".join(f":st{i}" for i in range(len(strat_aliases)))
        params = {"idc": int(idCuenta), "sym": clean_sym, "lim": int(maxConsecutiveLosses)}
        for i, al in enumerate(strat_aliases):
            params[f"st{i}"] = al

        rows = db.execute(
            text(f"""
                SELECT COALESCE(pnl, 0) AS pnl
                FROM trades
                WHERE idCuenta = :idc
                  AND status = 'CLOSED'
                  AND DATE(closeTime) = CURDATE()
                  AND UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :sym
                  AND UPPER(COALESCE(strategy, '')) IN ({placeholders})
                ORDER BY closeTime DESC, idTrade DESC
                LIMIT :lim
            """),
            params,
        ).fetchall()

        if len(rows) >= int(maxConsecutiveLosses) and all(float(r[0] or 0.0) < 0.0 for r in rows):
            tot_loss = sum(abs(float(r[0] or 0.0)) for r in rows)
            return True, (
                f"🧊 [COOLDOWN RACHA] Cuenta #{idCuenta} {strategy} {symbol}: {len(rows)} pérdidas consecutivas "
                f"hoy (-${tot_loss:,.2f}). En pausa automática hasta mañana 00:00."
            )
        return False, ""
    except Exception as exc:
        logger.debug(f"isLossStreakCooldownBlocked omitido para Cuenta #{idCuenta} {strategy} {symbol}: {exc}")
        return False, ""
    finally:
        if own_session:
            try:
                db.close()
            except Exception:
                pass


# =============================================================================
# MÓDULO 4: MODOS ESTACIONALES (NORMAL / VERANO LENTO / BAJA LIQUIDEZ) + SL ANTI-BARRIDO
# =============================================================================
HOLIDAY_RISK_MULTIPLIER = 0.50
TRANSITION_RISK_MULTIPLIER = 0.75
FAST_BREAKOUT_STRATS = {"VWAP", "BREAKOUT", "SILVERBULLET", "PATRON4H"}
SL_MIN_PCT_FOREX = 0.0018
SL_MIN_PCT_INDEX = 0.0035
SL_MIN_PCT_CRYPTO = 0.0060


def _easter_sunday(year: int):
    """Algoritmo gregoriano anónimo para calcular Domingo de Pascua."""
    from datetime import date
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


def getSeasonalRegimeMode(now_ny=None) -> dict:
    """
    Determina el modo estacional del mercado (hora NY):
      - LOW_LIQ (50% riesgo, ADX>=23 en 2 velas, Londres 03:00 NY, rupturas rápidas ultra-selectivas):
          Navidad/Año Nuevo (21 dic – 5 ene), Semana Santa, 3–5 jul, Thanksgiving.
      - TRANSITION (75% riesgo, ADX>=21, Londres 02:00 NY):
          Verano lento (julio y agosto fuera de 3–5 jul).
      - NORMAL (100% riesgo, ADX>=18, Londres 02:00 NY):
          Resto del año.
    """
    default_normal = {
        "mode": "NORMAL",
        "risk_mult": 1.0,
        "min_adx": REGIME_MIN_ADX,
        "london_open_ny_hour": 2,
        "reason": "",
    }
    try:
        from datetime import datetime, date, timedelta
        import pytz

        tz_ny = pytz.timezone("America/New_York")
        dt = now_ny if now_ny is not None else datetime.now(tz_ny)
        if dt.tzinfo is None:
            dt = tz_ny.localize(dt)
        else:
            dt = dt.astimezone(tz_ny)
        d = dt.date()
        y, mo, dy = d.year, d.month, d.day

        if (mo == 12 and dy >= 21) or (mo == 1 and dy <= 5):
            return {
                "mode": "LOW_LIQ",
                "risk_mult": HOLIDAY_RISK_MULTIPLIER,
                "min_adx": 23.0,
                "london_open_ny_hour": 3,
                "reason": "🎄 Modo Baja Liquidez (Navidad y Año Nuevo, 21 dic al 5 ene): riesgo al 50%, filtro estricto y Londres 03:00 NY",
            }
        if mo == 7 and 3 <= dy <= 5:
            return {
                "mode": "LOW_LIQ",
                "risk_mult": HOLIDAY_RISK_MULTIPLIER,
                "min_adx": 23.0,
                "london_open_ny_hour": 3,
                "reason": "🎆 Modo Baja Liquidez (Independencia de EE. UU.): riesgo al 50% y filtro estricto",
            }
        easter = _easter_sunday(y)
        if (easter - timedelta(days=6)) <= d <= (easter + timedelta(days=2)):
            return {
                "mode": "LOW_LIQ",
                "risk_mult": HOLIDAY_RISK_MULTIPLIER,
                "min_adx": 23.0,
                "london_open_ny_hour": 3,
                "reason": "⛪ Modo Baja Liquidez (Semana Santa): riesgo al 50% y filtro estricto",
            }
        nov1 = date(y, 11, 1)
        first_thu = nov1 + timedelta(days=(3 - nov1.weekday()) % 7)
        thanksgiving = first_thu + timedelta(weeks=3)
        if d in (thanksgiving, thanksgiving + timedelta(days=1)):
            return {
                "mode": "LOW_LIQ",
                "risk_mult": HOLIDAY_RISK_MULTIPLIER,
                "min_adx": 23.0,
                "london_open_ny_hour": 3,
                "reason": "🦃 Modo Baja Liquidez (Acción de Gracias EE. UU.): riesgo al 50% y filtro estricto",
            }
        if mo in (7, 8):
            return {
                "mode": "TRANSITION",
                "risk_mult": TRANSITION_RISK_MULTIPLIER,
                "min_adx": 21.0,
                "london_open_ny_hour": 2,
                "reason": "☀️ Modo Verano Lento (julio–agosto): riesgo al 75% y filtro de tendencia moderado",
            }

        # 6. Domingo completo (baja liquidez de fin de semana en cripto y apertura dominical)
        wd_ny = dt.weekday()
        if wd_ny == 6:
            return {
                "mode": "TRANSITION",
                "risk_mult": HOLIDAY_RISK_MULTIPLIER,
                "min_adx": 22.0,
                "london_open_ny_hour": 2,
                "reason": "📉 Modo Domingo (baja liquidez de fin de semana): riesgo reducido al 50% y filtro más selectivo",
            }

        # 7. Tarde de Viernes (>= 12:00 NY / 11:00 CDMX): cierre de libros institucional antes del fin de semana
        if wd_ny == 4 and dt.hour >= 12:
            return {
                "mode": "TRANSITION",
                "risk_mult": TRANSITION_RISK_MULTIPLIER,
                "min_adx": 22.0,
                "london_open_ny_hour": 2,
                "reason": "📉 Tarde de viernes: riesgo reducido al 75% y filtro más selectivo antes del cierre semanal",
            }

        return default_normal
    except Exception as exc:
        logger.debug(f"getSeasonalRegimeMode omitido: {exc}")
        return default_normal


def isYearEndBlackout(now_ny=None) -> Tuple[bool, str]:
    """
    Blackout institucional de festivos prolongados (sin nuevas entradas):
      - 24 al 26 de diciembre (Nochebuena / Navidad)
      - 30 de diciembre al 2 de enero (cierre anual de libros y Año Nuevo)
      - Semana Santa: Jueves Santo a Lunes de Pascua (easter - 3 a easter + 1)
    Las posiciones ya abiertas continúan gestionándose normalmente con su TP/SL/BE/TSL.
    """
    try:
        from datetime import datetime, timedelta
        import pytz
        tz_ny = pytz.timezone("America/New_York")
        dt = now_ny if now_ny is not None else datetime.now(tz_ny)
        if dt.tzinfo is None:
            dt = tz_ny.localize(dt)
        else:
            dt = dt.astimezone(tz_ny)
        d = dt.date()
        mo, dy = d.month, d.day
        if mo == 12 and 24 <= dy <= 26:
            return True, "🛑 Blackout Fin de Año (24–26 dic): nuevas entradas pausadas por liquidez mínima (Navidad)"
        if (mo == 12 and dy >= 30) or (mo == 1 and dy <= 2):
            return True, "🛑 Blackout Fin de Año (30 dic – 2 ene): nuevas entradas pausadas por cierre de libros y Año Nuevo"
        easter = _easter_sunday(d.year)
        if (easter - timedelta(days=3)) <= d <= (easter + timedelta(days=1)):
            return True, "🛑 Blackout Semana Santa (Jueves Santo – Lunes de Pascua): nuevas entradas pausadas por festivo bancario prolongado"
    except Exception as exc:
        logger.debug(f"isYearEndBlackout omitido: {exc}")
    return False, ""


def getHolidayLowLiquidityMode(now_ny=None) -> Tuple[bool, float, str]:
    """Wrapper retrocompatible sobre getSeasonalRegimeMode()."""
    sm = getSeasonalRegimeMode(now_ny=now_ny)
    is_active = sm.get("mode") in ("LOW_LIQ", "TRANSITION")
    return is_active, float(sm.get("risk_mult", 1.0)), str(sm.get("reason", ""))


def isStopLossTooTightBlocked(
    symbol: str,
    entryPrice: float,
    slPrice: Optional[float],
    strategy: str = "",
    timeframe: str = "15min",
    dbSession=None,
) -> Tuple[bool, str]:
    """
    Protección anti-barrido de Stop Loss en baja volatilidad:
    Impide abrir posiciones cuyo SL esté demasiado pegado al precio de entrada frente
    al spread/ruido estructural del activo o al ATR promedio de 60 velas.
    """
    strat_u = str(strategy or "").strip().upper()
    if not symbol or strat_u in ("RATIO", "RATIOS", "CONCILIACION"):
        return False, ""
    if slPrice is None or float(slPrice or 0) <= 0 or float(entryPrice or 0) <= 0:
        return False, ""

    ep = float(entryPrice)
    sl = float(slPrice)
    sl_dist = abs(ep - sl)
    sl_pct = sl_dist / ep

    sym_u = str(symbol).upper().strip()
    is_crypto = any(tok in sym_u for tok in CRYPTO_TOKENS)
    is_forex = ("/" in sym_u and not is_crypto and not any(m in sym_u for m in ("XAU", "XAG", "XTI", "XBR")))

    min_pct = SL_MIN_PCT_CRYPTO if is_crypto else (SL_MIN_PCT_FOREX if is_forex else SL_MIN_PCT_INDEX)
    sm = getSeasonalRegimeMode()
    if sm.get("mode") == "LOW_LIQ":
        min_pct *= 1.15

    if sl_pct < min_pct:
        return True, (
            f"🛡️ [SL ANTI-BARRIDO] {symbol} ({strategy}): SL a {sl_pct*100:.2f}% (< piso mínimo {min_pct*100:.2f}%). "
            f"Demasiado pegado al spread/ruido actual; entrada omitida."
        )

    own_session = False
    db = dbSession
    if db is None:
        try:
            from backend.database.models import SessionLocal
        except Exception:
            from database.models import SessionLocal
        db = SessionLocal()
        own_session = True
    try:
        tf_norm = str(timeframe or "15min").strip().lower()
        rows = db.execute(text("""
            SELECT high, low, close FROM candles
            WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
              AND timeframe = :tf
            ORDER BY timestamp DESC LIMIT 60
        """), {"sym": symbol, "tf": tf_norm}).fetchall()
        if len(rows) >= 25:
            rows = list(reversed(rows))
            hi = [float(r[0]) for r in rows if r[0] is not None and r[1] is not None and r[2] is not None]
            lo = [float(r[1]) for r in rows if r[0] is not None and r[1] is not None and r[2] is not None]
            cl = [float(r[2]) for r in rows if r[0] is not None and r[1] is not None and r[2] is not None]
            _, atr_now, atr_ratio = _compute_adx_atr_series(hi, lo, cl, period=14)
            if atr_now and atr_now > 0 and atr_ratio and atr_ratio > 0:
                atr_mean = atr_now / atr_ratio
                atr_mult = 1.20 if sm.get("mode") == "LOW_LIQ" else 1.05
                min_atr_sl = atr_mean * atr_mult
                if sl_dist < min_atr_sl:
                    return True, (
                        f"🛡️ [SL ANTI-BARRIDO] {symbol} ({strategy}): distancia SL ({sl_dist:.5f}) < "
                        f"{atr_mult:.2f}x ATR medio ({min_atr_sl:.5f}). Entrada omitida."
                    )
    except Exception as exc:
        logger.debug(f"isStopLossTooTightBlocked ATR check omitido para {symbol}: {exc}")
    finally:
        if own_session:
            try:
                db.close()
            except Exception:
                pass
    return False, ""


# =============================================================================
# RESUMEN EN VIVO DE MODOS ACTIVOS PARA EL TICKER SUPERIOR (BMV)
# =============================================================================
_regimeScanCache = {"ts": 0.0, "syms": []}


def getActiveGuardModeTickerItems(dbSession=None, idUsuario: Optional[int] = None) -> list:
    """
    Devuelve la lista de modos de protección actualmente ACTIVOS en formato compatible
    con `anunciosService.getVigentesAnuncios()` para mostrarse de forma persistente
    en el ticker superior mientras cada modo permanezca activo.
    """
    import time
    from datetime import datetime
    import pytz

    items = []
    now_cst = datetime.now(pytz.timezone("America/Mexico_City")).replace(tzinfo=None)
    now_str = now_cst.strftime("%Y-%m-%d %H:%M:%S")
    end_day_str = now_cst.strftime("%Y-%m-%d 23:59:59")

    def _mk_item(code_id: int, msg: str, color: str, fin_str: str):
        lbl = "Alto" if color == "#dc2626" else ("Medio" if color == "#ea580c" else "Bajo")
        return {
            "id": code_id,
            "fechaInicio": now_str,
            "fechaFin": fin_str,
            "mensaje": msg[:200],
            "usuario": "RiskGuard",
            "impacto": color,
            "impactoLabel": lbl,
            "pais": "ALL",
            "esAutomatico": True,
            "estiloInverso": True,
        }

    # 1. Módulo 4: Modos Estacionales Automáticos (Rojo en Blackout / Baja Liquidez, Naranja en Verano Lento)
    try:
        bk_active, bk_rsn = isYearEndBlackout()
        if bk_active and bk_rsn:
            items.append(_mk_item(-9000, f"{bk_rsn}.", "#dc2626", end_day_str))
        sm_live = getSeasonalRegimeMode()
        sm_mode = sm_live.get("mode", "NORMAL")
        sm_rsn = str(sm_live.get("reason") or "").strip()
        if sm_mode == "LOW_LIQ" and sm_rsn:
            items.append(_mk_item(-9001, f"{sm_rsn}.", "#dc2626", end_day_str))
        elif sm_mode == "TRANSITION" and sm_rsn:
            items.append(_mk_item(-9001, f"{sm_rsn}.", "#ea580c", end_day_str))
    except Exception:
        pass

    # 1b. Aviso de cierre preventivo de fin de semana o víspera de festivo (2 horas antes)
    try:
        from datetime import timedelta as _td
        from backend.services.holidayService import _loadHolidaysMap
        wd_mx = now_cst.weekday()
        hm_mx = (now_cst.hour, now_cst.minute)
        hol_map = _loadHolidaysMap()
        tomorrow_is_hol_fri = (wd_mx == 3 and (now_cst.date() + _td(days=1)) in hol_map)

        if tomorrow_is_hol_fri:
            if (12, 30) <= hm_mx < (14, 30):
                items.append(_mk_item(
                    -9007,
                    "⏰ Aviso de cierre preventivo por festivo (14:30 CDMX): en menos de 2 horas se cerrarán posiciones intradía y agresivas antes del puente.",
                    "#dc2626",
                    end_day_str,
                ))
            elif (14, 30) <= hm_mx < (18, 0):
                items.append(_mk_item(
                    -9007,
                    "🔒 Cierre preventivo por festivo activo: posiciones intradía y agresivas cerradas y nuevas entradas en pausa por día inhábil.",
                    "#dc2626",
                    end_day_str,
                ))
        elif wd_mx == 4 and now_cst.date() not in hol_map:
            if (13, 30) <= hm_mx < (15, 30):
                items.append(_mk_item(
                    -9007,
                    "⏰ Aviso de cierre de fin de semana (15:30 CDMX): en menos de 2 horas se cerrarán posiciones intradía y agresivas para evitar gaps.",
                    "#dc2626",
                    end_day_str,
                ))
            elif (15, 30) <= hm_mx < (18, 0):
                items.append(_mk_item(
                    -9007,
                    "🔒 Cierre de fin de semana activo: posiciones intradía y agresivas cerradas hasta la apertura del domingo.",
                    "#dc2626",
                    end_day_str,
                ))
    except Exception:
        pass

    # 2. Módulo 2: Modo Horarios Muertos y Fin de Semana (Naranja)
    try:
        tz_ny = pytz.timezone("America/New_York")
        dt_ny = datetime.now(tz_ny)
        wd, hr = dt_ny.weekday(), dt_ny.hour
        if wd == 5 or (wd == 6 and hr < 17):
            items.append(_mk_item(
                -9008,
                "🔒 Operación bloqueada por fin de semana: Forex, metales e índices en pausa hasta la apertura del domingo (17:00 NY).",
                "#ea580c",
                end_day_str,
            ))
        if wd in (5, 6):
            items.append(_mk_item(
                -9002,
                "🕒 Fin de semana en criptomonedas: entradas intradía en Bitcoin y Ethereum pausadas hasta el lunes por baja liquidez.",
                "#ea580c",
                end_day_str,
            ))
        _sm_tk = getSeasonalRegimeMode(now_ny=dt_ny)
        _lon_tk = int(_sm_tk.get("london_open_ny_hour", 2))
        if (wd == 6 and hr >= 17) or (wd == 0 and hr < _lon_tk):
            items.append(_mk_item(
                -9003,
                f"🕒 Apertura de semana con poca liquidez: nuevas entradas en pausa hasta las {_lon_tk:02d}:00 NY.",
                "#ea580c",
                end_day_str,
            ))
        elif wd < 5 and (hr >= 17 or hr < _lon_tk):
            items.append(_mk_item(
                -9004,
                f"🕒 Horario asiático: activos de Europa y América en pausa hasta las {_lon_tk:02d}:00 NY (siguen activos pares de Asia y cripto).",
                "#ea580c",
                end_day_str,
            ))
    except Exception:
        pass

    own_session = False
    db = dbSession
    if db is None:
        try:
            from backend.database.models import SessionLocal
        except Exception:
            from database.models import SessionLocal
        db = SessionLocal()
        own_session = True

    try:
        # 3. Daily Loss Limit activo por cuenta (Rojo — restringido a las cuentas del usuario firmado)
        if idUsuario is not None and int(idUsuario) > 0:
            try:
                accs = db.execute(text("""
                    SELECT c.idCuenta, c.Nombre
                    FROM cuenta c
                    JOIN usuarioCuenta uc ON uc.idCuenta = c.idCuenta
                    WHERE uc.idUsuario = :uid
                      AND uc.activo = 1
                      AND c.Activo = 1
                      AND COALESCE(c.Concentradora, 0) = 0
                      AND c.idCuenta > 1
                    ORDER BY c.idCuenta
                """), {"uid": int(idUsuario)}).fetchall()
                dl_accs = []
                for cid, cname in accs:
                    blk, _ = isDailyLossLimitBlocked(int(cid), dbSession=db)
                    if blk:
                        dl_accs.append(str(cname))
                if dl_accs:
                    items.append(_mk_item(
                        -9005,
                        f"🛑 Protección diaria activa hasta medianoche en {', '.join(dl_accs)}: nuevas entradas pausadas por límite de pérdida del día.",
                        "#dc2626",
                        end_day_str,
                    ))
            except Exception:
                pass

        # 4. Módulo 3: Cooldown por racha perdedora hoy (Naranja — restringido a las cuentas del usuario firmado)
        if idUsuario is not None and int(idUsuario) > 0:
            try:
                cd_rows = db.execute(text("""
                    SELECT t.idCuenta, c.Nombre, t.strategy, t.symbol, t.pnl
                    FROM trades t
                    JOIN cuenta c ON c.idCuenta = t.idCuenta
                    JOIN usuarioCuenta uc ON uc.idCuenta = c.idCuenta
                    WHERE uc.idUsuario = :uid
                      AND uc.activo = 1
                      AND t.status = 'CLOSED'
                      AND DATE(t.closeTime) = CURDATE()
                      AND c.Activo = 1 AND COALESCE(c.Concentradora, 0) = 0
                      AND UPPER(COALESCE(t.strategy, '')) NOT IN ('RATIO', 'RATIOS', 'CONCILIACION', 'DEPÓSITO', 'RETIRO', 'DEPOSITO')
                    ORDER BY t.idCuenta, t.strategy, t.symbol, t.closeTime DESC, t.idTrade DESC
                """), {"uid": int(idUsuario)}).fetchall()
                grouped = {}
                for cid, cname, st, sym, pnl in cd_rows:
                    key = (str(cname), str(st).upper(), str(sym).upper())
                    grouped.setdefault(key, []).append(float(pnl or 0.0))
                in_cd = []
                for (cname, st, sym), pnls in grouped.items():
                    if len(pnls) >= MAX_CONSECUTIVE_DAILY_LOSSES and all(p < 0.0 for p in pnls[:MAX_CONSECUTIVE_DAILY_LOSSES]):
                        in_cd.append(f"{cname} ({st} {sym})")
                if in_cd:
                    shown = ", ".join(in_cd[:3]) + (f" y {len(in_cd)-3} más" if len(in_cd) > 3 else "")
                    items.append(_mk_item(
                        -9006,
                        f"🧊 Pausa preventiva hasta medianoche por 2 pérdidas seguidas hoy en: {shown}.",
                        "#ea580c",
                        end_day_str,
                    ))
            except Exception:
                pass

        # 5. Módulo 1: Régimen de Mercado (Rango Muerto / Sin Liquidez) con caché 120s (Naranja)
        try:
            now_t = time.time()
            if now_t - float(_regimeScanCache.get("ts") or 0.0) > 120.0:
                active_syms = [
                    str(r[0]).strip()
                    for r in db.execute(text("""
                        SELECT DISTINCT symbol FROM (
                            SELECT symbol FROM userSPEEDBOT WHERE operar = 1 AND COALESCE(borrado,0)=0
                            UNION SELECT symbol FROM userVWAP WHERE operar = 1 AND COALESCE(borrado,0)=0
                            UNION SELECT symbol FROM userPATRON4H WHERE operar = 1 AND COALESCE(borrado,0)=0
                            UNION SELECT symbol FROM userCART WHERE operar = 1 AND COALESCE(borrado,0)=0
                            UNION SELECT symbol FROM userBREAKOUT WHERE operar = 1 AND COALESCE(borrado,0)=0
                        ) u LIMIT 25
                    """)).fetchall()
                ]
                dead_syms = []
                for sym in active_syms:
                    blk_r, _ = isMarketRegimeBlocked(sym, timeframe="15min", strategy="SPEEDBOT", dbSession=db)
                    if blk_r:
                        dead_syms.append(sym)
                _regimeScanCache["ts"] = now_t
                _regimeScanCache["syms"] = dead_syms

            dead_list = _regimeScanCache.get("syms") or []
            if dead_list:
                shown_r = ", ".join(dead_list[:5]) + (f" y {len(dead_list)-5} más" if len(dead_list) > 5 else "")
                items.append(_mk_item(
                    -9009,
                    f"📉 Mercado sin tendencia clara o con bajo volumen en {shown_r}: entradas en pausa hasta que regrese la liquidez.",
                    "#ea580c",
                    end_day_str,
                ))
        except Exception:
            pass
    finally:
        if own_session:
            try:
                db.close()
            except Exception:
                pass

    return items



