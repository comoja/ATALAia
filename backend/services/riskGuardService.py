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
