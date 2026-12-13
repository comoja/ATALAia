"""
Motor compartido de ejecución y gestión en vivo para estrategias de activo único en ATALA.ia
(Reutilizado por Patron4h, SpeedBot y futuras estrategias para evitar duplicación de código).
"""
from __future__ import annotations

import fcntl
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional

import pytz
from sqlalchemy import text

from backend.core.market_hours import is_market_open_at
from backend.database.models import SessionLocal
from backend.services.microSniper import isDividendShortRestricted
from backend.services.trade_executor import (
    calculate_margin,
    check_account_margin_health,
    execute_single_asset_close,
    execute_single_asset_entry,
)

CDMX_TZ = pytz.timezone("America/Mexico_City")
_failed_cooldown: Dict[tuple, float] = {}


def is_friday_close_window(timeframe: str, always_close_friday: bool = False) -> bool:
    """
    Regla institucional de cierre de viernes (15:30 CDMX):
      - always_close_friday=True (SPEEDBOT, BREAKOUT, etc.): siempre cierra viernes >= 15:30 CDMX.
      - always_close_friday=False (Híbrido: PATRON4H, VWAP, etc.): mantiene 1h/4h/1d abiertas; cierra intradía <= 30m.
    """
    now_mx = datetime.now(CDMX_TZ)
    if now_mx.weekday() != 4:
        return False
    if (now_mx.hour, now_mx.minute) < (15, 30):
        return False
    if always_close_friday:
        return True
    tf = str(timeframe or "15min").strip().lower()
    return tf in ("1min", "5min", "15min", "30min", "1m", "5m", "15m", "30m")


def get_broker_live_price(db, idCuenta: int, symbol: str, fallback_px: float) -> float:
    try:
        from backend.api.routes import get_forex_live_price
        px = get_forex_live_price(symbol, idCuenta, db)
        if px is not None and float(px) > 0:
            return float(px)
    except Exception:
        pass
    return float(fallback_px)


def reconcile_broker_closed_trades(db, idCuenta: int, strategy_name: str, logger: logging.Logger) -> None:
    """Sincroniza posiciones cerradas por SL/TP directamente en FOREX.com."""
    try:
        open_rows = db.execute(text("""
            SELECT idTrade, symbol, direction, size, entryPrice, ticketId
            FROM trades
            WHERE idCuenta = :idc AND UPPER(strategy) LIKE :pat AND status = 'OPEN'
              AND ticketId IS NOT NULL AND ticketId != ''
        """), {"idc": idCuenta, "pat": f"%{strategy_name.upper()}%"}).mappings().fetchall()
        if not open_rows:
            return

        from backend.api.routes import _get_account_forex_config
        import requests
        cfg = _get_account_forex_config(idCuenta, db)
        if not cfg or not cfg.get("username") or not cfg.get("password"):
            return

        r = requests.post(
            f"{cfg['api_url']}/session",
            json={"UserName": cfg["username"], "Password": cfg["password"], "AppKey": cfg["app_key"], "AppVersion": "1"},
            timeout=10,
        )
        tok = (r.json() or {}).get("Session") if r.status_code == 200 else None
        if not tok:
            return
        headers = {"UserName": cfg["username"], "Session": tok, "Content-Type": "application/json"}
        try:
            acc = requests.get(f"{cfg['api_url']}/useraccount/ClientAndTradingAccount", headers=headers, timeout=10).json()
            tas = acc.get("TradingAccounts") or []
            if not tas:
                return
            ta_id = tas[0].get("TradingAccountId")
            pos = requests.get(f"{cfg['api_url']}/order/openpositions?TradingAccountId={ta_id}", headers=headers, timeout=10).json()
            live_ids = {str(p.get("OrderId")) for p in (pos.get("OpenPositions") or [])}
            for tr in open_rows:
                tid = str(tr["ticketId"]).strip()
                if tid and tid not in live_ids:
                    db.execute(text("""
                        UPDATE trades SET status = 'CLOSED', closeTime = NOW(), exitReason = 'BROKER_SL_TP'
                        WHERE idTrade = :idt AND status = 'OPEN'
                    """), {"idt": tr["idTrade"]})
                    db.commit()
                    logger.info(f"🔄 [{strategy_name}] Conciliado cierre externo en broker: trade #{tr['idTrade']} ({tr['symbol']})")
        finally:
            requests.post(f"{cfg['api_url']}/session/deleteSession?userName={cfg['username']}&session={tok}", headers=headers, timeout=6)
    except Exception as e:
        logger.debug(f"[{strategy_name}] Reconcile skip acc #{idCuenta}: {e}")


def manage_open_trade_live(
    db,
    idCuenta: int,
    strategy_name: str,
    symbol: str,
    open_trade: Dict[str, Any],
    fallback_px: float,
    trailing_ref: Optional[float],
    usar_be: bool,
    usar_tsl: bool,
    always_close_friday: bool,
    timeframe: str,
    logger: logging.Logger,
) -> bool:
    """
    Monitorea una operación abierta con precio vivo FOREX.com, BreakEven 50%, Trailing SL y cierre de viernes.
    Retorna True si cerró la posición.
    """
    id_trade = int(open_trade["idTrade"])
    direction = str(open_trade.get("direction") or "LARGO").upper()
    is_long = ("LARG" in direction or "BUY" in direction or "COMPRA" in direction)
    ep = float(open_trade.get("entryPrice") or 0.0)
    sl = float(open_trade.get("stopLoss") or 0.0)
    tp = float(open_trade.get("takeProfit") or 0.0)
    is_be = bool(open_trade.get("isBreakEven"))

    cur_px = get_broker_live_price(db, idCuenta, symbol, fallback_px)
    if cur_px <= 0:
        return False

    # 1. Cierre de viernes
    if is_friday_close_window(timeframe, always_close_friday=always_close_friday):
        logger.info(f"🗓️ [{strategy_name}] Cierre de viernes #{idCuenta} {symbol} @ {cur_px:.5f}")
        execute_single_asset_close(db, idCuenta, id_trade, cur_px, reason="FRIDAY_CLOSE")
        return True

    # 2. Break-Even al 50% de recorrido hacia TP
    if usar_be and not is_be and ep > 0 and tp > 0:
        if is_long and cur_px >= ep + (tp - ep) * 0.50:
            new_sl = max(sl, ep)
            db.execute(text("UPDATE trades SET stopLoss = :sl, isBreakEven = 1 WHERE idTrade = :idt"), {"sl": new_sl, "idt": id_trade})
            db.commit()
            sl = new_sl
            is_be = True
        elif (not is_long) and cur_px <= ep - (ep - tp) * 0.50:
            new_sl = min(sl, ep) if sl > 0 else ep
            db.execute(text("UPDATE trades SET stopLoss = :sl, isBreakEven = 1 WHERE idTrade = :idt"), {"sl": new_sl, "idt": id_trade})
            db.commit()
            sl = new_sl
            is_be = True

    # 3. Trailing SL estructural
    if usar_tsl and trailing_ref is not None and (is_be or not usar_be):
        if is_long and trailing_ref > sl and (tp <= 0 or trailing_ref < tp):
            db.execute(text("UPDATE trades SET stopLoss = :sl WHERE idTrade = :idt"), {"sl": float(trailing_ref), "idt": id_trade})
            db.commit()
            sl = float(trailing_ref)
        elif (not is_long) and (sl <= 0 or trailing_ref < sl) and (tp <= 0 or trailing_ref > tp):
            db.execute(text("UPDATE trades SET stopLoss = :sl WHERE idTrade = :idt"), {"sl": float(trailing_ref), "idt": id_trade})
            db.commit()
            sl = float(trailing_ref)

    # 4. Monitoreo de SL / TP
    hit_reason = None
    if is_long:
        if sl > 0 and cur_px <= sl:
            hit_reason = "BREAKEVEN" if (is_be and abs(sl - ep) < 1e-6) else "STOP_LOSS"
        elif tp > 0 and cur_px >= tp:
            hit_reason = "TAKE_PROFIT"
    else:
        if sl > 0 and cur_px >= sl:
            hit_reason = "BREAKEVEN" if (is_be and abs(sl - ep) < 1e-6) else "STOP_LOSS"
        elif tp > 0 and cur_px <= tp:
            hit_reason = "TAKE_PROFIT"

    if hit_reason:
        logger.info(f"🎯 [{strategy_name}] {hit_reason} en #{idCuenta} {symbol} @ {cur_px:.5f} (SL={sl:.5f}, TP={tp:.5f})")
        execute_single_asset_close(db, idCuenta, id_trade, cur_px, reason=hit_reason)
        return True
    return False


def open_single_asset_trade_with_margin(
    db,
    idCuenta: int,
    strategy_name: str,
    symbol: str,
    direction: str,
    timeframe: str,
    entry_px: float,
    sl_px: float,
    tp_px: float,
    mult_riesgo: float,
    logger: logging.Logger,
) -> bool:
    """Abre una orden de activo único validando margen, horarios, dividendos y cooldown."""
    ck = (strategy_name, idCuenta, symbol)
    if _failed_cooldown.get(ck, 0.0) > time.time():
        return False

    now_str = datetime.now(CDMX_TZ).strftime("%Y-%m-%d %H:%M")
    if not is_market_open_at(symbol, now_str):
        return False

    if direction.upper() == "CORTO":
        is_div, _ = isDividendShortRestricted(db, symbol)
        if is_div:
            return False

    acc = db.execute(text("""
        SELECT Capital, COALESCE(indicadorMargen, 300.0) AS mm,
               COALESCE(riesgoPorOperacion, 3.0) AS inv
        FROM cuenta WHERE idCuenta = :idc AND Activo = 1
    """), {"idc": idCuenta}).mappings().first()
    if not acc or float(acc["Capital"] or 0.0) <= 0.0:
        return False

    capital = float(acc["Capital"])
    min_margin_req = float(acc["mm"] or 300.0)
    inv_pct = float(acc["inv"] or 3.0)
    margen_pct = 3.33

    health = check_account_margin_health(db, idCuenta, strategy=strategy_name)
    if not health.get("can_open", False):
        return False
    equity = float(health.get("equity", capital) or capital)
    avail_eq = float(health.get("available_equity", 0.0) or 0.0)
    tot_margin = float(health.get("total_margin", 0.0) or 0.0)
    bucket_cap = float(health.get("bucket_capital", equity) or equity)
    sizing_base = min(equity, bucket_cap) if bucket_cap > 0 else equity

    sym_row = db.execute(text("""
        SELECT COALESCE(loteMinimo, 0.01) AS lm FROM symbols
        WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', '')) LIMIT 1
    """), {"sym": symbol}).mappings().first()
    min_lots = float(sym_row["lm"]) if (sym_row and sym_row["lm"] and float(sym_row["lm"]) > 0) else 0.01

    min_m1 = calculate_margin(symbol, min_lots, entry_px, margen_pct, db)
    if min_m1 <= 0:
        return False

    alloc = max(0.01, (inv_pct / 100.0) * float(mult_riesgo or 1.0))
    budget = sizing_base * alloc
    mult = max(1, int(budget // min_m1)) if budget >= min_m1 else 1
    m_used = round(mult * min_m1, 2)
    proj_m = tot_margin + m_used
    proj_ind = (equity / proj_m * 100.0) if (proj_m > 0 and equity > 0) else 0.0

    if (m_used > avail_eq) or (proj_ind < min_margin_req):
        mult = 1
        m_used = round(min_m1, 2)
        proj_m = tot_margin + m_used
        proj_ind = (equity / proj_m * 100.0) if (proj_m > 0 and equity > 0) else 0.0
    if (m_used > avail_eq) or (proj_ind < min_margin_req):
        return False

    units = round(mult * min_lots, 4)
    if units <= 0:
        return False

    logger.info(
        f"⚡ [{strategy_name}] DISPARO {direction} {symbol} ({timeframe}) | Px={entry_px:.5f} "
        f"| SL={sl_px:.5f} | TP={tp_px:.5f} | Units={units:g} | Cuenta #{idCuenta}"
    )
    res = execute_single_asset_entry(
        dbSession=db,
        idCuenta=idCuenta,
        strategy=strategy_name,
        setup=symbol,
        symbol=symbol,
        direction=direction,
        timeframe=timeframe,
        size=units,
        price=entry_px,
        sl=sl_px,
        tp=tp_px,
        margenPct=margen_pct,
        comment=f"{strategy_name} {direction} ({timeframe})",
        signalType=strategy_name,
        candleDt=datetime.now(),
    )
    if not res.get("success"):
        _failed_cooldown[ck] = time.time() + 120.0
        logger.error(f"❌ [{strategy_name}] Error orden Cuenta #{idCuenta} {symbol}: {res.get('error')}")
        return False
    return True


def run_strategy_daemon(
    strategy_name: str,
    table_name: str,
    evaluate_account_fn: Callable[[int], None],
    lock_path: str,
    logger: logging.Logger,
    poll_seconds: int = 20,
) -> None:
    """Bucle singleton compartido para microservicios de estrategias."""
    lock_file = open(lock_path, "w")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except IOError:
        logger.warning(f"⚠️ Otra instancia de {strategy_name} ya está corriendo ({lock_path}). Saliendo.")
        sys.exit(0)

    logger.info("=" * 58)
    logger.info(f"🚀 Iniciando Microservicio {strategy_name} (table={table_name})")
    logger.info("=" * 58)

    while True:
        try:
            db = SessionLocal()
            try:
                accs = [
                    int(r[0])
                    for r in db.execute(text(f"""
                        SELECT DISTINCT u.idCuenta
                        FROM `{table_name}` u
                        JOIN cuenta c ON u.idCuenta = c.idCuenta
                        WHERE (u.borrado = 0 OR u.borrado IS NULL) AND c.Activo = 1
                          AND (u.operar = 1 OR EXISTS (
                              SELECT 1 FROM trades t
                              WHERE t.idCuenta = u.idCuenta AND UPPER(t.strategy) LIKE :pat AND t.status = 'OPEN'
                          ))
                    """), {"pat": f"%{strategy_name.upper()}%"}).fetchall()
                ]
            finally:
                db.close()

            for id_c in accs:
                try:
                    evaluate_account_fn(id_c)
                except Exception as ex:
                    logger.error(f"❌ [{strategy_name}] Error cuenta #{id_c}: {ex}")
        except Exception as e:
            logger.error(f"❌ [{strategy_name}] Error ciclo principal: {e}")

        time.sleep(poll_seconds)
