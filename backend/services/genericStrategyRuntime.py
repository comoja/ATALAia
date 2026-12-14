"""
Motor compartido de ejecución y gestión en vivo para estrategias de activo único en ATALA.ia
(Reutilizado por Patron4h, SpeedBot y futuras estrategias para evitar duplicación de código).
"""
from __future__ import annotations

import fcntl
import logging
import os
import re
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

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


_FOREX_RECONCILE_CACHE: Dict[int, Tuple[float, Set[str]]] = {}
_EXCENT_RECONCILE_CACHE: Dict[int, Tuple[float, Set[str]]] = {}
_PLA_KILL_CACHE: Dict[Tuple[int, str], float] = {}
_FOREX_RECONCILE_LOCK = threading.Lock()

_STRATEGY_USER_TABLE_MAP: Dict[str, Tuple[str, str, str]] = {
    "RATIO": ("user_ratios", "RATIO", "UPPER(strategy) LIKE '%RATIO%'"),
    "RATIOS": ("user_ratios", "RATIO", "UPPER(strategy) LIKE '%RATIO%'"),
    "RIDER": ("userCART", "RIDER", "(UPPER(strategy) LIKE '%RIDER%' OR UPPER(strategy) LIKE '%CART%')"),
    "CART": ("userCART", "RIDER", "(UPPER(strategy) LIKE '%RIDER%' OR UPPER(strategy) LIKE '%CART%')"),
    "SNIPER": ("userSNIPER", "SNIPER", "UPPER(strategy) LIKE '%SNIPER%'"),
    "BREAKOUT": ("userBREAKOUT", "BREAKOUT", "UPPER(strategy) LIKE '%BREAKOUT%'"),
    "SILVERBULLET": ("userSILVERBULLET", "SILVERBULLET", "(UPPER(strategy) LIKE '%SILVER%' OR UPPER(strategy) LIKE '%BULLET%')"),
    "QTREND": ("userQTREND", "QTREND", "UPPER(strategy) LIKE '%QTREND%'"),
    "ICHIMOKU": ("userICHIMOKU", "ICHIMOKU", "UPPER(strategy) LIKE '%ICHIMOKU%'"),
    "VWAP": ("userVWAP", "VWAP", "UPPER(strategy) LIKE '%VWAP%'"),
    "PATRON4H": ("userPATRON4H", "PATRON4H", "UPPER(strategy) LIKE '%PATRON4H%'"),
    "SPEEDBOT": ("userSPEEDBOT", "SPEEDBOT", "UPPER(strategy) LIKE '%SPEEDBOT%'"),
}


def is_pla_red_alert(
    net_profit: float,
    pla_pct: float,
    closed_trades: int,
    open_trades: int,
    win_rate: float,
) -> bool:
    """
    Replica exacta de DashboardBean.UserRatioDto.isPlaAlert() (cápsula %PLA rojo intenso):
      - Pérdida semanal (net_profit < 0 y pla_pct < 0) y al menos uno de:
        1) >= 10 ops cerradas (o >= 12 totales) con WR <= 25%
        2) >= 8 ops cerradas con %PLA <= -50%
        3) >= 5 ops cerradas con WR = 0% y %PLA <= -100%
    """
    if net_profit >= 0.0 or pla_pct >= 0.0:
        return False
    total_ops = int(closed_trades) + int(open_trades)
    low_wr_high_sample = (closed_trades >= 10 or total_ops >= 12) and win_rate <= 25.0
    severe_weekly_loss = (closed_trades >= 8) and pla_pct <= -50.0
    zero_wr_heavy_loss = (closed_trades >= 5) and win_rate <= 0.01 and pla_pct <= -100.0
    return low_wr_high_sample or severe_weekly_loss or zero_wr_heavy_loss


def enforce_pla_alert_auto_disable(
    db,
    idCuenta: int,
    strategy_name: str,
    logger: logging.Logger,
    force: bool = False,
) -> int:
    """
    Desactiva automáticamente (operar = 0) cualquier emisora/ratio activo cuya cápsula %PLA semanal
    (Dom 00:00 -> hoy) haya entrado en alerta rojo intenso (`is_pla_red_alert`).
    No cierra posiciones abiertas en curso; únicamente evita nuevas entradas.
    """
    s_key = str(strategy_name or "").strip().upper().replace(" ", "").replace("_", "")
    spec = _STRATEGY_USER_TABLE_MAP.get(s_key)
    if not spec or not idCuenta:
        return 0
    tbl, label, strat_sql = spec
    cache_k = (int(idCuenta), label)
    now_ts = time.time()
    if not force:
        with _FOREX_RECONCILE_LOCK:
            last_ts = _PLA_KILL_CACHE.get(cache_k, 0.0)
            if (now_ts - last_ts) < 60.0:
                return 0
            _PLA_KILL_CACHE[cache_k] = now_ts

    disabled = 0
    try:
        now_dt = datetime.now()
        days_since_sun = (now_dt.weekday() + 1) % 7
        week_start = (now_dt - timedelta(days=days_since_sun)).replace(hour=0, minute=0, second=0, microsecond=0)

        if tbl == "user_ratios":
            active_rows = db.execute(text("""
                SELECT id, numerador, denominador FROM user_ratios
                WHERE idCuenta = :idc AND operar = 1 AND (borrado = 0 OR borrado IS NULL)
            """), {"idc": int(idCuenta)}).mappings().fetchall()
        else:
            active_rows = db.execute(text(f"""
                SELECT id, symbol FROM `{tbl}`
                WHERE idCuenta = :idc AND operar = 1 AND (borrado = 0 OR borrado IS NULL)
            """), {"idc": int(idCuenta)}).mappings().fetchall()
        if not active_rows:
            return 0

        # A. Auto-desactivar también emisoras activas sin capital suficiente (uña naranja)
        try:
            from backend.api.routes import check_account_capital_for_symbol
            acc_cap_c: Dict[int, Tuple[float, float]] = {}
            sym_px_c: Dict[str, Tuple[float, float, float]] = {}
            remaining_active = []
            for r in active_rows:
                can_aff = True
                cap_rsn = ""
                sym_lbl = f"{r['numerador']}/{r['denominador']}" if tbl == "user_ratios" else str(r["symbol"] or "")
                if tbl == "user_ratios":
                    _, _, reqA = check_account_capital_for_symbol(db, int(idCuenta), str(r["numerador"] or ""), acc_cap_c, sym_px_c)
                    _, _, reqB = check_account_capital_for_symbol(db, int(idCuenta), str(r["denominador"] or ""), acc_cap_c, sym_px_c)
                    cap_cur = acc_cap_c.get(int(idCuenta), (0.0, 200.0))[0]
                    req_tot = round(reqA + reqB, 2)
                    if req_tot > 0 and cap_cur < req_tot:
                        can_aff = False
                        cap_rsn = f"req ${req_tot:,.2f} > cap ${cap_cur:,.2f}"
                else:
                    can_aff, cap_rsn, _ = check_account_capital_for_symbol(db, int(idCuenta), sym_lbl, acc_cap_c, sym_px_c)
                if not can_aff:
                    res = db.execute(text(f"UPDATE `{tbl}` SET operar = 0 WHERE id = :rid AND operar = 1"), {"rid": int(r["id"])})
                    if res.rowcount == 1:
                        disabled += 1
                        logger.warning(
                            f"🟠 [{label}] AUTO-DESACTIVADA (Uña Naranja / Capital Insuficiente): {sym_lbl} "
                            f"(id={r['id']}, Cuenta #{idCuenta}) | {cap_rsn}"
                        )
                else:
                    remaining_active.append(r)
            active_rows = remaining_active
            if disabled > 0:
                db.commit()
        except Exception as ex_cap:
            logger.debug(f"[{label}] Capital auto-disable skip acc #{idCuenta}: {ex_cap}")

        if not active_rows:
            return disabled

        t_rows = db.execute(text(f"""
            SELECT symbol, setup, status, COALESCE(pnl, 0) AS pnl, COALESCE(margin_used, 0) AS margin_used
            FROM trades
            WHERE idCuenta = :idc
              AND {strat_sql}
              AND (status = 'OPEN' OR COALESCE(closeTime, openTime, candleTime) >= :ws)
        """), {"idc": int(idCuenta), "ws": week_start}).mappings().fetchall()
        if not t_rows:
            return 0

        stats: Dict[str, Dict[str, Any]] = {}
        for tr in t_rows:
            if tbl == "user_ratios":
                k = str(tr["setup"] or "").replace(" Cobertura", "").strip().upper()
            else:
                k = str(tr["symbol"] or tr["setup"] or "").replace("/", "").replace("_", "").upper().strip()
            if not k:
                continue
            st = stats.setdefault(k, {"open": 0, "closed": 0, "wins": 0, "pnl": 0.0, "margin": 0.0})
            p_val = float(tr["pnl"] or 0.0)
            if str(tr["status"] or "").upper() == "OPEN":
                st["open"] += 1
            else:
                st["closed"] += 1
                st["pnl"] += p_val
                if p_val > 0:
                    st["wins"] += 1
            st["margin"] += float(tr["margin_used"] or 0.0)

        for r in active_rows:
            if tbl == "user_ratios":
                k1 = f"{str(r['numerador'] or '').strip()} - {str(r['denominador'] or '').strip()}".upper()
                k2 = f"{str(r['denominador'] or '').strip()} - {str(r['numerador'] or '').strip()}".upper()
                st = stats.get(k1) or stats.get(k2)
                sym_lbl = f"{r['numerador']}/{r['denominador']}"
            else:
                k = str(r["symbol"] or "").replace("/", "").replace("_", "").upper().strip()
                st = stats.get(k)
                sym_lbl = str(r["symbol"] or "")
            if not st:
                continue
            closed_c = st["closed"]
            open_c = st["open"]
            mrg = st["margin"]
            np = round(st["pnl"], 2)
            pla_pct = round((np / mrg) * 100.0, 2) if mrg > 0 else 0.0
            wr = round((st["wins"] / closed_c) * 100.0, 1) if closed_c > 0 else 0.0

            if is_pla_red_alert(np, pla_pct, closed_c, open_c, wr):
                res = db.execute(text(f"UPDATE `{tbl}` SET operar = 0 WHERE id = :rid AND operar = 1"), {"rid": int(r["id"])})
                if res.rowcount == 1:
                    disabled += 1
                    logger.warning(
                        f"🛑 [{label}] AUTO-DESACTIVADA (Alerta %PLA Rojo Intenso): {sym_lbl} "
                        f"(id={r['id']}, Cuenta #{idCuenta}) | Cerradas={closed_c} WR={wr:.0f}% | "
                        f"PnL=${np:,.2f} | %PLA={pla_pct:+.1f}%"
                    )
        if disabled > 0:
            db.commit()
    except Exception as e:
        logger.debug(f"[{label}] PLA auto-disable skip acc #{idCuenta}: {e}")
    return disabled


def _reconcile_excent_closed_trades(
    db,
    idCuenta: int,
    strategy_name: str,
    excent_rows: List[Tuple[Dict[str, Any], str]],
    logger: logging.Logger,
) -> int:
    """Sincroniza posiciones cerradas por SL/TP (o cierre manual) directamente en Excent Capital."""
    if not excent_rows:
        return 0
    reconciled = 0
    try:
        import asyncio
        bc = db.execute(text("""
            SELECT loginUsuario, tokenAcceso
            FROM brokercuenta
            WHERE idCuenta = :idc AND activo = 1
            LIMIT 1
        """), {"idc": int(idCuenta)}).mappings().first()
        if not bc or not bc.get("loginUsuario") or not bc.get("tokenAcceso"):
            return 0

        sistema_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
        if sistema_root not in sys.path:
            sys.path.insert(0, sistema_root)
        from Webhook.services.excent_client import ExcentClient

        now_ts = time.time()
        live_uuids: Optional[Set[str]] = None
        with _FOREX_RECONCILE_LOCK:
            cached = _EXCENT_RECONCILE_CACHE.get(int(idCuenta))
            if cached and (now_ts - cached[0]) < 45.0:
                live_uuids = set(cached[1])

        async def _sync_async():
            nonlocal live_uuids
            ex = ExcentClient(username=bc["loginUsuario"], password=bc["tokenAcceso"])
            ok = await ex.authenticateUser()
            if not ok or not ex.accountUuid:
                return []
            if live_uuids is None:
                open_pos = await ex.getOpenPositions(ex.accountUuid)
                live_uuids = {str(p.get("uuid") or "").strip() for p in (open_pos or []) if p.get("uuid")}
                with _FOREX_RECONCILE_LOCK:
                    _EXCENT_RECONCILE_CACHE[int(idCuenta)] = (time.time(), set(live_uuids))
            missing = [(tr, tid) for (tr, tid) in excent_rows if tid not in live_uuids]
            if not missing:
                return []
            results = []
            for tr, tid in missing:
                closed_res = await ex.fetchClosedPositionResult(tid)
                if closed_res and (closed_res.get("fill_price") is not None or closed_res.get("pnl") is not None):
                    results.append((tr, tid, closed_res))
            return results

        try:
            closed_list = asyncio.run(_sync_async())
        except RuntimeError:
            loop = asyncio.new_event_loop()
            try:
                closed_list = loop.run_until_complete(_sync_async())
            finally:
                loop.close()

        now_cdmx = datetime.now(CDMX_TZ).replace(tzinfo=None)
        for tr, tid, closed_res in (closed_list or []):
            exit_px = float(closed_res.get("fill_price") or tr.get("entryPrice") or 0.0)
            realised_pnl = round(float(closed_res.get("pnl") or 0.0), 2)
            upd = db.execute(text("""
                UPDATE trades
                SET status = 'CLOSED', exitPrice = :epx, pnl = :pnl, closeTime = :ct
                WHERE idTrade = :idt AND status = 'OPEN'
            """), {"epx": exit_px, "pnl": realised_pnl, "ct": now_cdmx, "idt": tr["idTrade"]})
            if upd.rowcount == 1:
                margin_rel = float(tr.get("margin_used") or 0.0)
                delta_cap = round(margin_rel + realised_pnl, 2)
                db.execute(text("""
                    UPDATE cuenta SET Capital = ROUND(COALESCE(Capital, 0) + :delta, 2)
                    WHERE idCuenta = :idc
                """), {"delta": delta_cap, "idc": int(idCuenta)})
                db.commit()
                reconciled += 1
                logger.info(
                    f"🔄 [{strategy_name}] Conciliado cierre externo Excent Capital: "
                    f"trade #{tr['idTrade']} ({tr['symbol']}) exit={exit_px} pnl={realised_pnl:+.2f} "
                    f"margin={margin_rel:.2f} capital_delta={delta_cap:+.2f}"
                )
    except Exception as e:
        logger.debug(f"[{strategy_name}] Excent reconcile skip acc #{idCuenta}: {e}")
    return reconciled


def reconcile_broker_closed_trades(
    db,
    idCuenta: int,
    strategy_name: str,
    logger: logging.Logger,
    strategy_patterns: Optional[List[str]] = None,
) -> int:
    """
    Sincroniza posiciones cerradas por SL/TP (o cierre manual) directamente en FOREX.com.
    - Usa caché por cuenta (45s) para evitar saturar la API del broker.
    - Solo cierra en BD cuando FOREX.com confirma la ejecución de cierre en TradeHistory
      (con exitPrice, RealisedPnl y ExecutedDateTimeUtc reales).
    - Devuelve atómicamente margin_used + RealisedPnl a cuenta.Capital.
    """
    reconciled = 0
    try:
        # Regla institucional de protección: auto-desactivar emisoras cuyo %PLA semanal entró en rojo intenso
        enforce_pla_alert_auto_disable(db, int(idCuenta), strategy_name, logger)
        pats = strategy_patterns or [f"%{strategy_name.upper()}%"]
        like_clauses = " OR ".join([f"UPPER(strategy) LIKE :pat{i}" for i in range(len(pats))])
        params: Dict[str, Any] = {"idc": int(idCuenta)}
        for i, p in enumerate(pats):
            params[f"pat{i}"] = p.upper()

        open_rows = db.execute(text(f"""
            SELECT idTrade, symbol, direction, size, entryPrice, ticketId, margin_used, openTime
            FROM trades
            WHERE idCuenta = :idc
              AND ({like_clauses})
              AND status = 'OPEN'
              AND ticketId IS NOT NULL AND ticketId != ''
        """), params).mappings().fetchall()
        if not open_rows:
            return 0

        now_dt = datetime.now()
        forex_rows = []
        excent_rows = []
        for tr in open_rows:
            tid = str(tr["ticketId"]).strip()
            ot = tr.get("openTime")
            if ot and isinstance(ot, datetime) and (now_dt - ot).total_seconds() < 45:
                continue
            if tid.isdigit():
                forex_rows.append((tr, tid))
            elif "-" in tid and len(tid) >= 32:
                excent_rows.append((dict(tr), tid))

        if excent_rows:
            reconciled += _reconcile_excent_closed_trades(db, int(idCuenta), strategy_name, excent_rows, logger)

        if not forex_rows:
            return reconciled

        from backend.api.routes import _get_account_forex_config
        import requests

        cfg = _get_account_forex_config(int(idCuenta), db)
        if not cfg or not cfg.get("username") or not cfg.get("password"):
            return 0

        now_ts = time.time()
        live_ids: Optional[Set[str]] = None
        with _FOREX_RECONCILE_LOCK:
            cached = _FOREX_RECONCILE_CACHE.get(int(idCuenta))
            if cached and (now_ts - cached[0]) < 45.0:
                live_ids = set(cached[1])

        tok = None
        headers = None
        ta_id = None
        try:
            if live_ids is None:
                r = requests.post(
                    f"{cfg['api_url']}/session",
                    json={
                        "UserName": cfg["username"],
                        "Password": cfg["password"],
                        "AppKey": cfg.get("app_key") or "1",
                        "AppVersion": "1",
                    },
                    timeout=10,
                )
                tok = (r.json() or {}).get("Session") if r.status_code == 200 else None
                if not tok:
                    return 0
                headers = {"UserName": cfg["username"], "Session": tok, "Content-Type": "application/json"}
                acc = requests.get(f"{cfg['api_url']}/useraccount/ClientAndTradingAccount", headers=headers, timeout=10).json()
                tas = acc.get("TradingAccounts") or []
                if not tas:
                    return 0
                ta_id = tas[0].get("TradingAccountId")
                pos_res = requests.get(
                    f"{cfg['api_url']}/order/openpositions?TradingAccountId={ta_id}",
                    headers=headers,
                    timeout=10,
                )
                if pos_res.status_code != 200:
                    return 0
                live_ids = {str(p.get("OrderId")) for p in (pos_res.json().get("OpenPositions") or []) if p.get("OrderId")}
                with _FOREX_RECONCILE_LOCK:
                    _FOREX_RECONCILE_CACHE[int(idCuenta)] = (now_ts, set(live_ids))

            missing = [(tr, tid) for (tr, tid) in forex_rows if tid not in live_ids]
            if not missing:
                return 0

            # Abrir sesión si live_ids vino del caché
            if not tok:
                r = requests.post(
                    f"{cfg['api_url']}/session",
                    json={
                        "UserName": cfg["username"],
                        "Password": cfg["password"],
                        "AppKey": cfg.get("app_key") or "1",
                        "AppVersion": "1",
                    },
                    timeout=10,
                )
                tok = (r.json() or {}).get("Session") if r.status_code == 200 else None
                if not tok:
                    return 0
                headers = {"UserName": cfg["username"], "Session": tok, "Content-Type": "application/json"}
                acc = requests.get(f"{cfg['api_url']}/useraccount/ClientAndTradingAccount", headers=headers, timeout=10).json()
                tas = acc.get("TradingAccounts") or []
                if not tas:
                    return 0
                ta_id = tas[0].get("TradingAccountId")

            th_res = requests.get(
                f"{cfg['api_url']}/order/tradehistory?TradingAccountId={ta_id}&MaxResults=100",
                headers=headers,
                timeout=10,
            )
            history = (th_res.json().get("TradeHistory") or []) if th_res.status_code == 200 else []
            if not history:
                return 0

            for tr, tid in missing:
                tk_int = int(tid)
                close_row = None
                for h in history:
                    oids = h.get("OpeningOrderIds") or []
                    if tk_int in oids and int(h.get("OrderId") or 0) != tk_int:
                        close_row = h
                        break
                if not close_row:
                    continue

                exit_px = float(close_row.get("Price") or 0.0)
                realised_pnl = round(float(close_row.get("RealisedPnl") or 0.0), 2)
                close_dt = now_dt
                raw_exec = str(close_row.get("ExecutedDateTimeUtc") or "")
                m_ms = re.search(r"/Date\((\d+)\)/", raw_exec)
                if m_ms:
                    try:
                        utc_dt = datetime.fromtimestamp(int(m_ms.group(1)) / 1000.0, tz=timezone.utc)
                        close_dt = utc_dt.astimezone(CDMX_TZ).replace(tzinfo=None)
                    except Exception:
                        close_dt = now_dt

                upd = db.execute(text("""
                    UPDATE trades
                    SET status = 'CLOSED', exitPrice = :epx, pnl = :pnl, closeTime = :ct
                    WHERE idTrade = :idt AND status = 'OPEN'
                """), {"epx": exit_px, "pnl": realised_pnl, "ct": close_dt, "idt": tr["idTrade"]})
                if upd.rowcount == 1:
                    margin_rel = float(tr.get("margin_used") or 0.0)
                    delta_cap = round(margin_rel + realised_pnl, 2)
                    db.execute(text("""
                        UPDATE cuenta SET Capital = ROUND(COALESCE(Capital, 0) + :delta, 2)
                        WHERE idCuenta = :idc
                    """), {"delta": delta_cap, "idc": int(idCuenta)})
                    db.commit()
                    reconciled += 1
                    logger.info(
                        f"🔄 [{strategy_name}] Conciliado cierre externo FOREX.com: "
                        f"trade #{tr['idTrade']} ({tr['symbol']}) exit={exit_px} pnl={realised_pnl:+.2f} "
                        f"margin={margin_rel:.2f} capital_delta={delta_cap:+.2f}"
                    )
        finally:
            if tok and headers:
                try:
                    requests.post(
                        f"{cfg['api_url']}/session/deleteSession?userName={cfg['username']}&session={tok}",
                        headers=headers,
                        timeout=6,
                    )
                except Exception:
                    pass
    except Exception as e:
        logger.debug(f"[{strategy_name}] Reconcile skip acc #{idCuenta}: {e}")
    return reconciled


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

    can_open, _m_ind, tot_margin, equity, min_m_req_eff = check_account_margin_health(db, idCuenta, capital)
    if not can_open:
        return False
    min_margin_req = float(min_m_req_eff or min_margin_req)
    avail_eq = max(0.0, float(equity) - float(tot_margin))
    sizing_base = float(equity) if float(equity) > 0 else capital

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
