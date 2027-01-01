import pytz
from fastapi.responses import StreamingResponse
import io
import os
import time
import asyncio
import sys
rutaRaiz = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if rutaRaiz not in sys.path:
    sys.path.insert(0, rutaRaiz)

from fastapi import APIRouter, HTTPException, Depends, Request, Query, Body
from pydantic import BaseModel, Field
from typing import Dict, Any, List, Optional, Union, Tuple
import subprocess
from urllib.parse import unquote
import logging
from middleware.database import dbManager
from middleware.database.dbManager import getStockPricesFromDb
from backend.services.correlation_engine import engine
from backend.services.optimizer_service import optimizer
from backend.services.cruce_ema_engine import cruceEmaEngine
from backend.core.pnl_calculator import calculate_unrealized_pnl, is_usd_denominator


def _calc_target_pnl_usd(symbol: str, direction: str, entry_price: float, target_price: Optional[float], size: float, pip_size: float = 0.0001) -> Optional[float]:
    try:
        ep = float(entry_price or 0.0)
        sz = float(size or 0.0)
        if target_price is None or ep <= 0.0 or sz <= 0.0:
            return None
        tp_v = float(target_price)
        if tp_v <= 0.0:
            return None
        pnl_v, _, _, _ = calculate_unrealized_pnl(
            symbol=symbol,
            direction=direction,
            entry_price=ep,
            current_price=tp_v,
            size=sz,
            pip_size=float(pip_size or 0.0001),
        )
        return round(float(pnl_v), 2)
    except Exception:
        return None
from backend.services.monthlyBalanceService import (
    registrarSaldoCreacionCuenta,
    calcularYActualizarEstadoCuenta,
    generarPdfEstadoCuenta,
    inicializarSaldosHistoricos,
    liquidarComisionesFinDeMes,
    registrarMovimientoCapital,
    obtenerMovimientosCapital
)
from backend.services.conciliacionService import (
    obtenerConciliacionPosiciones,
    conciliarHuerfanaManual,
    corregirHuerfanasAutomatico,
    solicitarCorreccionHuerfana,
)
from fastapi.responses import Response, JSONResponse
from sqlalchemy import text
from sqlalchemy.orm import Session
from backend.database.models import SessionLocal, Symbol, RatioSymbol, Cuenta, SentinelSymbol, UserRatio, UserCart, UserSniper, UserBreakout, UserSilverBullet, UserQTrend, UserIchimoku, UsuarioCuenta, Usuario, Broker, BrokerCuenta
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

router = APIRouter()
logger = logging.getLogger(__name__)

import urllib.request
import json

def get_live_price_from_mt5(symbol: str, direction: Optional[str] = None):
    try:
        clean_sym = symbol.replace("/", "").upper()
        sym_map = {
            'BTCUSD': 'Bitcoin',
            'BTC': 'Bitcoin',
            'BITCOIN': 'Bitcoin',
            'ETHUSD': 'Ethereum',
            'ETH': 'Ethereum',
            'ETHEREUM': 'Ethereum',
            'COFFEE': 'Coffee C',
            'COFFEEC': 'Coffee C',
            'XAGUSD01': 'XAGUSD',
            'XAGUSD': 'XAGUSD',
            'XAUUSD': 'XAUUSD',
            'XBRUSD': 'UK Oil',
            'BRNUSD': 'UK Oil',
            'XTIUSD': 'US Oil',
            'WTIUSD': 'US Oil'
        }
        mt5_sym = sym_map.get(clean_sym, clean_sym)

        # 1. Intentar obtener el Tick en vivo (Bid y Ask exactos al milisegundo)
        try:
            url_tick = "http://127.0.0.1:8005/tick"
            data_tick = json.dumps({"symbol": mt5_sym}).encode("utf-8")
            req_tick = urllib.request.Request(url_tick, data=data_tick, headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req_tick, timeout=1.5) as resp_tick:
                if resp_tick.status == 200:
                    body_tick = json.loads(resp_tick.read().decode())
                    bid = float(body_tick.get("bid", 0.0))
                    ask = float(body_tick.get("ask", 0.0))
                    tick_ts = int(body_tick.get("time") or 0)
                    # Descartar ticks congelados/viejos (>10 min) para evitar saltos artificiales en las gráficas
                    is_fresh_tick = (tick_ts <= 0) or (abs(time.time() - tick_ts) <= 600)
                    if bid > 0 and ask > 0 and is_fresh_tick:
                        d = str(direction or "").upper()
                        if ("CORT" in d) or ("SELL" in d) or ("SHORT" in d) or ("VENTA" in d):
                            # Para cerrar o liquidar un CORTO, el broker cobra al precio ASK (incluye spread)
                            return ask
                        elif ("LARG" in d) or ("BUY" in d) or ("LONG" in d) or ("COMPRA" in d):
                            # Para liquidar un LARGO, el broker liquida al precio BID
                            return bid
                        else:
                            return bid
        except Exception:
            pass

        # 2. Fallback a velas de 1min si el tick directo no respondiera
        url = "http://127.0.0.1:8005/rates"
        data = json.dumps({"symbol": mt5_sym, "interval": "1min", "output_size": 1}).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=2) as response:
            if response.status == 200:
                body = json.loads(response.read().decode())
                rates = body.get("rates", [])
                if rates and len(rates) > 0:
                    rate_ts = int(rates[-1].get("time") or 0)
                    if rate_ts <= 0 or abs(time.time() - rate_ts) <= 600:
                        return float(rates[-1]["close"])
    except Exception as e:
        logger.warning(f"No se pudo obtener el precio en vivo de MT5 para {symbol}: {e}")
    return None

# Dependencia para la base de datos de FastAPI
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# Cache en memoria para posiciones y tokens de Excent Capital + precios en vivo de FOREX.com CIAPI + análisis de gráficas
_excent_positions_cache: Dict[int, Tuple[float, Dict[str, Any]]] = {}
_excent_token_cache: Dict[str, Tuple[float, str]] = {}
_excent_sync_http_client = None
_forex_session_cache: Dict[str, Tuple[float, str]] = {}
_forex_price_cache: Dict[int, Tuple[float, float]] = {}
_forex_market_id_cache: Dict[str, Tuple[float, Optional[int]]] = {}
_account_broker_cache: Dict[int, Tuple[float, Optional[Dict[str, Any]]]] = {}
_compat_meta_cache: Tuple[float, Dict[str, Any]] = (0.0, {})


def _load_compatibility_metadata(db: Session) -> Dict[str, Any]:
    """Carga y cachea (60s) metadata de symbols, symbolstrategyconfig y brokercuenta para validar compatibilidad."""
    global _compat_meta_cache
    now = time.time()
    if _compat_meta_cache[1] and (now - _compat_meta_cache[0] < 60.0):
        return _compat_meta_cache[1]

    sym_meta: Dict[str, Dict[str, Any]] = {}
    try:
        rows = db.execute(text("SELECT symbol, tipo, activoRatio, idForex, Excent FROM symbols")).fetchall()
        for r in rows:
            sym = str(r[0] or "").strip()
            if not sym:
                continue
            info = {
                "symbol": sym,
                "tipo": str(r[1] or "").upper().strip(),
                "activoRatio": int(r[2] or 0),
                "idForex": int(r[3]) if (r[3] is not None and int(r[3]) > 0) else 0,
                "excent": str(r[4] or "").strip(),
            }
            sym_meta[sym.upper()] = info
            sym_meta[sym.replace("/", "").replace("_", "").upper()] = info
    except Exception:
        pass

    ssc_map: Dict[Tuple[str, str], int] = {}
    try:
        rows = db.execute(text("SELECT strategy, symbol, enabled FROM symbolstrategyconfig")).fetchall()
        for r in rows:
            st = str(r[0] or "").strip().upper()
            sy = str(r[1] or "").replace("/", "").replace("_", "").upper().strip()
            ssc_map[(st, sy)] = int(r[2] or 0)
    except Exception:
        pass

    acc_broker: Dict[int, Tuple[int, str]] = {}
    try:
        rows = db.execute(text("""
            SELECT bc.idCuenta, bc.idBroker, b.nombre
            FROM brokercuenta bc
            JOIN broker b ON bc.idBroker = b.idBroker
            WHERE bc.activo = 1
        """)).fetchall()
        for r in rows:
            acc_broker[int(r[0])] = (int(r[1] or 0), str(r[2] or "").strip())
    except Exception:
        pass

    data = {"sym_meta": sym_meta, "ssc_map": ssc_map, "acc_broker": acc_broker}
    _compat_meta_cache = (now, data)
    return data


def check_account_capital_for_symbol(
    db: Session,
    idCuenta: Optional[int],
    symbol: str,
    acc_cache: Optional[Dict[Any, Tuple[float, float]]] = None,
    sym_cache: Optional[Dict[str, Tuple[float, float, float]]] = None,
    strategy: Optional[str] = None,
) -> Tuple[bool, str, float]:
    """
    Valida si el capital asignado a `strategy` (o el capital total de `idCuenta` si `strategy` es None)
    alcanza para operar al menos 1 lote mínimo de `symbol` respetando `cuenta.indicadorMargen`
    (capital_estrategia >= min_margen * indicadorMargen / 100).
    Retorna (can_afford, reason, min_cap_required).
    """
    if not idCuenta or not symbol:
        return True, "", 0.0
    try:
        from backend.services.trade_executor import calculate_margin
        cid = int(idCuenta)
        strat_u = str(strategy or "").strip().upper()
        cache_key = (cid, strat_u) if strat_u else cid
        clean = str(symbol).replace("/", "").replace("_", "").upper().strip()
        if not clean:
            return True, "", 0.0

        # 1. Capital efectivo (asignado a la estrategia si se especifica) e indicadorMargen
        if acc_cache is not None and cache_key in acc_cache:
            cap, ind_m = acc_cache[cache_key]
        else:
            r_acc = db.execute(
                text("SELECT COALESCE(Capital, 0), COALESCE(indicadorMargen, 200.0) FROM cuenta WHERE idCuenta = :idc LIMIT 1"),
                {"idc": cid},
            ).fetchone()
            if not r_acc:
                return True, "", 0.0
            full_cap = float(r_acc[0] or 0.0)
            ind_m = float(r_acc[1] or 200.0)
            if full_cap <= 0.0:
                cap = full_cap
            elif strat_u:
                cap = float(_get_strategy_allocated_capital(db, cid, strat_u, fallback_capital=0.0))
            else:
                cap = full_cap
            if acc_cache is not None:
                acc_cache[cache_key] = (cap, ind_m)

        # 2. min_lots, margen y último precio de la emisora
        if sym_cache is not None and clean in sym_cache:
            min_lots, margen_pct, last_px = sym_cache[clean]
        else:
            r_sym = db.execute(
                text("SELECT min_lots, margen FROM symbols WHERE UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :s LIMIT 1"),
                {"s": clean},
            ).fetchone()
            if not r_sym:
                return True, "", 0.0
            min_lots = float(r_sym[0] or 1.0)
            margen_pct = float(r_sym[1] or 3.33)
            r_px = db.execute(
                text("SELECT close FROM candles WHERE UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :s ORDER BY timestamp DESC LIMIT 1"),
                {"s": clean},
            ).fetchone()
            if not r_px or not r_px[0]:
                r_px = db.execute(
                    text("SELECT closePrice FROM stockprices WHERE UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :s ORDER BY priceDate DESC LIMIT 1"),
                    {"s": clean},
                ).fetchone()
            last_px = float(r_px[0]) if (r_px and r_px[0] and float(r_px[0]) > 0) else 0.0
            if sym_cache is not None:
                sym_cache[clean] = (min_lots, margen_pct, last_px)

        if last_px <= 0:
            return True, "", 0.0

        min_mrg_1 = max(0.01, float(calculate_margin(symbol, min_lots, last_px, margen_pct)))
        min_cap_req = round(min_mrg_1 * (ind_m / 100.0), 2)
        if cap < min_mrg_1 or cap < min_cap_req:
            lbl_cap = f"capital asignado a {strat_u}" if strat_u else "capital actual"
            reason = (
                f"Capital insuficiente para {symbol}: requiere mínimo ${min_cap_req:,.2f} USD "
                f"(margen 1 lote ${min_mrg_1:,.2f} × {ind_m:.0f}%, {lbl_cap} ${cap:,.2f} USD)"
            )
            return False, reason, min_cap_req
        return True, "", min_cap_req
    except Exception:
        return True, "", 0.0


def annotate_strategy_list_compatibility(db: Session, strategy: str, items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Evalúa la compatibilidad de cada fila de Sección 1 con la estrategia y con el bróker de su cuenta,
    inyectando `compatible` (bool) e `incompatibleReason` (str).
    """
    if not items:
        return items

    from backend.services.microBreakoutOptimizer import isEligibleForBreakoutUniverse

    meta = _load_compatibility_metadata(db)
    sym_meta = meta["sym_meta"]
    ssc_map = meta["ssc_map"]
    acc_broker = meta["acc_broker"]
    s = (strategy or "").strip().upper()

    def _get_sym(sym: str) -> Optional[Dict[str, Any]]:
        if not sym:
            return None
        u = sym.strip().upper()
        return sym_meta.get(u) or sym_meta.get(u.replace("/", "").replace("_", ""))

    def _check_broker(sym: str, idCuenta: Optional[int]) -> Optional[str]:
        info = _get_sym(sym)
        if not info:
            return f"{sym} no existe en el catálogo de símbolos"
        if idCuenta and int(idCuenta) in acc_broker:
            bid, bname = acc_broker[int(idCuenta)]
            if bid == 2 and info["idForex"] <= 0:
                return f"{sym} no tiene MarketId en {bname}"
            if bid == 4 and not info["excent"]:
                return f"{sym} no está disponible en {bname}"
        return None

    acc_cap_cache: Dict[int, Tuple[float, float]] = {}
    sym_px_cache: Dict[str, Tuple[float, float, float]] = {}

    for item in items:
        idc = item.get("idCuenta")
        reason = ""
        insuff_cap = False
        insuff_reason = ""
        if s == "RATIO":
            pA = str(item.get("numerador") or "").strip()
            pB = str(item.get("denominador") or "").strip()
            errA = _check_broker(pA, idc)
            errB = _check_broker(pB, idc)
            if errA:
                reason = errA
            elif errB:
                reason = errB
            else:
                mA = _get_sym(pA) or {}
                mB = _get_sym(pB) or {}
                tA = mA.get("tipo", "")
                tB = mB.get("tipo", "")
                forex_types = {"MONEDA", "EXOTIC", "METALES"}
                same_regime = (
                    (tA == "CRYPTO" and tB == "CRYPTO")
                    or (tA in forex_types and tB in forex_types)
                    or (tA == "ACCION" and tB == "ACCION")
                    or (tA == "INDICE" and tB == "INDICE")
                )
                if not same_regime:
                    reason = f"Régimen/horario incompatible ({pA}: {tA} vs {pB}: {tB})"
            if idc:
                okA, _, reqA = check_account_capital_for_symbol(db, idc, pA, acc_cap_cache, sym_px_cache, strategy="RATIOS")
                okB, _, reqB = check_account_capital_for_symbol(db, idc, pB, acc_cap_cache, sym_px_cache, strategy="RATIOS")
                cap_cur = acc_cap_cache.get((int(idc), "RATIOS"), (0.0, 200.0))[0]
                req_tot = round(reqA + reqB, 2)
                if req_tot > 0 and cap_cur < req_tot:
                    insuff_cap = True
                    insuff_reason = f"Capital insuficiente para {pA}/{pB}: requiere mínimo ${req_tot:,.2f} USD (capital asignado a RATIOS ${cap_cur:,.2f} USD)"
        else:
            sym = str(item.get("symbol") or item.get("numerador") or "").strip()
            clean = sym.replace("/", "").replace("_", "").upper()
            err_b = _check_broker(sym, idc)
            if err_b:
                reason = err_b
            elif s == "SNIPER":
                en = ssc_map.get(("SNIPER", clean))
                if en is None or en == 0:
                    reason = f"{sym} no cuenta con modelo ML habilitado para SNIPER"
            elif s in ("BREAKOUT", "SILVERBULLET", "QTREND", "ICHIMOKU"):
                if not isEligibleForBreakoutUniverse(sym):
                    reason = f"{sym} está fuera del universo líquido compatible con {s}"
            elif s in ("RIDER", "CART"):
                # RIDER es compatible con cualquier activo operable en el bróker y presente en symbols
                pass
            if idc and sym:
                can_aff, cap_rsn, _ = check_account_capital_for_symbol(db, idc, sym, acc_cap_cache, sym_px_cache, strategy=s)
                if not can_aff:
                    insuff_cap = True
                    insuff_reason = cap_rsn

        item["compatible"] = (reason == "")
        item["incompatibleReason"] = reason
        item["insufficientCapital"] = insuff_cap
        item["insufficientCapitalReason"] = insuff_reason

        # Evaluar alerta de pérdida semanal en $ contra cuenta.porcentajePerdida (NO aplica a RATIOS: tiene su propio mecanismo)
        loss_usd_alert = False
        loss_usd_limit = 0.0
        pct_perdida_val = 1.5
        if s not in ("RATIO", "RATIOS"):
            try:
                from backend.services.genericStrategyRuntime import (
                    is_pla_red_alert,
                    is_loss_usd_red_alert,
                    _STRATEGY_USER_TABLE_MAP,
                )
                if idc:
                    if not hasattr(annotate_strategy_list_compatibility, "_loss_pct_cache"):
                        annotate_strategy_list_compatibility._loss_pct_cache = {}
                    l_cache = annotate_strategy_list_compatibility._loss_pct_cache
                    now_lc = time.time()
                    cached_lp = l_cache.get(int(idc))
                    if cached_lp and (now_lc - cached_lp[0]) < 30.0:
                        cap_cur_val, pct_perdida_val = cached_lp[1], cached_lp[2]
                    else:
                        lp_row = db.execute(
                            text("SELECT COALESCE(Capital, 0), COALESCE(porcentajePerdida, 1.5) FROM cuenta WHERE idCuenta = :idc LIMIT 1"),
                            {"idc": int(idc)}
                        ).fetchone()
                        cap_cur_val = float(lp_row[0] or 0.0) if lp_row else 0.0
                        pct_perdida_val = float(lp_row[1] if (lp_row and lp_row[1] is not None) else 1.5)
                        l_cache[int(idc)] = (now_lc, cap_cur_val, pct_perdida_val)
                    cl_chk = int(item.get("closedTrades") or 0)
                    closed_pnl_chk = round(float(item.get("netProfit") or 0.0) - float(item.get("openPnl") or 0.0), 2) if cl_chk > 0 else 0.0
                    loss_usd_alert, loss_usd_limit = is_loss_usd_red_alert(closed_pnl_chk, cap_cur_val, pct_perdida_val)
            except Exception:
                pass

        item["lossUsdAlert"] = loss_usd_alert
        item["lossUsdLimit"] = loss_usd_limit
        item["porcentajePerdida"] = pct_perdida_val

        # Auto-desactivar (operar = 0):
        # - Uña roja (emisora/par incompatible): aplica a TODAS las estrategias (incluyendo RATIOS)
        # - Uña naranja (capital insuficiente), pérdida $ rojo intenso y alerta %PLA rojo intenso: solo estrategias distintas a RATIOS
        if item.get("operar") and item.get("id"):
            try:
                from backend.services.genericStrategyRuntime import is_pla_red_alert, _STRATEGY_USER_TABLE_MAP
                spec = _STRATEGY_USER_TABLE_MAP.get(s)
                if spec:
                    tbl_name = spec[0]
                    auto_off_reason = ""
                    if not item.get("compatible", True):
                        auto_off_reason = f"Uña Roja (Emisora Incompatible): {reason}"
                    elif s not in ("RATIO", "RATIOS"):
                        if insuff_cap:
                            auto_off_reason = f"Uña Naranja (Capital Insuficiente): {insuff_reason}"
                        elif loss_usd_alert:
                            closed_np_v = round(float(item.get("netProfit") or 0.0) - float(item.get("openPnl") or 0.0), 2)
                            auto_off_reason = f"Pérdida $ Cerrada Rojo Intenso (PnL Cerrado=${closed_np_v:,.2f} <= -${loss_usd_limit:,.2f} [{pct_perdida_val:.2f}%])"
                        else:
                            cl_v = int(item.get("closedTrades") or 0)
                            if cl_v > 0:
                                closed_np_v = round(float(item.get("netProfit") or 0.0) - float(item.get("openPnl") or 0.0), 2)
                                mrg_v = float(item.get("totalWeekMargin") or 0.0)
                                closed_pct_v = round((closed_np_v / mrg_v) * 100.0, 2) if mrg_v > 0 else 0.0
                                op_v = int(item.get("openTrades") or 0)
                                wr_v = float(item.get("winRate") or 0.0)
                                if is_pla_red_alert(closed_np_v, closed_pct_v, cl_v, op_v, wr_v):
                                    auto_off_reason = f"Alerta %PLA Cerrado Rojo Intenso (WR={wr_v:.0f}% PnL Cerrado=${closed_np_v:,.2f} %PLA={closed_pct_v:+.1f}%)"
                    if auto_off_reason:
                        db.execute(text(f"UPDATE `{tbl_name}` SET operar = 0 WHERE id = :rid AND operar = 1"), {"rid": int(item["id"])})
                        db.commit()
                        item["operar"] = False
                        logger.warning(
                            f"🛑 [{s}] AUTO-DESACTIVADA ({auto_off_reason}): "
                            f"{item.get('symbol') or item.get('numerador')} (id={item['id']}, Cuenta #{idc})"
                        )
            except Exception:
                pass

    # Calcular priorityRank interno (para microservicios) y ordenar la Sección 1 por $, %PLA y emisora
    try:
        from backend.services.genericStrategyRuntime import sort_configs_by_entry_priority
        first_idc = next((int(it["idCuenta"]) for it in items if it.get("idCuenta")), 0)
        if first_idc > 0 and len(items) > 1:
            prio_items = sort_configs_by_entry_priority(db, first_idc, s, list(items))
            for idx, it in enumerate(prio_items, start=1):
                it["priorityRank"] = idx
        else:
            for idx, it in enumerate(items, start=1):
                it["priorityRank"] = idx
    except Exception:
        pass
    try:
        items.sort(
            key=lambda it: (
                -(float(it.get("netProfit") or 0.0) if it.get("hasWeeklyActivity") else 0.0),
                -(float(it.get("pnlPct") or 0.0) if it.get("hasWeeklyActivity") else 0.0),
                str(it.get("symbol") or it.get("numerador") or "").strip().lower(),
                str(it.get("denominador") or "").strip().lower(),
            )
        )
    except Exception:
        pass

    return items

# Caché en memoria (TTL corto) para backtests/análisis pesados de CART, SNIPER y BREAKOUT
# Evita recalcular 90-180 días de velas en cada p:poll de 10s; en cache hit solo inyecta tick vivo y trades activos.
_analysis_cache: Dict[Tuple, Tuple[float, Dict[str, Any]]] = {}
_ANALYSIS_CACHE_MAX_ENTRIES = 64


def _get_excent_sync_client():
    global _excent_sync_http_client
    import httpx
    if _excent_sync_http_client is None or _excent_sync_http_client.is_closed:
        _excent_sync_http_client = httpx.Client(
            timeout=5.0,
            follow_redirects=True,
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10)
        )
    return _excent_sync_http_client


def _invalidate_analysis_cache(prefix: Optional[str] = None) -> None:
    if prefix is None:
        _analysis_cache.clear()
        return
    for k in [k for k in list(_analysis_cache.keys()) if k and k[0] == prefix]:
        _analysis_cache.pop(k, None)


def _store_analysis_cache(key: Tuple, value: Dict[str, Any]) -> None:
    if len(_analysis_cache) >= _ANALYSIS_CACHE_MAX_ENTRIES:
        oldest_key = min(_analysis_cache.items(), key=lambda kv: kv[1][0])[0]
        _analysis_cache.pop(oldest_key, None)
    _analysis_cache[key] = (time.time(), value)


def _patch_last_candle_with_live_tick(history_list: list, symbol: str) -> Optional[float]:
    """
    Devuelve una copia superficial de la última vela actualizada con el precio en vivo de MT5
    sin mutar el array cacheado ni recalcular el historial completo.
    """
    live_px = get_live_price_from_mt5(symbol)
    if live_px is not None and live_px > 0 and history_list:
        last = dict(history_list[-1])
        # Respetar escala coherente con la serie (ej. si la serie está en USD o MT5)
        ref_px = float(last.get("close") or last.get("price") or 0.0)
        if ref_px > 0 and 0.985 < (live_px / ref_px) < 1.015:
            if "close" in last:
                last["close"] = round(live_px, 5)
            if "price" in last:
                last["price"] = round(live_px, 5)
            if "high" in last and live_px > float(last["high"]):
                last["high"] = round(live_px, 5)
            if "low" in last and live_px < float(last["low"]):
                last["low"] = round(live_px, 5)
            history_list[-1] = last
            return live_px
    return float(history_list[-1].get("close") or history_list[-1].get("price") or 0.0) if history_list else live_px


def get_excent_positions_map(idCuenta: int, db: Session) -> Dict[str, Dict[str, Any]]:
    """
    Obtiene las posiciones abiertas en vivo desde la API de Excent Capital para la cuenta especificada.
    Desencripta correctamente tokenAcceso (Fernet), reutiliza cliente HTTP keep-alive y cachea
    posiciones 5 segundos (y token JWT 45 minutos) para máxima velocidad en la interfaz.
    """
    now = time.time()
    cached = _excent_positions_cache.get(idCuenta)
    if cached and (now - cached[0] < 5.0):
        return cached[1]

    try:
        from middleware.utils.cryptoUtils import decryptValue

        sql_broker = text("""
            SELECT bc.loginUsuario, bc.tokenAcceso, bc.Apikey, bc.Servidor, b.nombre AS nombreBroker, bc.idBroker
            FROM brokercuenta bc
            JOIN broker b ON bc.idBroker = b.idBroker
            WHERE bc.idCuenta = :idc AND bc.activo = 1
            LIMIT 1
        """)
        row = db.execute(sql_broker, {"idc": idCuenta}).fetchone()
        if not row:
            _excent_positions_cache[idCuenta] = (now, {})
            return {}

        id_broker = row.idBroker
        nombre_broker = str(row.nombreBroker or "").lower()
        if id_broker != 4 and "excent" not in nombre_broker:
            _excent_positions_cache[idCuenta] = (now, {})
            return {}

        login_user = str(row.loginUsuario or "").strip()
        raw_pwd = str(row.tokenAcceso or "").strip()
        token_pwd = decryptValue(raw_pwd) if raw_pwd else ""
        api_key = str(row.Apikey or "").strip()
        api_url = str(row.Servidor or "https://api.excentcapital.com/api/v1").strip().rstrip("/")

        target_uuid = ""
        if "|" in api_key:
            target_uuid = api_key.split("|")[1].strip()
        elif len(api_key) == 36 and api_key.count("-") == 4:
            target_uuid = api_key

        if not login_user or not token_pwd:
            _excent_positions_cache[idCuenta] = (now, {})
            return {}

        http_cli = _get_excent_sync_client()
        token_entry = _excent_token_cache.get(login_user)
        access_token = None
        if token_entry and (now < token_entry[0]):
            access_token = token_entry[1]
        else:
            token_res = http_cli.post(
                f"{api_url}/core/token/",
                json={"email": login_user, "password": token_pwd},
                headers={"Content-Type": "application/json"},
                timeout=5.0
            )
            if token_res.status_code == 200:
                access_token = token_res.json().get("access")
                _excent_token_cache[login_user] = (now + 2700.0, access_token)
            else:
                logger.warning(f"⚠️ [EXCENT] Error auth en UI para cuenta {idCuenta} (HTTP {token_res.status_code})")
                _excent_positions_cache[idCuenta] = (now + 10.0, {})
                return {}

        if not access_token:
            return {}

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json"
        }
        pos_url = f"{api_url}/positions/trading-positions/"
        if target_uuid:
            pos_url += f"?tradingAccount={target_uuid}"

        pos_res = http_cli.get(pos_url, headers=headers, timeout=5.0)
        if pos_res.status_code == 401:
            _excent_token_cache.pop(login_user, None)
            token_res = http_cli.post(
                f"{api_url}/core/token/",
                json={"email": login_user, "password": token_pwd},
                headers={"Content-Type": "application/json"},
                timeout=5.0
            )
            if token_res.status_code == 200:
                access_token = token_res.json().get("access")
                _excent_token_cache[login_user] = (now + 2700.0, access_token)
                headers["Authorization"] = f"Bearer {access_token}"
                pos_res = http_cli.get(pos_url, headers=headers, timeout=5.0)

        if pos_res.status_code == 200:
            p_data = pos_res.json()
            p_list = p_data if isinstance(p_data, list) else p_data.get("results", [])
            pos_map = {}
            for p in p_list:
                uuid = str(p.get("uuid") or "").strip()
                pid = str(p.get("id") or "").strip()
                p_obj = {
                    "uuid": uuid,
                    "id": pid,
                    "symbolName": p.get("symbolName"),
                    "volume": float(p.get("volume") or 0.0),
                    "openPrice": float(p.get("openPrice") or 0.0),
                    "currentPrice": float(p.get("currentPrice") or 0.0),
                    "profit": float(p.get("profit") or 0.0),
                    "netProfit": float(p.get("netProfit") or 0.0),
                    "marginRequired": float(p.get("marginRequired") or 0.0) if p.get("marginRequired") is not None else None,
                    "buy": bool(p.get("buy"))
                }
                if uuid:
                    pos_map[uuid] = p_obj
                if pid:
                    pos_map[pid] = p_obj
            _excent_positions_cache[idCuenta] = (now, pos_map)
            return pos_map
    except Exception as e:
        logger.warning(f"⚠️ [EXCENT] Error consultando posiciones en vivo para cuenta {idCuenta}: {e}")

    _excent_positions_cache[idCuenta] = (now, {})
    return {}


def _get_account_forex_config(idCuenta: int, db: Session) -> Optional[Dict[str, Any]]:
    """Obtiene (con caché 5 min) la configuración CIAPI de una cuenta FOREX.com activa."""
    now = time.time()
    cached = _account_broker_cache.get(idCuenta)
    if cached and (now - cached[0] < 300.0):
        return cached[1]
    try:
        row = db.execute(text("""
            SELECT bc.loginUsuario, bc.tokenAcceso, bc.Apikey, bc.Servidor, b.nombre AS nombreBroker, bc.idBroker
            FROM brokercuenta bc
            JOIN broker b ON bc.idBroker = b.idBroker
            WHERE bc.idCuenta = :idc AND bc.activo = 1
            LIMIT 1
        """), {"idc": idCuenta}).fetchone()
        if row and (row.idBroker == 2 or "forex" in str(row.nombreBroker or "").lower()):
            from middleware.utils.cryptoUtils import decryptValue
            raw_pwd = str(row.tokenAcceso or "").strip()
            raw_key = str(row.Apikey or "").strip()
            cfg = {
                "username": str(row.loginUsuario or "").strip(),
                "password": decryptValue(raw_pwd) if raw_pwd else "",
                "app_key": decryptValue(raw_key) if raw_key else "",
                "api_url": str(row.Servidor or "https://ciapi.cityindex.com/TradingApi").strip().rstrip("/")
            }
            _account_broker_cache[idCuenta] = (now, cfg)
            return cfg
    except Exception as e:
        logger.warning(f"⚠️ [FOREX.com] Error leyendo brokercuenta para cuenta {idCuenta}: {e}")
    _account_broker_cache[idCuenta] = (now, None)
    return None


def _get_forex_market_id(symbol: str, db: Session) -> Optional[int]:
    """Obtiene (con caché 1 h) el MarketId oficial de FOREX.com desde symbols.idForex."""
    clean = (symbol or "").replace("/", "").replace("_", "").upper().strip()
    if not clean:
        return None
    now = time.time()
    cached = _forex_market_id_cache.get(clean)
    if cached and (now - cached[0] < 3600.0):
        return cached[1]
    try:
        row = db.execute(
            text("SELECT idForex FROM symbols WHERE UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :s LIMIT 1"),
            {"s": clean}
        ).fetchone()
        mid = int(row[0]) if (row and row[0] is not None and int(row[0]) > 0) else None
        _forex_market_id_cache[clean] = (now, mid)
        return mid
    except Exception:
        return None


def get_forex_live_price(symbol: str, idCuenta: Optional[int], db: Optional[Session]) -> Optional[float]:
    """
    Obtiene el precio en vivo real de FOREX.com CIAPI (/market/{idForex}/tickhistory?priceTicks=1)
    con caché de 4 segundos por marketId, garantizando coincidencia exacta entre ATALAia y FOREX.com
    en todos los instrumentos (especialmente petróleo XBR/USD, XTI/USD, índices y commodities).
    """
    if not idCuenta or db is None:
        return None
    cfg = _get_account_forex_config(int(idCuenta), db)
    if not cfg or not cfg.get("username") or not cfg.get("password"):
        return None

    market_id = _get_forex_market_id(symbol, db)
    if not market_id:
        return None

    now = time.time()
    cached_px = _forex_price_cache.get(market_id)
    if cached_px and (now - cached_px[0] < 15.0):
        return cached_px[1]

    try:
        http_cli = _get_excent_sync_client()
        api_url = cfg["api_url"]
        username = cfg["username"]
        sess_entry = _forex_session_cache.get(username)
        session_token = sess_entry[1] if (sess_entry and now < sess_entry[0]) else None

        def _login_ciapi():
            res = http_cli.post(
                f"{api_url}/session",
                json={"UserName": username, "Password": cfg["password"], "AppKey": cfg["app_key"] or "1"},
                headers={"Content-Type": "application/json"},
                timeout=3.0
            )
            if res.status_code == 200:
                tok = res.json().get("Session")
                if tok:
                    _forex_session_cache[username] = (time.time() + 1200.0, tok)
                    return tok
            return None

        if not session_token:
            session_token = _login_ciapi()
        if not session_token:
            return None

        headers = {"UserName": username, "Session": session_token, "Content-Type": "application/json"}
        res = http_cli.get(f"{api_url}/market/{market_id}/tickhistory?priceTicks=1", headers=headers, timeout=2.5)
        if res.status_code == 401:
            _forex_session_cache.pop(username, None)
            session_token = _login_ciapi()
            if session_token:
                headers["Session"] = session_token
                res = http_cli.get(f"{api_url}/market/{market_id}/tickhistory?priceTicks=1", headers=headers, timeout=2.5)

        if res.status_code == 200:
            ticks = res.json().get("PriceTicks") or []
            if ticks:
                px = float(ticks[-1].get("Price") or 0.0)
                if px > 0:
                    _forex_price_cache[market_id] = (time.time(), px)
                    return px
    except Exception as e:
        logger.debug(f"⚠️ [FOREX.com] Fallback a MT5 para {symbol} (marketId={market_id}): {e}")
    return None


def get_broker_live_price(
    symbol: str,
    idCuenta: Optional[int] = None,
    db: Optional[Session] = None,
    direction: Optional[str] = None
) -> Optional[float]:
    """
    Obtiene el precio en vivo priorizando el feed oficial del bróker de la cuenta (FOREX.com CIAPI)
    para que el PnL no realizado en ATALAia coincida con el bróker en todos los instrumentos,
    haciendo fallback transparente a MT5 si la cuenta no es FOREX.com o el bróker no responde.
    """
    if idCuenta and db is not None:
        fx_px = get_forex_live_price(symbol, idCuenta, db)
        if fx_px is not None and fx_px > 0:
            return fx_px
    return get_live_price_from_mt5(symbol, direction=direction)

@router.get("/correlation/{pair_name:path}")
async def get_pair_correlation(
    pair_name: str,
    amplitude: float = 1.0,
    freq: float = 0.1,
    phase: float = 0.0,
    offset: float = 0.0,
    r: float = 0.05,
    tYears: float = 30 / 252,
    sigmaWindow: int = 7
) -> Dict[str, Any]:
    """
    Este endpoint es consumido por PrimeFaces (Java).
    Calcula el análisis de correlación al vuelo tomando 
    el precio de cierre diario histórico y aplicando coeficientes dinámicos.
    """
    logger.info(f"Solicitado el cálculo de correlación para el par: {pair_name}")
    # Decodificar por si el cliente envía el par URL-encodificado (ej. AUD%2FUSD → AUD/USD)
    pair_name = unquote(pair_name)
    
    try:
        # Extraemos un histórico amplio (ej. 5000 velas = ~20 años)
        df_daily = await getStockPricesFromDb(symbol=pair_name, limit=5000)
        
        if df_daily.empty:
            raise HTTPException(status_code=404, detail="No se encontraron velas para este par en la tabla 'StockPrices'.")

        # Renombramos 'closePrice' a 'price' que es lo que espera el engine
        df_daily = df_daily.rename(columns={'closePrice': 'price'})
        
        # Mandamos el DataFrame reconstruido a que nuestro motor matemático haga lo suyo
        resultadosMatematicos = engine.process_pair(
            df_daily,
            amplitude=amplitude,
            freq=freq,
            phase=phase,
            offset=offset,
            r=r,
            tYears=tYears,
            sigmaWindow=sigmaWindow
        )
        
        return resultadosMatematicos

    except Exception as e:
        logger.error(f"Error procesando {pair_name}: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/catalogo")
def get_catalogo_pares():
    """
    Devuelve la lista de todos los símbolos activos de RATIO mediante ConnectionPool.
    """
    res = dbManager._call_connection_pool("GET", "/ratio-symbols/active")
    if res and isinstance(res, list):
        return [{"id": p["symbol"], "pair_name": p["symbol"], "desc": p["symbol"], "tipo": "MONEDA"} for p in res if isinstance(p, dict) and "symbol" in p]
    return []


class UserRatioCreate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    numerador: str = Field(..., description="Símbolo numerador (Par A)")
    denominador: str = Field(..., description="Símbolo denominador (Par B)")
    Temporalidad: Optional[str] = Field(None, description="Temporalidad (ej. 1d, 1h)")
    periodo: Optional[Union[int, str]] = Field(None, description="Periodo (int) o Temporalidad legacy (str)")
    dias: Optional[int] = Field(None, description="Periodo / Días hacia atrás (legacy)")
    EMARapida: Optional[int] = Field(3, description="Periodo de EMA Rápida / SMA")
    EMALenta: Optional[int] = Field(20, description="Periodo de EMA Lenta")
    operar: Optional[bool] = Field(True, description="Indica si se generan órdenes para este ratio")
    cierreDivergencia: Optional[Union[bool, int, str]] = Field(2, description="0=Cruce, 1=Divergencia, 2=Diferencia")
    tipoCierre: Optional[str] = Field("Tolerante", description="Sincrono, Reactivo o Tolerante")
    umbralDiferencia: Optional[float] = Field(0.2, description="Umbral para Diferencia (default: 0.2)")
    salirBreakeven: Optional[bool] = Field(False, description="Indica si se sale en Break-Even al vencer ciclos")
    tipoEntrada: Optional[str] = Field("Selectiva", description="'Exhaustiva' o 'Selectiva'")
    accionCierre: Optional[str] = Field("Continua", description="'Continua' o 'Para'")
    startDate: Optional[str] = Field(None, description="Fecha Inicio de calibración")
    fechaInicio: Optional[str] = Field(None, description="Fecha Inicio de calibración")

class UserRatioDelete(BaseModel):
    id: Optional[int] = Field(None, description="ID primario del registro en user_ratios")
    idUsuario: Optional[int] = Field(None, description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    numerador: Optional[str] = Field(None, description="Símbolo numerador (Par A)")
    denominador: Optional[str] = Field(None, description="Símbolo denominador (Par B)")

@router.post("/user-ratios/guardar")
async def saveUserRatio(payload: UserRatioCreate, db: Session = Depends(get_db)):
    _invalidate_analysis_cache("RATIO")
    """
    Guarda o actualiza (UPSERT) en user_ratios la relación entre idUsuario, idCuenta, numerador y denominador.
    """
    try:
        payload.numerador = unquote(unquote(str(payload.numerador or ""))).strip()
        payload.denominador = unquote(unquote(str(payload.denominador or ""))).strip()
        cuentaId = payload.idCuenta
        if not cuentaId:
            uc = db.query(UsuarioCuenta).filter(UsuarioCuenta.idUsuario == payload.idUsuario, UsuarioCuenta.activo == True).order_by(UsuarioCuenta.idUsuarioCuenta.asc()).first()
            cuentaId = uc.idCuenta if uc else 1

        # Buscar si ya existe por el par (o pares) en la cuenta (incluso si estaba marcado como borrado)
        query = db.query(UserRatio).filter(
            UserRatio.idCuenta == cuentaId,
            (
                (UserRatio.numerador == payload.numerador) & (UserRatio.denominador == payload.denominador)
            ) | (
                (UserRatio.numerador == payload.denominador) & (UserRatio.denominador == payload.numerador)
            )
        )
        existingRatio = query.order_by(UserRatio.id.desc()).first()

        emaRapida = payload.EMARapida if payload.EMARapida is not None else 3
        emaLenta = payload.EMALenta if payload.EMALenta is not None else 20
        
        # Resolver Temporalidad (string ej. '1h') y periodo (int ej. 180)
        temporalidad_val = payload.Temporalidad
        if not temporalidad_val and isinstance(payload.periodo, str) and not payload.periodo.isdigit():
            temporalidad_val = payload.periodo
        if not temporalidad_val:
            temporalidad_val = "1h"

        periodo_val = None
        if isinstance(payload.periodo, int):
            periodo_val = payload.periodo
        elif isinstance(payload.periodo, str) and payload.periodo.isdigit():
            periodo_val = int(payload.periodo)
        elif payload.dias is not None:
            periodo_val = payload.dias
        else:
            periodo_val = 180

        dias = periodo_val
        operar = bool(payload.operar) if payload.operar is not None else False
        tipoCierre_val = str(payload.tipoCierre).strip() if payload.tipoCierre else "Tolerante"
        if tipoCierre_val.lower() in ["cruce", "sincrono", "síncrono"]:
            tipoCierre_val = "Sincrono"
            cierreDiv_code = 0
        elif tipoCierre_val.lower() in ["divergencia", "reactivo"]:
            tipoCierre_val = "Reactivo"
            cierreDiv_code = 1
        else:
            tipoCierre_val = "Tolerante"
            cierreDiv_code = 2
        umbralDiferencia_val = float(payload.umbralDiferencia) if payload.umbralDiferencia is not None else 0.2
        cierreDivergencia = cierreDiv_code
        salirBreakeven_val = bool(payload.salirBreakeven) if payload.salirBreakeven is not None else False
        tipoEntrada = str(payload.tipoEntrada) if payload.tipoEntrada else "Selectiva" 
        accionCierre = str(payload.accionCierre) if payload.accionCierre else "Continua"

        # Verificar si el ratio tiene posiciones abiertas en la cuenta
        s1 = f"{payload.numerador} - {payload.denominador}"
        s2 = f"{payload.denominador} - {payload.numerador}"
        from sqlalchemy import text
        cnt = db.execute(text("""
            SELECT COUNT(*) FROM trades 
            WHERE idCuenta = :idc 
              AND TRIM(REPLACE(setup, ' Cobertura', '')) IN (:s1, :s2)
              AND status = 'OPEN'
        """), {"idc": cuentaId, "s1": s1, "s2": s2}).scalar()
        has_open_trades = bool(cnt and cnt > 0)

        # Regla: No se permite guardar ni modificar en user_ratios si tiene posiciones abiertas en la cuenta
        if has_open_trades:
            logger.warning(f"Guardado bloqueado para {numerador}/{denominador} en cuenta {cuentaId}: tiene {cnt} posiciones abiertas")
            return JSONResponse(
                status_code=400,
                content={
                    "status": "error",
                    "message": f"No se puede guardar el ratio {numerador}/{denominador}: tiene posiciones abiertas en la cuenta."
                }
            )

        # Preservar límites estáticos y fecha de calibración si el ratio ya existe en BD
        # para no alterar los niveles de desviación estándar ni las normalizaciones
        fixedMinA, fixedMaxA, fixedMinB, fixedMaxB = None, None, None, None
        now_dt = datetime.now().replace(microsecond=0)
        target_created_at = now_dt
        dt_end = target_created_at

        is_recalibration = False
        if existingRatio:
            if existingRatio.periodo != periodo_val or str(existingRatio.Temporalidad or "").strip().lower() != str(temporalidad_val or "").strip().lower():
                is_recalibration = True
            elif (payload.startDate and str(payload.startDate).strip()) or (payload.fechaInicio and str(payload.fechaInicio).strip()):
                is_recalibration = True

        is_already_calibrated = bool(existingRatio and existingRatio.fixedMinA is not None and existingRatio.fixedMaxA is not None and not is_recalibration)
        if is_already_calibrated:
            fixedMinA = existingRatio.fixedMinA
            fixedMaxA = existingRatio.fixedMaxA
            fixedMinB = existingRatio.fixedMinB
            fixedMaxB = existingRatio.fixedMaxB
            if existingRatio.createdAt:
                target_created_at = existingRatio.createdAt
        else:
            try:
                import pandas as pd
                import pymysql
                import asyncio
    
                tf_lower = str(temporalidad_val).lower().strip()
                is_intraday = tf_lower in ["1min", "1m", "5min", "5m", "15min", "15m", "30min", "30m", "1h", "4h"]
                
                hrs_per_candle = 1
                if "4h" in tf_lower: hrs_per_candle = 4
                elif "15m" in tf_lower: hrs_per_candle = 0.25
                elif "30m" in tf_lower: hrs_per_candle = 0.5
                elif "5m" in tf_lower: hrs_per_candle = 0.0833
                elif "1d" in tf_lower: hrs_per_candle = 24
    
                start_date_param = payload.startDate or payload.fechaInicio
                dt_start = None
                if start_date_param:
                    try:
                        dt_start = pd.to_datetime(start_date_param).tz_localize(None)
                    except Exception as ex_dt:
                        logger.warning(f"Error parseando startDate en saveUserRatio: {ex_dt}")
    
                if dt_start is not None:
                    target_created_at = dt_start + timedelta(hours=int(dias * hrs_per_candle))
                    calendar_hours_needed = int(dias * hrs_per_candle * 1.55) + 48
                    dt_end = dt_start + timedelta(hours=calendar_hours_needed)
                else:
                    calendar_hours_needed = int(dias * hrs_per_candle * 1.55) + 48
                    dt_start = dt_end - timedelta(hours=calendar_hours_needed)
                    target_created_at = now_dt
    
                if is_intraday:
                    def query_intraday(sym):
                        conn = pymysql.connect(host="127.0.0.1", user="root", password="M1x&J34ny", database="atalaia")
                        try:
                            sql = "SELECT close as closePrice FROM candles WHERE symbol = %s AND timeframe IN ('1min', '5min') AND timestamp >= %s AND timestamp <= %s ORDER BY timestamp ASC"
                            df = pd.read_sql(sql, conn, params=(sym, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                            if not df.empty:
                                df['closePrice'] = pd.to_numeric(df['closePrice'], errors='coerce')
                                return df
                            return pd.DataFrame()
                        finally:
                            conn.close()
                    
                    dfA = await asyncio.to_thread(query_intraday, payload.numerador)
                    dfB = await asyncio.to_thread(query_intraday, payload.denominador)
                else:
                    from middleware.database.dbManager import getStockPricesFromDb
                    dfA = await getStockPricesFromDb(symbol=payload.numerador, limit=dias)
                    dfB = await getStockPricesFromDb(symbol=payload.denominador, limit=dias)
    
                if not dfA.empty and 'closePrice' in dfA.columns:
                    fixedMinA, fixedMaxA = float(dfA['closePrice'].min()), float(dfA['closePrice'].max())
                if not dfB.empty and 'closePrice' in dfB.columns:
                    fixedMinB, fixedMaxB = float(dfB['closePrice'].min()), float(dfB['closePrice'].max())
            except Exception as ex_lim:
                logger.warning(f"No se pudieron calcular los limites estaticos para {numerador}/{denominador}: {ex_lim}")

        if existingRatio:
            existingRatio.idUsuario = payload.idUsuario
            existingRatio.idCuenta = cuentaId
            existingRatio.Temporalidad = temporalidad_val
            existingRatio.periodo = periodo_val
            existingRatio.EMARapida = emaRapida
            existingRatio.EMALenta = emaLenta
            existingRatio.operar = operar
            existingRatio.cierreDivergencia = cierreDivergencia
            existingRatio.tipoCierre = tipoCierre_val
            existingRatio.umbralDiferencia = umbralDiferencia_val
            existingRatio.salirBreakeven = salirBreakeven_val
            existingRatio.tipoEntrada = tipoEntrada
            existingRatio.accionCierre = accionCierre
            if not is_already_calibrated:
                existingRatio.fixedMinA = fixedMinA
                existingRatio.fixedMaxA = fixedMaxA
                existingRatio.fixedMinB = fixedMinB
                existingRatio.fixedMaxB = fixedMaxB
                existingRatio.createdAt = target_created_at
            existingRatio.borrado = False
            db.commit()
            db.refresh(existingRatio)
            logger.info(f"Ratio actualizado para usuario {payload.idUsuario} (cuenta {cuentaId}): {numerador}/{denominador} ({payload.periodo}, {dias} días) [EMA Fast: {emaRapida}, Slow: {emaLenta}, Operar: {operar}, CierreDivergencia: {cierreDivergencia}, Borrado: False]")
            return {"status": "success", "message": "Ratio actualizado exitosamente", "id": existingRatio.id, "idCuenta": cuentaId, "action": "updated"}
        else:
            nuevoRatio = UserRatio(
                idUsuario=payload.idUsuario,
                idCuenta=cuentaId,
                numerador=payload.numerador,
                denominador=payload.denominador,
                Temporalidad=temporalidad_val,
                periodo=periodo_val,
                EMARapida=emaRapida,
                EMALenta=emaLenta,
                operar=operar,
                cierreDivergencia=cierreDivergencia,
                tipoCierre=tipoCierre_val,
                umbralDiferencia=umbralDiferencia_val,
                salirBreakeven=salirBreakeven_val,
                tipoEntrada=tipoEntrada,
                accionCierre=accionCierre,
                fixedMinA=fixedMinA,
                fixedMaxA=fixedMaxA,
                fixedMinB=fixedMinB,
                fixedMaxB=fixedMaxB,
                borrado=False,
                createdAt=target_created_at
            )
            db.add(nuevoRatio)
            db.commit()
            db.refresh(nuevoRatio)
            logger.info(f"Ratio guardado para usuario {payload.idUsuario} (cuenta {cuentaId}): {numerador}/{denominador} ({payload.periodo}, {dias} días) [EMA Fast: {emaRapida}, Slow: {emaLenta}, Operar: {operar}]")
            return {"status": "success", "message": "Ratio guardado exitosamente", "id": nuevoRatio.id, "idCuenta": cuentaId, "action": "created"}
    except Exception as e:
        db.rollback()
        logger.error(f"Error al guardar user_ratio: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/user-ratios/buscar")
def findUserRatio(idUsuario: Optional[int] = None, numerador: str = "", denominador: str = "", idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Busca la configuración de un ratio guardado por su clave compuesta (idCuenta/idUsuario, numerador, denominador).
    Prioriza idCuenta si se suministra y ordena por id DESC para devolver la configuración más reciente.
    """
    numerador = unquote(unquote(str(numerador or ""))).strip()
    denominador = unquote(unquote(str(denominador or ""))).strip()
    query = db.query(UserRatio).filter(
        UserRatio.numerador == numerador,
        UserRatio.denominador == denominador
    )
    if idCuenta:
        query = query.filter(UserRatio.idCuenta == idCuenta)
    elif idUsuario:
        query = query.filter(UserRatio.idUsuario == idUsuario)
    
    ratio = query.order_by(UserRatio.id.desc()).first()

    if not ratio:
        query_inv = db.query(UserRatio).filter(
            UserRatio.numerador == denominador,
            UserRatio.denominador == numerador
        )
        if idCuenta:
            query_inv = query_inv.filter(UserRatio.idCuenta == idCuenta)
        elif idUsuario:
            query_inv = query_inv.filter(UserRatio.idUsuario == idUsuario)
        ratio = query_inv.order_by(UserRatio.id.desc()).first()

    if not ratio:
        return {"found": False, "hasOpenTrades": False}
    
    has_open_trades = False
    open_count = 0
    if ratio.idCuenta:
        s1 = f"{ratio.numerador} - {ratio.denominador}"
        s2 = f"{ratio.denominador} - {ratio.numerador}"
        from sqlalchemy import text
        cnt = db.execute(text("""
            SELECT COUNT(*) FROM trades 
            WHERE idCuenta = :idc 
              AND TRIM(REPLACE(setup, ' Cobertura', '')) IN (:s1, :s2)
              AND status = 'OPEN'
        """), {"idc": ratio.idCuenta, "s1": s1, "s2": s2}).scalar()
        if cnt and cnt > 0:
            has_open_trades = True
            open_count = int(cnt)

    return {
        "found": True,
        "id": ratio.id,
        "idUsuario": ratio.idUsuario,
        "idCuenta": ratio.idCuenta,
        "numerador": ratio.numerador,
        "denominador": ratio.denominador,
        "Temporalidad": getattr(ratio, "Temporalidad", None) or "1h",
        "temporalidad": getattr(ratio, "Temporalidad", None) or "1h",
        "periodo": ratio.periodo,
        "dias": ratio.dias if getattr(ratio, 'dias', None) is not None else 180,
        "EMARapida": ratio.EMARapida if ratio.EMARapida is not None else 3,
        "EMALenta": ratio.EMALenta if ratio.EMALenta is not None else 20,
        "operar": bool(ratio.operar) if getattr(ratio, 'operar', None) is not None else False,
        "cierreDivergencia": getattr(ratio, 'cierreDivergencia', 2),
        "tipoCierre": getattr(ratio, 'tipoCierre', 'Tolerante') or 'Tolerante',
        "umbralDiferencia": float(getattr(ratio, 'umbralDiferencia', 0.2) or 0.2),
        "salirBreakeven": bool(getattr(ratio, 'salirBreakeven', False) if getattr(ratio, 'salirBreakeven', None) is not None else False),
        "usarTSL": bool(getattr(ratio, 'usarTSL', True) if getattr(ratio, 'usarTSL', None) is not None else True),
        "tipoEntrada": getattr(ratio, 'tipoEntrada', 'Selectiva') or 'Selectiva',
        "accionCierre": getattr(ratio, 'accionCierre', 'Continua') or 'Continua',
        "origen": getattr(ratio, 'origen', 'MANUAL') or 'MANUAL',
        "estadoRecomendacion": getattr(ratio, 'estadoRecomendacion', 'MANUAL') or 'MANUAL',
        "fechaRecomendacion": ratio.fechaRecomendacion.strftime("%Y-%m-%d %H:%M:%S") if getattr(ratio, 'fechaRecomendacion', None) else None,
        "createdAt": ratio.createdAt.strftime("%Y-%m-%d %H:%M:%S") if getattr(ratio, 'createdAt', None) else None,
        "fixedMinA": float(ratio.fixedMinA) if ratio.fixedMinA is not None else None,
        "fixedMaxA": float(ratio.fixedMaxA) if ratio.fixedMaxA is not None else None,
        "fixedMinB": float(ratio.fixedMinB) if ratio.fixedMinB is not None else None,
        "fixedMaxB": float(ratio.fixedMaxB) if ratio.fixedMaxB is not None else None,
        "hasOpenTrades": has_open_trades,
        "openTradesCount": open_count
    }

@router.post("/user-ratios/borrar")
def deleteUserRatio(payload: UserRatioDelete, db: Session = Depends(get_db)):
    """
    Elimina por el índice compuesto (idUsuario, idCuenta, numerador, denominador) el registro correspondiente.
    - Si tiene posiciones OPEN: Bloquea y solicita cerrarlas primero en Posiciones Activas.
    - Si tiene registros históricos en la tabla trades: Borrado LÓGICO (borrado = 1, operar = 0).
    - Si NO tiene ningún registro en trades: Borrado FÍSICO (DELETE).
    """
    try:
        ratioToDelete = None
        if payload.id:
            ratioToDelete = db.query(UserRatio).filter(UserRatio.id == payload.id).first()

        if not ratioToDelete and payload.numerador and payload.denominador:
            num = unquote(payload.numerador).strip()
            den = unquote(payload.denominador).strip()
            query = db.query(UserRatio).filter(
                (UserRatio.numerador == num) | (UserRatio.numerador == payload.numerador),
                (UserRatio.denominador == den) | (UserRatio.denominador == payload.denominador)
            )
            if payload.idCuenta:
                query = query.filter(UserRatio.idCuenta == payload.idCuenta)
            elif payload.idUsuario:
                query = query.filter(UserRatio.idUsuario == payload.idUsuario)
            ratioToDelete = query.first()

        if not ratioToDelete:
            raise HTTPException(status_code=404, detail="No se encontró la combinación de ratio especificada para eliminar.")

        targetAccount = ratioToDelete.idCuenta or payload.idCuenta
        numerador = ratioToDelete.numerador or payload.numerador
        denominador = ratioToDelete.denominador or payload.denominador

        from sqlalchemy import text
        s1 = f"{numerador} - {denominador}"
        s2 = f"{denominador} - {numerador}"
        s3 = f"{numerador.replace('/', '')} - {denominador.replace('/', '')}"
        s4 = f"{denominador.replace('/', '')} - {numerador.replace('/', '')}"

        # 1. Validar si tiene posiciones activas (OPEN) en trades
        if targetAccount:
            open_cnt = db.execute(text("""
                SELECT COUNT(*) FROM trades 
                WHERE idCuenta = :idc 
                  AND TRIM(REPLACE(setup, ' Cobertura', '')) IN (:s1, :s2, :s3, :s4)
                  AND status = 'OPEN'
            """), {"idc": targetAccount, "s1": s1, "s2": s2, "s3": s3, "s4": s4}).scalar()
            if open_cnt and open_cnt > 0:
                raise HTTPException(
                    status_code=400,
                    detail=f"No se puede borrar el ratio porque tiene {open_cnt} posiciones abiertas en mercado. Primero ciérralas desde la pestaña Posiciones Activas."
                )

            # 2. Validar si existen registros históricos en trades (cualquier status)
            total_trades = db.execute(text("""
                SELECT COUNT(*) FROM trades 
                WHERE idCuenta = :idc 
                  AND TRIM(REPLACE(setup, ' Cobertura', '')) IN (:s1, :s2, :s3, :s4)
            """), {"idc": targetAccount, "s1": s1, "s2": s2, "s3": s3, "s4": s4}).scalar() or 0
        else:
            total_trades = 0

        if total_trades > 0:
            # Borrado LÓGICO: Preservar en BD para historial, pero marcar borrado = True y operar = False
            ratioToDelete.borrado = True
            ratioToDelete.operar = False
            db.commit()
            logger.info(f"Ratio marcado como borrado LÓGICO para usuario {payload.idUsuario} (cuenta {targetAccount}): {numerador}/{denominador} ({total_trades} trades históricos preservados)")
            return {
                "status": "success",
                "action": "logical_delete",
                "message": f"Ratio {numerador} / {denominador} archivado lógicamente. Se conservaron {total_trades} registros históricos en trades."
            }
        else:
            # Borrado FÍSICO: No hay trades asociados
            db.delete(ratioToDelete)
            db.commit()
            logger.info(f"Ratio eliminado FÍSICAMENTE para usuario {payload.idUsuario} (cuenta {targetAccount}): {numerador}/{denominador} (sin historial de trades)")
            return {
                "status": "success",
                "action": "physical_delete",
                "message": f"Ratio {numerador} / {denominador} eliminado físicamente de la base de datos."
            }
    except HTTPException as he:
        raise he
    except Exception as e:
        db.rollback()
        logger.error(f"Error al borrar user_ratio: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

def _normalize_ratio_setup(setup_str: Optional[str]) -> str:
    s = str(setup_str or "").strip()
    if s.lower().endswith(" cobertura"):
        s = s[:-10].strip()
    return s


def _is_coverage_trade(strategy_str: Optional[str], setup_str: Optional[str]) -> bool:
    st = str(strategy_str or "").upper()
    sp = str(setup_str or "").strip().lower()
    return ("COBERTURA" in st) or sp.endswith(" cobertura")


@router.get("/trades/active-summary/{idCuenta}")
def getActiveTradesSummary(idCuenta: int, db: Session = Depends(get_db)):
    """
    Obtiene el resumen consolidado de todas las posiciones activas en la tabla trades
    para la cuenta especificada, agrupadas por ratio (setup).
    """
    from sqlalchemy import text
    sql = text("""
        SELECT idTrade, idCuenta, strategy, setup, symbol, direction, 
               openTime, size, entryPrice, margin_used, pnl, intervalo, candleTime, ticketId
        FROM trades
        WHERE idCuenta = :idc 
          AND status = 'OPEN' 
          AND strategy IN ('RATIO', 'COBERTURA', 'COBERTURA INICIAL') 
          AND setup LIKE '%-%'
        ORDER BY setup, openTime ASC, idTrade ASC
    """)
    rows = db.execute(sql, {"idc": idCuenta}).fetchall()
    
    if not rows:
        return []
        
    excent_positions = get_excent_positions_map(idCuenta, db)

    by_setup = {}
    for r in rows:
        setup = _normalize_ratio_setup(r.setup or "RATIO")
        if setup not in by_setup:
            by_setup[setup] = []
        by_setup[setup].append(r)
        
    def get_symbol_market_data(sym, direction=None):
        clean = sym.replace("/", "").upper()
        
        live_price = get_broker_live_price(sym, idCuenta=idCuenta, db=db, direction=direction)
        row_s = db.execute(text("SELECT quote_currency, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
        if not row_s:
            row_s = db.execute(text("SELECT quote_currency, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
            
        quote_curr = str(row_s[0]).upper() if row_s and row_s[0] else ("JPY" if "JPY" in sym else ("MXN" if "MXN" in sym else "USD"))
        pip_size = float(row_s[1]) if row_s and row_s[1] is not None and float(row_s[1]) > 0 else (0.01 if "JPY" in sym else 0.0001)
        
        if live_price is not None:
            return float(live_price), quote_curr, pip_size
            
        row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
        if not row_c:
            row_c = db.execute(text("SELECT closePrice FROM stockprices WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY priceDate DESC LIMIT 1"), {"s": clean}).fetchone()
            
        cur_close = float(row_c[0]) if row_c and row_c[0] else 1.0
        return cur_close, quote_curr, pip_size

    results = []
    for setup, t_list in by_setup.items():
        parts = [p.strip() for p in setup.split("-") if p.strip()]
        if len(parts) < 2:
            continue
        pairA = parts[0]
        pairB = parts[1]
        
        # Cache de datos de mercado por (símbolo, dirección) para exactitud en Bid/Ask con spread
        sym_cache = {}
        for t in t_list:
            d_key = (t.symbol, str(t.direction).upper())
            if d_key not in sym_cache:
                sym_cache[d_key] = get_symbol_market_data(t.symbol, direction=t.direction)
        if pairA and (pairA, "LARGO") not in sym_cache:
            sym_cache[(pairA, "LARGO")] = get_symbol_market_data(pairA, direction="LARGO")
        if pairB and (pairB, "LARGO") not in sym_cache:
            sym_cache[(pairB, "LARGO")] = get_symbol_market_data(pairB, direction="LARGO")

        curA, qcA, pipA = sym_cache.get((pairA, "LARGO"), (1.0, "USD", 0.0001))
        curB, qcB, pipB = sym_cache.get((pairB, "LARGO"), (1.0, "USD", 0.0001))
        
        tot_margin = 0.0
        tot_marginA = 0.0
        tot_marginB = 0.0
        tot_pnl = 0.0
        pnlA = 0.0
        pnlB = 0.0
        pipsTotalA = 0.0
        pipsTotalB = 0.0
        
        open_dates = []
        dirA = ""
        dirB = ""
        trade_items = []
        lastLivePriceA = None
        lastLivePriceB = None
        
        for t in t_list:
            sym = t.symbol
            direction = str(t.direction).upper()
            size = float(t.size or 0)
            entry = float(t.entryPrice or 0)
            margin = float(t.margin_used or 0)
            
            cur_px, qc, pip_sz = sym_cache.get((sym, direction), sym_cache.get((sym, "LARGO"), (entry, "USD", 0.0001)))
            
            is_long = "LARG" in direction or "BUY" in direction or "LONG" in direction

            # Sincronización en vivo con Excent Capital si la posición proviene de dicho broker
            ticket = str(getattr(t, "ticketId", "") or "").strip()
            ep = excent_positions.get(ticket) if (excent_positions and ticket) else None

            if ep:
                if ep.get("currentPrice"):
                    cur_px = ep["currentPrice"]
                    if sym == pairA:
                        lastLivePriceA = cur_px
                    elif sym == pairB:
                        lastLivePriceB = cur_px
                item_pnl_usd = round(float(ep.get("netProfit", 0.0)), 2)
                mov = round(cur_px - entry, 6) if is_long else round(entry - cur_px, 6)
                pips = round(mov / pip_sz, 1) if pip_sz > 0 else 0.0
                pip_val_usd = round(abs(item_pnl_usd / pips), 5) if pips != 0 else 0.0
                if ep.get("marginRequired") is not None and ep["marginRequired"] > 0:
                    margin = float(ep["marginRequired"])
            else:
                # Cálculo centralizado de PnL no realizado (Panel 2 y 3)
                item_pnl_usd, pips, pip_val_usd, mov = calculate_unrealized_pnl(
                    symbol=sym,
                    direction=direction,
                    entry_price=entry,
                    current_price=cur_px,
                    size=size,
                    pip_size=pip_sz
                )

            tot_margin += margin
            
            is_coverage = _is_coverage_trade(t.strategy, t.setup)

            if sym == pairA:
                if not is_coverage:
                    tot_marginA += margin
                    pnlA += item_pnl_usd
                    pipsTotalA += pips
            elif sym == pairB:
                if not is_coverage:
                    tot_marginB += margin
                    pnlB += item_pnl_usd
                    pipsTotalB += pips
                
            tot_pnl += item_pnl_usd
            if t.openTime:
                d_str = t.openTime.strftime("%Y-%m-%d %H:%M") if hasattr(t.openTime, "strftime") else str(t.openTime)
                open_dates.append(d_str)
                
            trade_items.append({
                "idTrade": t.idTrade,
                "strategy": str(t.strategy or "RATIO"),
                "setup": str(t.setup or setup),
                "isCobertura": is_coverage,
                "symbol": sym,
                "direction": "LONG" if is_long else "SHORT",
                "size": size,
                "entryPrice": entry,
                "currentPrice": cur_px,
                "pipSize": pip_sz,
                "movement": round(mov, 6),
                "pips": round(pips, 2),
                "pipValue": round(pip_val_usd, 5),
                "margin": margin,
                "pnl": round(item_pnl_usd, 2),
                "openTime": str(t.openTime)
            })
        if lastLivePriceA is not None:
            curA = lastLivePriceA
        if lastLivePriceB is not None:
            curB = lastLivePriceB

        # Excluir coberturas del cálculo de tamaño, precio promedio ponderado y dirección de la canasta principal
        main_trades_A = [t for t in t_list if t.symbol == pairA and not _is_coverage_trade(t.strategy, t.setup)]
        main_trades_B = [t for t in t_list if t.symbol == pairB and not _is_coverage_trade(t.strategy, t.setup)]

        totSizeA = sum(float(t.size or 0) for t in main_trades_A)
        weightedSumA = sum(float(t.entryPrice or 0) * float(t.size or 0) for t in main_trades_A)
        avgEntryA = (weightedSumA / totSizeA) if totSizeA > 0 else 0.0

        totSizeB = sum(float(t.size or 0) for t in main_trades_B)
        weightedSumB = sum(float(t.entryPrice or 0) * float(t.size or 0) for t in main_trades_B)
        avgEntryB = (weightedSumB / totSizeB) if totSizeB > 0 else 0.0

        # La dirección principal de la canasta debe ser la de las operaciones principales (no la de la cobertura)
        if main_trades_A:
            dirA = 'BUY' if ('LARG' in str(main_trades_A[0].direction).upper() or 'BUY' in str(main_trades_A[0].direction).upper()) else 'SELL'
        if main_trades_B:
            dirB = 'BUY' if ('LARG' in str(main_trades_B[0].direction).upper() or 'BUY' in str(main_trades_B[0].direction).upper()) else 'SELL'

        ret_pct = (tot_pnl / tot_margin * 100.0) if tot_margin > 0 else 0.0
        dir_text = f"{dirA} {pairA} + {dirB} {pairB}" if (dirA and dirB) else (dirA or dirB)
        
        # Agrupar trades por cada evento de entrada individual (respetando fecha-hora exacta de cada entrada)
        # Cada evento agrupa los pares (Par A y Par B) ejecutados en esa fecha-hora o vela específica
        entry_event_groups = []
        for t in t_list:
            if _is_coverage_trade(t.strategy, t.setup):
                continue
            t_ot = getattr(t, "openTime", None)
            t_ct = getattr(t, "candleTime", None)
            if not t_ot and not t_ct:
                continue

            ot_dt = t_ot if hasattr(t_ot, "strftime") else (datetime.strptime(str(t_ot)[:19], "%Y-%m-%d %H:%M:%S") if t_ot else None)
            ct_dt = t_ct if (t_ct and hasattr(t_ct, "strftime")) else (datetime.strptime(str(t_ct)[:19], "%Y-%m-%d %H:%M:%S") if t_ct else None)

            matched_group = None
            for grp in entry_event_groups:
                grp_ct = grp["candle_dt"]
                grp_ot = grp["open_dt"]
                if ct_dt and grp_ct and ct_dt == grp_ct:
                    matched_group = grp
                    break
                elif ot_dt and grp_ot and abs((ot_dt - grp_ot).total_seconds()) <= 300:
                    matched_group = grp
                    break

            if matched_group is None:
                matched_group = {
                    "candle_dt": ct_dt,
                    "open_dt": ot_dt,
                    "trades": []
                }
                entry_event_groups.append(matched_group)

            matched_group["trades"].append(t)

        month_names = {
            "01": "Ene", "02": "Feb", "03": "Mar", "04": "Abr",
            "05": "May", "06": "Jun", "07": "Jul", "08": "Ago",
            "09": "Sep", "10": "Oct", "11": "Nov", "12": "Dic"
        }
        entry_groups = []
        for grp in entry_event_groups:
            group_trades = grp["trades"]
            first_trade = group_trades[0]
            ref_dt = grp["open_dt"] or grp["candle_dt"]
            open_time_str = grp["open_dt"].strftime("%Y-%m-%d %H:%M:%S") if grp["open_dt"] else ""
            candle_time_str = grp["candle_dt"].strftime("%Y-%m-%d %H:%M:%S") if grp["candle_dt"] else ""

            day_key = ref_dt.strftime("%Y-%m-%d") if ref_dt else ""
            month_str = month_names.get(ref_dt.strftime("%m"), ref_dt.strftime("%m")) if ref_dt else ""
            day_str = ref_dt.strftime("%d") if ref_dt else ""
            time_part = ref_dt.strftime("%H:%M") if ref_dt else ""
            badge_label = f"{day_str}/{month_str} {time_part}".strip()

            trades_A = [t for t in group_trades if t.symbol == pairA]
            size_A = sum(float(t.size or 0) for t in trades_A)
            w_sum_A = sum(float(t.entryPrice or 0) * float(t.size or 0) for t in trades_A)
            w_px_A = (w_sum_A / size_A) if size_A > 0 else 0.0

            trades_B = [t for t in group_trades if t.symbol == pairB]
            size_B = sum(float(t.size or 0) for t in trades_B)
            w_sum_B = sum(float(t.entryPrice or 0) * float(t.size or 0) for t in trades_B)
            w_px_B = (w_sum_B / size_B) if size_B > 0 else 0.0

            entry_groups.append({
                "date": day_key,
                "openTime": open_time_str,
                "candleTime": candle_time_str,
                "badgeLabel": badge_label,
                "fullLabel": badge_label,
                "sizeA": size_A,
                "sizeB": size_B,
                "weightedPriceA": round(w_px_A, 5),
                "weightedPriceB": round(w_px_B, 5),
                "dirA": dirA,
                "dirB": dirB,
                "tradeCount": len(group_trades)
            })

        cob_trades_A = [t for t in t_list if _is_coverage_trade(t.strategy, t.setup) and t.symbol == pairA]
        cob_trades_B = [t for t in t_list if _is_coverage_trade(t.strategy, t.setup) and t.symbol == pairB]
        
        hasCoverageA = len(cob_trades_A) > 0
        hasCoverageB = len(cob_trades_B) > 0
        
        cobSizeA = sum(float(t.size or 0) for t in cob_trades_A)
        cobSizeB = sum(float(t.size or 0) for t in cob_trades_B)
        
        cobMarginA = sum(float(t.margin_used or 0) for t in cob_trades_A)
        cobMarginB = sum(float(t.margin_used or 0) for t in cob_trades_B)
        
        cobPnlA = 0.0
        cobPnlB = 0.0
        cobDirA = ""
        cobDirB = ""
        cobTypeA = ""
        cobTypeB = ""
        
        for t in cob_trades_A:
            c_px_a, _, c_pip_a = sym_cache.get((pairA, str(t.direction).upper()), (curA, qcA, pipA))
            cPnl, _, _, _ = calculate_unrealized_pnl(symbol=pairA, direction=str(t.direction), entry_price=float(t.entryPrice or 0), current_price=c_px_a, size=float(t.size or 0), pip_size=c_pip_a)
            cobPnlA += cPnl
            cobDirA = "BUY" if ("LARG" in str(t.direction).upper() or "BUY" in str(t.direction).upper()) else "SELL"
            stratU = str(t.strategy or "").upper()
            if "INICIAL" in stratU:
                cobTypeA = "INICIAL"
            elif str(t.setup or "").strip().lower().endswith(" cobertura"):
                cobTypeA = "MANUAL"
            elif not cobTypeA:
                cobTypeA = "PROTECCION"
            
        for t in cob_trades_B:
            c_px_b, _, c_pip_b = sym_cache.get((pairB, str(t.direction).upper()), (curB, qcB, pipB))
            cPnl, _, _, _ = calculate_unrealized_pnl(symbol=pairB, direction=str(t.direction), entry_price=float(t.entryPrice or 0), current_price=c_px_b, size=float(t.size or 0), pip_size=c_pip_b)
            cobPnlB += cPnl
            cobDirB = "BUY" if ("LARG" in str(t.direction).upper() or "BUY" in str(t.direction).upper()) else "SELL"
            stratU = str(t.strategy or "").upper()
            if "INICIAL" in stratU:
                cobTypeB = "INICIAL"
            elif str(t.setup or "").strip().lower().endswith(" cobertura"):
                cobTypeB = "MANUAL"
            elif not cobTypeB:
                cobTypeB = "PROTECCION"
            
        cobReturnPctA = (cobPnlA / cobMarginA * 100.0) if cobMarginA > 0 else 0.0
        cobReturnPctB = (cobPnlB / cobMarginB * 100.0) if cobMarginB > 0 else 0.0

        ENABLE_COBERTURAS = True
        last_trades_A = [t for t in t_list if not _is_coverage_trade(t.strategy, t.setup) and t.symbol == pairA]
        last_trades_B = [t for t in t_list if not _is_coverage_trade(t.strategy, t.setup) and t.symbol == pairB]
        
        lastEntryA = float(last_trades_A[-1].entryPrice or 0.0) if last_trades_A else 0.0
        lastEntryB = float(last_trades_B[-1].entryPrice or 0.0) if last_trades_B else 0.0
        
        is_buy_A = "BUY" in str(dirA).upper() or "LARG" in str(dirA).upper()
        is_buy_B = "BUY" in str(dirB).upper() or "LARG" in str(dirB).upper()
        
        minus10_px_A = round(lastEntryA * 0.99 if is_buy_A else lastEntryA * 1.01, 5) if (ENABLE_COBERTURAS and lastEntryA > 0) else 0.0
        minus10_px_B = round(lastEntryB * 0.99 if is_buy_B else lastEntryB * 1.01, 5) if (ENABLE_COBERTURAS and lastEntryB > 0) else 0.0

        trade_tf = t_list[0].intervalo if (t_list and hasattr(t_list[0], 'intervalo') and t_list[0].intervalo) else "1d"
        results.append({
            "minus10PriceA": minus10_px_A,
            "minus10PriceB": minus10_px_B,
            "sizeA": totSizeA,
            "sizeB": totSizeB,
            "avgEntryPriceA": round(avgEntryA, 5),
            "avgEntryPriceB": round(avgEntryB, 5),
            "currentPriceA": round(curA, 5),
            "currentPriceB": round(curB, 5),
            "setup": setup,
            "pairA": pairA,
            "pairB": pairB,
            "timeframe": trade_tf,
            "hasActiveCycle": True,
            "totalOpenTrades": len(t_list) // 2 if len(t_list) >= 2 else len(t_list),
            "totalTradesCount": len(t_list),
            "totalMargin": round(tot_margin, 2),
            "marginA": round(tot_marginA, 2),
            "marginB": round(tot_marginB, 2),
            "pnlA": round(pnlA, 2),
            "pnlB": round(pnlB, 2),
            "totalPnl": round(tot_pnl, 2),
            "returnPct": round(ret_pct, 2),
            "dirA": dirA,
            "dirB": dirB,
            "direction": dir_text,
            "firstEntryDate": open_dates[0] if open_dates else "",
            "lastEntryDate": open_dates[-1] if open_dates else "",
            "hasCoverageA": hasCoverageA,
            "hasCoverageB": hasCoverageB,
            "coverageSizeA": cobSizeA,
            "coverageSizeB": cobSizeB,
            "coverageMarginA": round(cobMarginA, 2),
            "coverageMarginB": round(cobMarginB, 2),
            "coveragePnlA": round(cobPnlA, 2),
            "coveragePnlB": round(cobPnlB, 2),
            "coverageReturnPctA": round(cobReturnPctA, 2),
            "coverageReturnPctB": round(cobReturnPctB, 2),
            "coverageDirA": cobDirA,
            "coverageDirB": cobDirB,
            "coverageTypeA": cobTypeA,
            "coverageTypeB": cobTypeB,
            "trades": trade_items,
            "entryGroups": entry_groups
        })
        
    return results




_balance_global_cache: Dict[Any, Tuple[float, Dict[str, Any]]] = {}


@router.get("/trades/balance-global")
def getBalanceGeneralGlobal(idUsuario: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Calcula y consolida el Balance General Global de todas las cuentas administradas por el usuario:
    - Encabezado: Disponible para operar, Balance, PNL no realizado, % Margen, Margen total.
    - Tabla principal: Totales por Par y Dirección (con precio promedio ponderado de apertura, precio actual y margen).
    - Subtabla: Detalle independiente de posiciones por TicketID.
    Usa caché corto de 4 segundos por usuario para evitar recalcular todas las cuentas en refrescos simultáneos.
    """
    from sqlalchemy import text

    now_bg = time.time()
    bg_cached = _balance_global_cache.get(idUsuario)
    if bg_cached and (now_bg - bg_cached[0] < 4.0):
        return bg_cached[1]

    # 1. Determinar cuentas administradas estrictamente por el usuario solicitado (SOLO CUENTAS ACTIVAS)
    account_ids = []
    if idUsuario is not None:
        rows_uc = db.execute(
            text("""
                SELECT uc.idCuenta 
                FROM usuarioCuenta uc
                JOIN cuenta c ON uc.idCuenta = c.idCuenta
                WHERE uc.idUsuario = :u 
                  AND uc.activo = 1 
                  AND c.Activo = 1
            """),
            {"u": idUsuario}
        ).fetchall()
        account_ids = [r[0] for r in rows_uc]
    else:
        rows_c = db.execute(text("SELECT idCuenta FROM cuenta WHERE Activo = 1")).fetchall()
        account_ids = [r[0] for r in rows_c]

    if not account_ids:
        return {
            "summary": {
                "disponible": 0.0,
                "balance": 0.0,
                "pnl": 0.0,
                "porcentajeMargen": 0.0,
                "margen": 0.0
            },
            "totalesPorPar": []
        }

    # 2. Consultar balance total de las cuentas activas
    id_list_str = ",".join(map(str, account_ids))
    sql_cap = text(f"SELECT idCuenta, Nombre, Capital FROM cuenta WHERE idCuenta IN ({id_list_str}) AND Activo = 1")
    accounts = db.execute(sql_cap).fetchall()
    total_balance = sum(float(a.Capital or 0.0) for a in accounts)

    # 3. Consultar todas las posiciones abiertas de cuentas activas
    sql_trades = text(f"""
        SELECT t.idTrade, t.idCuenta, c.Nombre as nombreCuenta, t.strategy, t.setup, t.symbol, t.direction, 
               t.size, t.entryPrice, t.margin_used, t.ticketId, t.openTime
        FROM trades t
        JOIN cuenta c ON t.idCuenta = c.idCuenta
        WHERE t.status = 'OPEN' 
          AND t.idCuenta IN ({id_list_str})
          AND c.Activo = 1
        ORDER BY t.symbol ASC, t.strategy ASC, t.direction ASC, t.idTrade ASC
    """)
    open_trades = db.execute(sql_trades).fetchall()

    if not open_trades:
        return {
            "summary": {
                "disponible": round(total_balance, 2),
                "balance": round(total_balance, 2),
                "pnl": 0.0,
                "porcentajeMargen": 0.0,
                "margen": 0.0
            },
            "totalesPorPar": []
        }

    # 4. Obtener precios actuales y especificaciones de símbolos
    sym_cache = {}
    for t in open_trades:
        sym = t.symbol
        t_idc_key = getattr(t, "idCuenta", None)
        cache_key = (sym, t_idc_key)
        if cache_key not in sym_cache:
            px = get_broker_live_price(sym, idCuenta=t_idc_key, db=db)
            clean = sym.replace("/", "").upper()
            row_s = db.execute(text("SELECT quote_currency, pip, margen FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
            if not row_s:
                row_s = db.execute(text("SELECT quote_currency, pip, margen FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
            
            qc = str(row_s[0]).upper() if row_s and row_s[0] else ("JPY" if "JPY" in sym else ("MXN" if "MXN" in sym else "USD"))
            pip = float(row_s[1]) if row_s and row_s[1] is not None and float(row_s[1]) > 0 else (0.01 if "JPY" in sym else 0.0001)
            raw_mf = float(row_s[2]) if row_s and row_s[2] is not None else 0.01
            mf = raw_mf / 100.0 if raw_mf >= 0.05 else raw_mf

            if px is None:
                row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
                if not row_c:
                    row_c = db.execute(text("SELECT closePrice FROM stockprices WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY priceDate DESC LIMIT 1"), {"s": clean}).fetchone()
                px = float(row_c[0]) if row_c and row_c[0] else None

            sym_cache[cache_key] = {"px": px, "qc": qc, "pip": pip, "mf": mf}

    # 5. Calcular PnL y Margen por posición y agrupar por (PAR, Dirección)
    groups = {}
    total_pnl = 0.0
    total_margin = 0.0

    for t in open_trades:
        sym = t.symbol
        d = str(t.direction).upper()
        sz = float(t.size or 0.0)
        entry = float(t.entryPrice or 0.0)
        
        s_info = sym_cache[(sym, getattr(t, "idCuenta", None))]
        cur_px = s_info["px"] if s_info["px"] is not None else entry
        pip_sz = s_info["pip"]
        qc = s_info["qc"]
        mf = s_info["mf"]

        mg = float(t.margin_used or 0.0)
        if mg <= 0.0:
            if sym.startswith("USD/"):
                mg = round(sz * mf, 2)
            else:
                mg = round(sz * cur_px * mf, 2)

        is_long = "LARG" in d or "BUY" in d or "LONG" in d
        dir_label = "COMPRA" if is_long else "VENTA"
        strat = str(getattr(t, 'strategy', None) or "RATIO").strip()

        # Checar si proviene de Excent Capital
        t_idc = getattr(t, "idCuenta", None)
        t_ticket = str(getattr(t, "ticketId", "") or "").strip()
        ep = None
        if t_idc and t_ticket:
            pos_map = get_excent_positions_map(t_idc, db)
            ep = pos_map.get(t_ticket)

        if ep:
            if ep.get("currentPrice"):
                cur_px = ep["currentPrice"]
            pnl = round(float(ep.get("netProfit", 0.0)), 2)
            if ep.get("marginRequired") is not None and ep["marginRequired"] > 0:
                mg = float(ep["marginRequired"])
        else:
            # Cálculo centralizado de PnL no realizado (Balance General Global)
            pnl, pips, pip_val_usd, _mov = calculate_unrealized_pnl(
                symbol=sym,
                direction=d,
                entry_price=entry,
                current_price=cur_px,
                size=sz,
                pip_size=pip_sz
            )
        total_pnl += pnl
        total_margin += mg

        group_key = (sym, dir_label, strat)
        if group_key not in groups:
            clean_strat = strat.replace(" ", "_").replace("/", "_")
            groups[group_key] = {
                "id": f"{sym.replace('/', '_')}_{clean_strat}_{dir_label}",
                "par": sym,
                "estrategia": strat,
                "direccion": dir_label,
                "total_size": 0.0,
                "weighted_entry_sum": 0.0,
                "pnl_sum": 0.0,
                "margin_sum": 0.0,
                "cur_px": cur_px,
                "tickets": []
            }
        g = groups[group_key]
        g["total_size"] += sz
        g["weighted_entry_sum"] += (sz * entry)
        g["pnl_sum"] += pnl
        g["margin_sum"] += mg
        g["tickets"].append({
            "idTrade": t.idTrade,
            "cuenta": t.nombreCuenta,
            "idCuenta": t.idCuenta,
            "estrategia": strat,
            "setup": str(t.setup).strip() if getattr(t, 'setup', None) else "—",
            "ticketId": str(t.ticketId) if t.ticketId else "—",
            "par": sym,
            "direccion": dir_label,
            "cantidad": sz,
            "pnlNoRealizado": pnl,
            "pxApertura": entry,
            "pxActual": cur_px,
            "margen": mg
        })

    calculated_balance = total_balance + total_margin
    equity = calculated_balance + total_pnl
    disponible = equity - total_margin
    porcentaje_margen = (equity / total_margin * 100.0) if total_margin > 0 else 0.0

    totales_por_par = []
    for k, g in groups.items():
        avg_entry = round(g["weighted_entry_sum"] / g["total_size"], 5) if g["total_size"] > 0 else 0.0
        totales_por_par.append({
            "id": g["id"],
            "par": g["par"],
            "estrategia": g.get("estrategia", "—"),
            "direccion": g["direccion"],
            "cantidad": round(g["total_size"], 2),
            "pnlNoRealizado": round(g["pnl_sum"], 2),
            "pxApertura": avg_entry,
            "pxActual": round(g["cur_px"], 5),
            "margen": round(g["margin_sum"], 2),
            "tickets": g["tickets"]
        })

    totales_por_par.sort(key=lambda x: (x["par"], x["direccion"]))

    bg_result = {
        "summary": {
            "disponible": round(disponible, 2),
            "balance": round(calculated_balance, 2),
            "pnl": round(total_pnl, 2),
            "porcentajeMargen": round(porcentaje_margen, 1),
            "margen": round(total_margin, 2)
        },
        "totalesPorPar": totales_por_par
    }
    _balance_global_cache[idUsuario] = (time.time(), bg_result)
    return bg_result


@router.get("/trades/hechos-ratio/{idCuenta}")
def getRatioHechos(idCuenta: int, setup: str = Query(...), db: Session = Depends(get_db)):
    """
    Obtiene todos los hechos (operaciones ejecutadas) que corresponden a un ratio específico,
    ordenados estrictamente por par (símbolo) y por fecha de apertura (openTime).
    Calcula precio actual de mercado y PnL flotante para operaciones en curso (OPEN).
    """
    from urllib.parse import unquote
    from sqlalchemy import text

    setup_decoded = _normalize_ratio_setup(unquote(setup).strip())
    parts = [p.strip() for p in setup_decoded.split("-") if p.strip()]
    if len(parts) < 2:
        return {"summary": {}, "hechos": []}

    pairA = parts[0]
    pairB = parts[1]
    setupAB = f"{pairA} - {pairB}"
    setupBA = f"{pairB} - {pairA}"
    cleanAB = setupAB.replace(" ", "")
    cleanBA = setupBA.replace(" ", "")

    sql = text("""
        SELECT idTrade, idCuenta, strategy, setup, symbol, status, direction, 
               intervalo, pnl, candleTime, openTime, closeTime, size, 
               entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven, 
               commission, margin_used, ticketId
        FROM trades
        WHERE idCuenta = :idc 
          AND (
            TRIM(REPLACE(setup, ' Cobertura', '')) IN (:sAB, :sBA)
            OR REPLACE(TRIM(REPLACE(setup, ' Cobertura', '')), ' ', '') IN (:cleanAB, :cleanBA)
          )
        ORDER BY symbol ASC, COALESCE(openTime, candleTime) ASC, idTrade ASC
    """)
    rows = db.execute(sql, {
        "idc": idCuenta,
        "sAB": setupAB,
        "sBA": setupBA,
        "cleanAB": cleanAB,
        "cleanBA": cleanBA
    }).fetchall()

    if not rows:
        return {
            "summary": {
                "setup": setupAB,
                "pairA": pairA,
                "pairB": pairB,
                "totalHechos": 0,
                "openHechos": 0,
                "closedHechos": 0,
                "totalMargin": 0.0,
                "totalPnl": 0.0,
                "pnlOpen": 0.0,
                "pnlClosed": 0.0,
                "totalSizeA": 0.0,
                "totalSizeB": 0.0,
                "firstEntryDate": "",
                "lastEntryDate": ""
            },
            "hechos": []
        }

    sym_cache = {}
    symbols_present = set(r.symbol for r in rows)
    symbols_present.add(pairA)
    symbols_present.add(pairB)

    excent_positions_hechos = get_excent_positions_map(idCuenta, db) if idCuenta else {}

    def get_sym_data(sym):
        clean = sym.replace("/", "").upper()
        live_price = get_broker_live_price(sym, idCuenta=idCuenta, db=db)
        row_s = db.execute(text("SELECT quote_currency, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
        if not row_s:
            row_s = db.execute(text("SELECT quote_currency, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
            
        quote_curr = str(row_s[0]).upper() if row_s and row_s[0] else ("JPY" if "JPY" in sym else ("MXN" if "MXN" in sym else "USD"))
        pip_size = float(row_s[1]) if row_s and row_s[1] is not None and float(row_s[1]) > 0 else (0.01 if "JPY" in sym else 0.0001)
        
        if live_price is not None:
            return float(live_price), quote_curr, pip_size
            
        row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
        if not row_c:
            row_c = db.execute(text("SELECT closePrice FROM stockprices WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY priceDate DESC LIMIT 1"), {"s": clean}).fetchone()
            
        cur_close = float(row_c[0]) if row_c and row_c[0] else 1.0
        return cur_close, quote_curr, pip_size

    for s in symbols_present:
        sym_cache[s] = get_sym_data(s)

    items = []
    tot_margin = 0.0
    tot_pnl = 0.0
    pnl_open = 0.0
    pnl_closed = 0.0
    open_count = 0
    closed_count = 0
    tot_size_A = 0.0
    tot_size_B = 0.0

    for r in rows:
        sym = r.symbol
        st = str(r.status).upper() if r.status else "OPEN"
        is_open = (st == "OPEN")
        direction = str(r.direction).upper() if r.direction else "LARGO"
        is_long = "LARG" in direction or "BUY" in direction or "LONG" in direction
        size = float(r.size or 0)
        entry = float(r.entryPrice or 0)
        margin = float(r.margin_used or 0)
        comm = float(r.commission or 0)

        cur_px, qc, pip_sz = sym_cache.get(sym, (entry, "USD", 0.0001))

        if is_open:
            open_count += 1
            t_ticket = str(getattr(r, "ticketId", "") or "").strip()
            ep_ex = excent_positions_hechos.get(t_ticket) if (excent_positions_hechos and t_ticket) else None
            if ep_ex:
                if ep_ex.get("currentPrice"):
                    cur_px = float(ep_ex["currentPrice"])
                calc_pnl = round(float(ep_ex.get("netProfit", 0.0)), 2)
                if ep_ex.get("marginRequired") is not None and ep_ex["marginRequired"] > 0:
                    margin = float(ep_ex["marginRequired"])
            else:
                # Cálculo centralizado de PnL no realizado (Hechos del Ratio)
                calc_pnl, pips, pip_val_usd, _mov = calculate_unrealized_pnl(
                    symbol=sym,
                    direction=r.direction,
                    entry_price=entry,
                    current_price=cur_px,
                    size=size,
                    pip_size=pip_sz
                )
            tot_margin += margin
            pnl_open += calc_pnl
            exit_px = None
        else:
            closed_count += 1
            calc_pnl = float(r.pnl or 0)
            pnl_closed += calc_pnl
            exit_px = float(r.exitPrice) if r.exitPrice is not None else None

        tot_pnl += calc_pnl

        if sym == pairA:
            tot_size_A += size
        elif sym == pairB:
            tot_size_B += size

        ot_str = r.openTime.strftime("%Y-%m-%d %H:%M:%S") if (r.openTime and hasattr(r.openTime, "strftime")) else (str(r.openTime) if r.openTime else (str(r.candleTime) if r.candleTime else ""))
        ct_str = r.closeTime.strftime("%Y-%m-%d %H:%M:%S") if (r.closeTime and hasattr(r.closeTime, "strftime")) else (str(r.closeTime) if r.closeTime else "")

        items.append({
            "idTrade": r.idTrade,
            "idCuenta": r.idCuenta,
            "strategy": r.strategy or "",
            "setup": r.setup or setupAB,
            "symbol": sym,
            "status": st,
            "direction": "LARGO" if is_long else "CORTO",
            "intervalo": r.intervalo or "",
            "size": size,
            "entryPrice": entry,
            "exitPrice": exit_px,
            "currentPrice": round(cur_px, 5) if cur_px is not None else None,
            "marginUsed": margin,
            "pnl": calc_pnl,
            "commission": comm,
            "netPnl": round(calc_pnl - comm, 2),
            "ticketId": str(r.ticketId or ""),
            "openTime": ot_str,
            "closeTime": ct_str,
            "isWin": (calc_pnl >= 0),
            "isCobertura": bool(r.strategy and "COBERTURA" in str(r.strategy).upper())
        })

    summary = {
        "setup": setupAB,
        "pairA": pairA,
        "pairB": pairB,
        "totalHechos": len(items),
        "openHechos": open_count,
        "closedHechos": closed_count,
        "totalMargin": round(tot_margin, 2),
        "totalPnl": round(tot_pnl, 2),
        "pnlOpen": round(pnl_open, 2),
        "pnlClosed": round(pnl_closed, 2),
        "totalSizeA": tot_size_A,
        "totalSizeB": tot_size_B,
        "firstEntryDate": items[0]["openTime"] if items else "",
        "lastEntryDate": items[-1]["openTime"] if items else ""
    }

    return {"summary": summary, "hechos": items}



class CrearCuentaRequest(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario al que se asociará la cuenta")
    nombre: str = Field(..., description="Nombre de la cuenta")
    correo: Optional[str] = Field(None, description="Correo electrónico asociado a la cuenta")
    activo: Optional[bool] = Field(True, description="Estado activo de la cuenta")
    capital: Optional[float] = Field(300.0, description="Capital de la cuenta")
    ganancia: Optional[float] = Field(15.0, description="Porcentaje de ganancia")
    riesgoPorOperacion: Optional[float] = Field(3.0, description="Porcentaje de riesgo por operación")
    comision: Optional[float] = Field(0.0, description="Comisión cobrada por administración y manejo de cuenta")
    concentradora: Optional[bool] = Field(False, description="Indica si la cuenta es concentradora (true/false)")
    indicadorMargen: Optional[float] = Field(200.0, description="Indicador de margen requerido (default 200%)")
    pctConservador: Optional[float] = Field(40.0, description="Porcentaje perfil Conservador (Riesgo Bajo)")
    pctModerado: Optional[float] = Field(30.0, description="Porcentaje perfil Moderado (Riesgo Medio)")
    pctAgresivo: Optional[float] = Field(30.0, description="Porcentaje perfil Agresivo (Riesgo Alto)")
    pctBlindaje: Optional[float] = Field(30.0, description="Porcentaje de capital reservado como blindaje")
    porcentajePerdida: Optional[float] = Field(1.5, description="Porcentaje máximo de pérdida semanal por emisora (%)")

@router.post("/cuentas/crear")
def crearNuevaCuenta(payload: CrearCuentaRequest, db: Session = Depends(get_db)):
    """
    Crea una nueva cuenta en la tabla cuenta y la asocia en usuarioCuenta al usuario especificado.
    """
    try:
        nombre_clean = payload.nombre.strip() if payload.nombre else ""
        if not nombre_clean:
            raise HTTPException(status_code=400, detail="El nombre de la cuenta no puede estar vacío.")

        c = float(payload.pctConservador if payload.pctConservador is not None else 40.0)
        m = float(payload.pctModerado if payload.pctModerado is not None else 30.0)
        a = float(payload.pctAgresivo if payload.pctAgresivo is not None else 30.0)
        b_pct = max(0.0, min(95.0, float(payload.pctBlindaje if payload.pctBlindaje is not None else 30.0)))
        loss_pct = max(0.0, min(100.0, float(payload.porcentajePerdida if payload.porcentajePerdida is not None else 1.5)))
        sum_pct = round(c + m + a, 2)
        if abs(sum_pct - 100.0) > 0.05:
            raise HTTPException(
                status_code=400,
                detail=f"La suma del perfil de inversionista debe ser exactamente 100% (Conservador: {c}%, Moderado: {m}%, Agresivo: {a}% = {sum_pct}%)."
            )

        nueva_cuenta = Cuenta(
            Nombre=nombre_clean,
            correo=payload.correo.strip() if payload.correo and payload.correo.strip() else None,
            Activo=1 if payload.activo else 0,
            Capital=0.0,  # El capital inicial siempre es 0.0; se fondea exclusivamente mediante depósitos
            ganancia=payload.ganancia,
            riesgoPorOperacion=payload.riesgoPorOperacion,
            comision=payload.comision if payload.comision is not None else 0.0,
            Concentradora=1 if payload.concentradora else 0,
            indicadorMargen=payload.indicadorMargen if payload.indicadorMargen is not None else 200.0,
            pctConservador=c,
            pctModerado=m,
            pctAgresivo=a,
            pctBlindaje=b_pct,
            porcentajePerdida=loss_pct
        )
        db.add(nueva_cuenta)
        db.commit()
        db.refresh(nueva_cuenta)

        logger.info(f"✅ Nueva cuenta creada en BD: idCuenta={nueva_cuenta.idCuenta}, Nombre={nueva_cuenta.Nombre}")

        # Registrar saldo inicial en saldoCuentaMensual desde la creación de la cuenta
        try:
            registrarSaldoCreacionCuenta(db, nueva_cuenta.idCuenta, float(nueva_cuenta.Capital or 0.0))
        except Exception as exSaldo:
            logger.error(f"Error registrando saldo inicial para nueva cuenta #{nueva_cuenta.idCuenta}: {exSaldo}")

        # Asociar en usuarioCuenta
        nueva_relacion = UsuarioCuenta(
            idUsuario=payload.idUsuario,
            idCuenta=nueva_cuenta.idCuenta,
            activo=1 if payload.activo else 0,
            createdAt=datetime.utcnow()
        )
        db.add(nueva_relacion)
        db.commit()
        db.refresh(nueva_relacion)

        logger.info(f"✅ Cuenta {nueva_cuenta.idCuenta} asociada al usuario {payload.idUsuario} en usuarioCuenta")

        return {
            "status": "success",
            "message": "Cuenta creada y asociada exitosamente",
            "idCuenta": nueva_cuenta.idCuenta,
            "nombre": nueva_cuenta.Nombre,
            "correo": nueva_cuenta.correo or "",
            "capital": nueva_cuenta.Capital,
            "activo": bool(nueva_cuenta.Activo),
            "ganancia": nueva_cuenta.ganancia,
            "riesgoPorOperacion": nueva_cuenta.riesgoPorOperacion,
            "comision": nueva_cuenta.comision,
            "concentradora": bool(nueva_cuenta.Concentradora),
            "pctConservador": nueva_cuenta.pctConservador,
            "pctModerado": nueva_cuenta.pctModerado,
            "pctAgresivo": nueva_cuenta.pctAgresivo,
            "pctBlindaje": getattr(nueva_cuenta, "pctBlindaje", 30.0),
            "porcentajePerdida": float(getattr(nueva_cuenta, "porcentajePerdida", 1.5) if getattr(nueva_cuenta, "porcentajePerdida", None) is not None else 1.5)
        }
    except HTTPException as he:
        raise he
    except Exception as e:
        db.rollback()
        logger.error(f"Error al crear nueva cuenta: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

class EditarCuentaRequest(BaseModel):
    idCuenta: int = Field(..., description="ID de la cuenta a modificar")
    idUsuario: Optional[int] = Field(None, description="ID del usuario asignado a la cuenta")
    nombre: Optional[str] = Field(None, description="Nombre de la cuenta")
    correo: Optional[str] = Field(None, description="Correo electrónico asociado a la cuenta")
    activo: Optional[bool] = Field(None, description="Estado activo de la cuenta")
    capital: Optional[float] = Field(None, description="Capital de la cuenta")
    ganancia: Optional[float] = Field(None, description="Porcentaje de ganancia")
    riesgoPorOperacion: Optional[float] = Field(None, description="Porcentaje de riesgo por operación")
    comision: Optional[float] = Field(None, description="Comisión cobrada por administración y manejo de cuenta")
    concentradora: Optional[bool] = Field(None, description="Indica si la cuenta es concentradora (true/false)")
    indicadorMargen: Optional[float] = Field(None, description="Indicador de margen requerido")
    pctConservador: Optional[float] = Field(None, description="Porcentaje perfil Conservador (Riesgo Bajo)")
    pctModerado: Optional[float] = Field(None, description="Porcentaje perfil Moderado (Riesgo Medio)")
    pctAgresivo: Optional[float] = Field(None, description="Porcentaje perfil Agresivo (Riesgo Alto)")
    pctBlindaje: Optional[float] = Field(None, description="Porcentaje de capital reservado como blindaje")
    porcentajePerdida: Optional[float] = Field(None, description="Porcentaje máximo de pérdida semanal por emisora (%)")

@router.get("/cuentas/has-concentradora")
def hasConcentradora(excludeId: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Verifica si existe alguna cuenta con concentradora = True (opcionalmente excluyendo excludeId).
    """
    try:
        query = db.query(Cuenta).filter(Cuenta.Concentradora == 1)
        if excludeId is not None:
            query = query.filter(Cuenta.idCuenta != excludeId)
        count = query.count()
        return {"hasConcentradora": count > 0}
    except Exception as e:
        logger.error(f"Error al verificar cuenta concentradora: {e}")
        return {"hasConcentradora": False}

@router.get("/cuentas/{idCuenta}")
def getCuentaDetalle(idCuenta: int, db: Session = Depends(get_db)):
    """
    Obtiene los detalles completos de una cuenta por su ID junto con el usuario asignado.
    """
    cuenta = db.query(Cuenta).filter(Cuenta.idCuenta == idCuenta).first()
    if not cuenta:
        raise HTTPException(status_code=404, detail="Cuenta no encontrada.")
    uc = (
        db.query(UsuarioCuenta.idUsuario, Usuario.username, Usuario.nombre, Usuario.apellidoPaterno)
        .outerjoin(Usuario, Usuario.idUsuario == UsuarioCuenta.idUsuario)
        .filter(UsuarioCuenta.idCuenta == idCuenta)
        .first()
    )
    uid = uc[0] if uc else None
    uname = uc[1] if uc else None
    unom = (f"{uc[2] or ''} {uc[3] or ''}".strip() or uname) if uc and uc[1] else "Sin Asignar"

    return {
        "idCuenta": cuenta.idCuenta,
        "nombre": cuenta.Nombre,
        "correo": getattr(cuenta, "correo", "") or "",
        "capital": float(cuenta.Capital or 0.0),
        "activo": bool(cuenta.Activo),
        "ganancia": float(cuenta.ganancia or 0.0),
        "riesgoPorOperacion": float(cuenta.riesgoPorOperacion or 3.0),
        "comision": float(cuenta.comision or 0.0),
        "concentradora": bool(cuenta.Concentradora),
        "indicadorMargen": float(getattr(cuenta, "indicadorMargen", 200.0) or 200.0),
        "pctConservador": float(cuenta.pctConservador if getattr(cuenta, "pctConservador", None) is not None else 40.0),
        "pctModerado": float(cuenta.pctModerado if getattr(cuenta, "pctModerado", None) is not None else 30.0),
        "pctAgresivo": float(cuenta.pctAgresivo if getattr(cuenta, "pctAgresivo", None) is not None else 30.0),
        "pctBlindaje": float(getattr(cuenta, "pctBlindaje", 30.0) if getattr(cuenta, "pctBlindaje", None) is not None else 30.0),
        "porcentajePerdida": float(getattr(cuenta, "porcentajePerdida", 1.5) if getattr(cuenta, "porcentajePerdida", None) is not None else 1.5),
        "idUsuario": uid,
        "username": uname,
        "nombreUsuario": unom
    }

@router.get("/cuentas/{idCuenta}/margin-health")
def getCuentaMarginHealth(idCuenta: int, db: Session = Depends(get_db)):
    """
    Obtiene el estado de salud y métricas consolidadas de margen para la cuenta,
    abarcando TODAS las operaciones abiertas (Ratios, Rider, Sniper, etc.).
    """
    from backend.services.trade_executor import check_account_margin_health, check_bucket_margin_budget
    from backend.services.microRatio import fetchAccountData
    accountData = fetchAccountData(db, idCuenta)
    capital = float(accountData.get("capital", 0.0))
    canOperate, marginInd, totalMargin, equity, minMarginReq = check_account_margin_health(
        db, idCuenta, capital
    )
    totalFloatingPnl = round(equity - capital, 2)
    indDiv = (minMarginReq / 100.0) if minMarginReq > 0 else 2.0
    globalFreeMargin = round(max(0.0, (equity / indDiv) - totalMargin), 2) if canOperate else 0.0

    buckets_out = {}
    pct_blindaje = 30.0
    operable_equity = 0.0
    max_operable_margin = 0.0
    for b_key, rep_strat in (("CONSERVADOR", "RATIO"), ("MODERADO", "RIDER"), ("AGRESIVO", "SNIPER")):
        _, b_info = check_bucket_margin_budget(db, idCuenta, rep_strat, 0.0, equity, minMarginReq)
        pct_blindaje = b_info["pctBlindaje"]
        operable_equity = b_info["operableEquity"]
        max_operable_margin = b_info["maxOperableMargin"]
        b_free = max(0.0, b_info["bucketMaxMargin"] - b_info["bucketUsedMargin"])
        b_avail = round(min(globalFreeMargin, b_free), 2) if canOperate else 0.0
        buckets_out[b_key] = {
            "pct": b_info["bucketPct"],
            "used": b_info["bucketUsedMargin"],
            "max": b_info["bucketMaxMargin"],
            "available": b_avail,
            "canOperate": bool(canOperate and b_avail > 0.0)
        }

    return {
        "idCuenta": idCuenta,
        "capital": capital,
        "totalMargin": round(totalMargin, 2),
        "equity": round(equity, 2),
        "floatingPnl": totalFloatingPnl,
        "marginIndicator": round(marginInd, 1),
        "minMarginRequired": round(minMarginReq, 1),
        "canOperate": canOperate,
        "pctBlindaje": pct_blindaje,
        "operableEquity": operable_equity,
        "maxOperableMargin": max_operable_margin,
        "globalFreeMargin": globalFreeMargin,
        "buckets": buckets_out
    }

@router.post("/cuentas/editar")
def editarCuenta(payload: EditarCuentaRequest, db: Session = Depends(get_db)):
    """
    Actualiza los datos operativos de una cuenta en la tabla cuenta.
    """
    try:
        cuenta = db.query(Cuenta).filter(Cuenta.idCuenta == payload.idCuenta).first()
        if not cuenta:
            raise HTTPException(status_code=404, detail="Cuenta no encontrada.")

        # Validar porcentajes si se envían
        c = float(payload.pctConservador if payload.pctConservador is not None else (cuenta.pctConservador if cuenta.pctConservador is not None else 40.0))
        m = float(payload.pctModerado if payload.pctModerado is not None else (cuenta.pctModerado if cuenta.pctModerado is not None else 30.0))
        a = float(payload.pctAgresivo if payload.pctAgresivo is not None else (cuenta.pctAgresivo if cuenta.pctAgresivo is not None else 30.0))
        if any(p is not None for p in [payload.pctConservador, payload.pctModerado, payload.pctAgresivo]):
            sum_pct = round(c + m + a, 2)
            if abs(sum_pct - 100.0) > 0.05:
                raise HTTPException(
                    status_code=400,
                    detail=f"La suma del perfil de inversionista debe ser exactamente 100% (Conservador: {c}%, Moderado: {m}%, Agresivo: {a}% = {sum_pct}%)."
                )
            cuenta.pctConservador = c
            cuenta.pctModerado = m
            cuenta.pctAgresivo = a
        if payload.pctBlindaje is not None:
            cuenta.pctBlindaje = max(0.0, min(95.0, float(payload.pctBlindaje)))
        if payload.porcentajePerdida is not None:
            cuenta.porcentajePerdida = max(0.0, min(100.0, float(payload.porcentajePerdida)))

        if payload.nombre is not None and payload.nombre.strip():
            cuenta.Nombre = payload.nombre.strip()
        if payload.correo is not None:
            cuenta.correo = payload.correo.strip() if payload.correo.strip() else None
        if payload.activo is not None:
            new_a = 1 if payload.activo else 0
            if new_a == 0:
                open_cnt = int(
                    db.execute(
                        text("SELECT COUNT(*) FROM trades WHERE idCuenta = :c AND status = 'OPEN'"),
                        {"c": cuenta.idCuenta},
                    ).scalar() or 0
                )
                if open_cnt > 0:
                    raise HTTPException(
                        status_code=400,
                        detail=f"No se puede desactivar la cuenta '{cuenta.Nombre}': tiene {open_cnt} posición(es) abierta(s). Cierre todas las posiciones primero.",
                    )
            cuenta.Activo = new_a
            db.execute(
                text("UPDATE usuarioCuenta SET activo = :a WHERE idCuenta = :c"),
                {"a": new_a, "c": cuenta.idCuenta}
            )
        # El capital no se actualiza desde edición directa; se actualiza exclusivamente mediante depósitos y retiros
        # if payload.capital is not None:
        #     cuenta.Capital = payload.capital
        if payload.ganancia is not None:
            cuenta.ganancia = payload.ganancia
        if payload.riesgoPorOperacion is not None:
            cuenta.riesgoPorOperacion = payload.riesgoPorOperacion
        if payload.comision is not None:
            cuenta.comision = payload.comision
        if payload.concentradora is not None:
            cuenta.Concentradora = 1 if payload.concentradora else 0
        if payload.indicadorMargen is not None:
            cuenta.indicadorMargen = float(payload.indicadorMargen)
        if payload.idUsuario is not None and payload.idUsuario > 0:
            uc_entry = db.query(UsuarioCuenta).filter(UsuarioCuenta.idCuenta == cuenta.idCuenta).first()
            if uc_entry:
                uc_entry.idUsuario = payload.idUsuario
            else:
                db.add(UsuarioCuenta(idUsuario=payload.idUsuario, idCuenta=cuenta.idCuenta, activo=True))

        db.commit()
        db.refresh(cuenta)

        logger.info(f"✅ Cuenta {cuenta.idCuenta} ({cuenta.Nombre}) actualizada exitosamente en BD.")

        return {
            "status": "success",
            "message": "Cuenta actualizada exitosamente",
            "idCuenta": cuenta.idCuenta,
            "nombre": cuenta.Nombre,
            "correo": getattr(cuenta, "correo", "") or "",
            "capital": float(cuenta.Capital or 0.0),
            "activo": bool(cuenta.Activo),
            "ganancia": float(cuenta.ganancia or 0.0),
            "riesgoPorOperacion": float(cuenta.riesgoPorOperacion or 3.0),
            "comision": float(cuenta.comision or 0.0),
            "concentradora": bool(cuenta.Concentradora),
        "concentradora": bool(cuenta.Concentradora)
        }
    except HTTPException as he:
        raise he
    except Exception as e:
        db.rollback()
        logger.error(f"Error al editar cuenta {payload.idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

class UsuarioCuentaAssign(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: int = Field(..., description="ID de la cuenta a asociar")
    activo: Optional[bool] = Field(True, description="Estado de la asignación")

class UsuarioCuentaDelete(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: int = Field(..., description="ID de la cuenta a desasociar")

@router.get("/usuario-cuentas/{idUsuario}")
def getUsuarioCuentas(idUsuario: int, db: Session = Depends(get_db)):
    """
    Obtiene todas las cuentas asociadas y administradas por un usuario específico.
    """
    relaciones = (
        db.query(UsuarioCuenta, Cuenta)
        .join(Cuenta, UsuarioCuenta.idCuenta == Cuenta.idCuenta)
        .filter(UsuarioCuenta.idUsuario == idUsuario)
        .all()
    )
    return [
        {
            "idUsuarioCuenta": uc.idUsuarioCuenta,
            "idUsuario": uc.idUsuario,
            "idCuenta": c.idCuenta,
            "nombreCuenta": c.Nombre,
            "correo": getattr(c, "correo", "") or "",
            "capital": float(c.Capital or 0.0),
            "comision": float(getattr(c, "comision", 0.0) or 0.0),
            "activo": bool(uc.activo and c.Activo),
            "concentradora": bool(getattr(c, "Concentradora", False) or False),
            "riesgoPorOperacion": float(getattr(c, "riesgoPorOperacion", 1.0) or 1.0),
            "porcentajePerdida": float(getattr(c, "porcentajePerdida", 1.5) if getattr(c, "porcentajePerdida", None) is not None else 1.5),
            "createdAt": uc.createdAt
        }
        for uc, c in relaciones
    ]

@router.post("/usuario-cuentas/asignar")
def asignarUsuarioCuenta(payload: UsuarioCuentaAssign, db: Session = Depends(get_db)):
    """
    Asocia una cuenta a un usuario (UPSERT en usuarioCuenta).
    """
    try:
        relacion = db.query(UsuarioCuenta).filter(
            UsuarioCuenta.idUsuario == payload.idUsuario,
            UsuarioCuenta.idCuenta == payload.idCuenta
        ).first()
        if relacion:
            if not payload.activo:
                open_cnt = int(
                    db.execute(
                        text("SELECT COUNT(*) FROM trades WHERE idCuenta = :c AND status = 'OPEN'"),
                        {"c": payload.idCuenta},
                    ).scalar() or 0
                )
                if open_cnt > 0:
                    raise HTTPException(
                        status_code=400,
                        detail=f"No se puede desactivar la cuenta #{payload.idCuenta}: tiene {open_cnt} posición(es) abierta(s). Cierre todas las posiciones primero.",
                    )
            relacion.activo = payload.activo
            db.commit()
            db.refresh(relacion)
            logger.info(f"Relación usuarioCuenta actualizada: Usuario {payload.idUsuario} -> Cuenta {payload.idCuenta} (activo={payload.activo})")
            return {"status": "success", "message": "Asignación actualizada", "id": relacion.idUsuarioCuenta}
        else:
            nuevaRelacion = UsuarioCuenta(
                idUsuario=payload.idUsuario,
                idCuenta=payload.idCuenta,
                activo=payload.activo,
                createdAt=datetime.utcnow()
            )
            db.add(nuevaRelacion)
            db.commit()
            db.refresh(nuevaRelacion)
            logger.info(f"Nueva relación usuarioCuenta creada: Usuario {payload.idUsuario} -> Cuenta {payload.idCuenta}")
            return {"status": "success", "message": "Cuenta asignada exitosamente", "id": nuevaRelacion.idUsuarioCuenta}
    except Exception as e:
        db.rollback()
        logger.error(f"Error al asignar cuenta a usuario: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/usuario-cuentas/desasignar")
def desasignarUsuarioCuenta(payload: UsuarioCuentaDelete, db: Session = Depends(get_db)):
    """
    Elimina la asociación entre un usuario y una cuenta.
    """
    try:
        relacion = db.query(UsuarioCuenta).filter(
            UsuarioCuenta.idUsuario == payload.idUsuario,
            UsuarioCuenta.idCuenta == payload.idCuenta
        ).first()
        if not relacion:
            raise HTTPException(status_code=404, detail="No se encontró la asignación especificada.")
        db.delete(relacion)
        db.commit()
        logger.info(f"Relación usuarioCuenta eliminada: Usuario {payload.idUsuario} -> Cuenta {payload.idCuenta}")
        return {"status": "success", "message": "Asignación eliminada exitosamente"}
    except HTTPException as he:
        raise he
    except Exception as e:
        db.rollback()
        logger.error(f"Error al desasignar cuenta de usuario: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

def get_current_week_start_str() -> str:
    """Retorna la fecha/hora de inicio de la semana de trading vigente (Domingo 00:00:00)"""
    now = datetime.now()
    days_since_sunday = (now.weekday() + 1) % 7
    sunday_dt = (now - timedelta(days=days_since_sunday)).replace(hour=0, minute=0, second=0, microsecond=0)
    return sunday_dt.strftime("%Y-%m-%d %H:%M:%S")

@router.get("/user-ratios/{idUsuario}")
def getUserRatios(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Obtiene todos los ratios guardados para la cuenta especificada (prioritario) o usuario,
    excluyendo aquellos con borrado = True (borrados lógicamente).
    """
    if idCuenta:
        query = db.query(UserRatio).filter(
            UserRatio.idCuenta == idCuenta,
            (UserRatio.borrado == False) | (UserRatio.borrado == None)
        )
    else:
        query = db.query(UserRatio).filter(
            UserRatio.idUsuario == idUsuario,
            (UserRatio.borrado == False) | (UserRatio.borrado == None)
        )
    ratios = query.order_by(UserRatio.numerador.asc(), UserRatio.denominador.asc()).all()

    from sqlalchemy import text
    results = []

    # Para RATIO, el % G/P representa el rendimiento de las posiciones activas en curso (no cerradas)
    target_accounts = list(set([r.idCuenta for r in ratios if r.idCuenta] + ([idCuenta] if idCuenta else [])))
    active_by_setup = {}
    for acc in target_accounts:
        try:
            act_list = getActiveTradesSummary(acc, db)
            for act in act_list:
                s = act.get("setup", "")
                active_by_setup[(acc, s)] = act
                parts = s.split(" - ")
                if len(parts) == 2:
                    active_by_setup[(acc, f"{parts[1]} - {parts[0]}")] = act
        except Exception as e:
            logger.warning(f"Error cargando active trades summary para cuenta {acc}: {e}")

    # Semana vigente (Domingo 00:00:00 a Sábado 23:59:59) para % PLA semanal (P&L Acumulado / Margen Acumulado) en RATIOS
    start_week_str = get_current_week_start_str()
    weekly_ratio_stats = {}
    if target_accounts:
        try:
            wk_rows = db.execute(text("""
                SELECT cyc.idCuenta, cyc.setup,
                       COUNT(*) as closed_cycles,
                       SUM(CASE WHEN cyc.cycle_pnl > 0 THEN 1 ELSE 0 END) as win_cycles,
                       SUM(cyc.cycle_pnl) as net_pnl,
                       SUM(cyc.cycle_margin) as total_margin
                FROM (
                    SELECT idCuenta, TRIM(REPLACE(setup, ' Cobertura', '')) as setup,
                           DATE_FORMAT(closeTime, '%Y-%m-%d %H:%i') as close_bucket,
                           SUM(COALESCE(pnl, 0) - COALESCE(commission, 0)) as cycle_pnl,
                           SUM(COALESCE(margin_used, 0)) as cycle_margin
                    FROM trades
                    WHERE idCuenta IN :accs
                      AND status = 'CLOSED'
                      AND strategy IN ('RATIO', 'COBERTURA', 'COBERTURA INICIAL')
                      AND closeTime >= :wk_start
                    GROUP BY idCuenta, TRIM(REPLACE(setup, ' Cobertura', '')), DATE_FORMAT(closeTime, '%Y-%m-%d %H:%i')
                ) cyc
                GROUP BY cyc.idCuenta, cyc.setup
            """), {"accs": tuple(target_accounts), "wk_start": start_week_str}).fetchall()
            for wr in wk_rows:
                acc_k = wr[0]
                stp = str(wr[1] or "").strip()
                c_cnt = int(wr[2] or 0)
                w_cnt = int(wr[3] or 0)
                n_pnl = float(wr[4] or 0.0)
                c_mgn = float(wr[5] or 0.0)
                entry = {"closed": c_cnt, "wins": w_cnt, "pnl": n_pnl, "margin": c_mgn}
                weekly_ratio_stats[(acc_k, stp)] = entry
                parts = stp.split(" - ")
                if len(parts) == 2:
                    weekly_ratio_stats[(acc_k, f"{parts[1]} - {parts[0]}")] = entry
        except Exception as e:
            logger.warning(f"Error cargando weekly PLA/WR para RATIOS: {e}")

    for r in ratios:
        target_account = r.idCuenta or idCuenta
        s1 = f"{r.numerador} - {r.denominador}"
        s2 = f"{r.denominador} - {r.numerador}"
        act = active_by_setup.get((target_account, s1)) or active_by_setup.get((target_account, s2))

        estimated_cross_pnl = 0.0
        cross_progress_pct = 0.0
        open_margin = 0.0
        if act:
            has_open = True
            open_cnt = int(act.get("totalOpenTrades", 0) or 0)
            open_pnl = round(float(act.get("totalPnl", 0.0) or 0.0), 2)
            open_margin = round(float(act.get("totalMargin", 0.0) or 0.0), 2)
            try:
                f_min_a = float(r.fixedMinA) if getattr(r, "fixedMinA", None) is not None else None
                f_max_a = float(r.fixedMaxA) if getattr(r, "fixedMaxA", None) is not None else None
                f_min_b = float(r.fixedMinB) if getattr(r, "fixedMinB", None) is not None else None
                f_max_b = float(r.fixedMaxB) if getattr(r, "fixedMaxB", None) is not None else None
                act_trades = act.get("trades") or []
                clean_a = str(r.numerador or "").replace("/", "").upper()
                clean_b = str(r.denominador or "").replace("/", "").upper()
                cur_a = next((float(ti.get("currentPrice") or 0) for ti in act_trades if str(ti.get("symbol") or "").replace("/", "").upper() == clean_a and float(ti.get("currentPrice") or 0) > 0), 0.0)
                cur_b = next((float(ti.get("currentPrice") or 0) for ti in act_trades if str(ti.get("symbol") or "").replace("/", "").upper() == clean_b and float(ti.get("currentPrice") or 0) > 0), 0.0)
                if (f_min_a is not None and f_max_a is not None and f_max_a > f_min_a
                        and f_min_b is not None and f_max_b is not None and f_max_b > f_min_b
                        and cur_a > 0 and cur_b > 0 and act_trades):
                    norm_a = (cur_a - f_min_a) / (f_max_a - f_min_a)
                    norm_b = (cur_b - f_min_b) / (f_max_b - f_min_b)
                    mean_t = (norm_a + norm_b) / 2.0
                    cross_px_a = f_min_a + mean_t * (f_max_a - f_min_a)
                    cross_px_b = f_min_b + mean_t * (f_max_b - f_min_b)
                    est_total = 0.0
                    for ti in act_trades:
                        sym_ti = str(ti.get("symbol") or "").replace("/", "").upper()
                        t_px = cross_px_a if sym_ti == clean_a else (cross_px_b if sym_ti == clean_b else float(ti.get("currentPrice") or 0))
                        e_px = float(ti.get("entryPrice") or 0)
                        p_sz = float(ti.get("pipSize") or 0.0001)
                        p_val = float(ti.get("pipValue") or 0.0)
                        if p_sz > 0 and e_px > 0 and t_px > 0:
                            mov_t = (t_px - e_px) if str(ti.get("direction") or "").upper() == "LONG" else (e_px - t_px)
                            est_total += (mov_t / p_sz) * p_val
                    estimated_cross_pnl = round(est_total, 2)
                    if abs(estimated_cross_pnl) >= 0.01:
                        cross_progress_pct = round((open_pnl / abs(estimated_cross_pnl)) * 100.0, 0)
            except Exception as ex_cp:
                logger.debug(f"Error calculando crossProgressPct para ratio {r.id}: {ex_cp}")
        else:
            has_open = False
            open_cnt = 0
            open_pnl = 0.0
            open_margin = 0.0

        wk_st = weekly_ratio_stats.get((target_account, s1)) or weekly_ratio_stats.get((target_account, s2)) or {}
        closed_cnt = int(wk_st.get("closed", 0) or 0)
        win_cnt = int(wk_st.get("wins", 0) or 0)
        win_rate = round((win_cnt / closed_cnt * 100.0), 1) if closed_cnt > 0 else 0.0
        closed_pnl = float(wk_st.get("pnl", 0.0) or 0.0)
        closed_margin = float(wk_st.get("margin", 0.0) or 0.0)
        net_profit = round(closed_pnl + open_pnl, 2)
        total_week_margin = round(closed_margin + open_margin, 2)
        pnl_pct = round((net_profit / total_week_margin) * 100.0, 1) if total_week_margin > 0 else 0.0

        results.append({
            "id": r.id,
            "idUsuario": r.idUsuario,
            "idCuenta": r.idCuenta,
            "numerador": r.numerador,
            "denominador": r.denominador,
            "Temporalidad": getattr(r, "Temporalidad", None) or getattr(r, "periodo", "1h"),
            "temporalidad": getattr(r, "Temporalidad", None) or getattr(r, "periodo", "1h"),
            "periodo": getattr(r, "periodo", None) if isinstance(getattr(r, "periodo", None), int) else getattr(r, "dias", 180),
            "dias": getattr(r, "periodo", None) if isinstance(getattr(r, "periodo", None), int) else getattr(r, "dias", 180),
            "EMARapida": r.EMARapida,
            "EMALenta": r.EMALenta,
            "operar": r.operar,
            "cierreDivergencia": getattr(r, "cierreDivergencia", 2),
            "tipoCierre": getattr(r, "tipoCierre", "Tolerante") or "Tolerante",
            "umbralDiferencia": float(getattr(r, "umbralDiferencia", 0.2) or 0.2),
            "salirBreakeven": bool(getattr(r, "salirBreakeven", False) if getattr(r, "salirBreakeven", None) is not None else False),
            "usarTSL": bool(getattr(r, "usarTSL", True) if getattr(r, "usarTSL", None) is not None else True),
            "tipoEntrada": getattr(r, "tipoEntrada", "Selectiva") or "Selectiva",
            "accionCierre": getattr(r, "accionCierre", "Continua") or "Continua",
            "origen": getattr(r, "origen", "MANUAL") or "MANUAL",
            "estadoRecomendacion": getattr(r, "estadoRecomendacion", "MANUAL") or "MANUAL",
            "fechaRecomendacion": r.fechaRecomendacion.strftime("%Y-%m-%d %H:%M:%S") if hasattr(getattr(r, "fechaRecomendacion", None), "strftime") else (str(r.fechaRecomendacion) if getattr(r, "fechaRecomendacion", None) else None),
            "createdAt": r.createdAt.strftime("%Y-%m-%d %H:%M:%S") if hasattr(getattr(r, "createdAt", None), "strftime") else (str(r.createdAt) if getattr(r, "createdAt", None) else None),
            "fixedMinA": float(r.fixedMinA) if getattr(r, "fixedMinA", None) is not None else None,
            "fixedMaxA": float(r.fixedMaxA) if getattr(r, "fixedMaxA", None) is not None else None,
            "fixedMinB": float(r.fixedMinB) if getattr(r, "fixedMinB", None) is not None else None,
            "fixedMaxB": float(r.fixedMaxB) if getattr(r, "fixedMaxB", None) is not None else None,
            "hasOpenTrades": has_open,
            "pnlPct": pnl_pct,
            "plaPct": pnl_pct,
            "totalWeekMargin": total_week_margin,
            "netProfit": net_profit,
            "openPnl": open_pnl,
            "closedTrades": closed_cnt,
            "openTrades": open_cnt,
            "winningTrades": win_cnt,
            "winRate": win_rate,
            "estimatedCrossPnl": estimated_cross_pnl,
            "crossProgressPct": cross_progress_pct
        })
    return annotate_strategy_list_compatibility(db, "RATIO", results)


@router.post("/user-ratios/disable-user-accounts/{idUsuario}")
def disable_user_accounts_ratios(idUsuario: int, db: Session = Depends(get_db)):
    """
    Deshabilita la generación automática de órdenes (operar = 0) para todos los ratios
    asociados a las cuentas activas del usuario indicado, sin cerrar ninguna posición abierta.
    """
    try:
        from sqlalchemy import text
        # Consultar las cuentas activas asignadas al usuario
        rows_uc = db.execute(
            text("""
                SELECT uc.idCuenta 
                FROM usuarioCuenta uc 
                JOIN cuenta c ON uc.idCuenta = c.idCuenta
                WHERE uc.idUsuario = :u AND uc.activo = 1 AND c.Activo = 1
            """),
            {"u": idUsuario}
        ).fetchall()
        acc_ids = [r[0] for r in rows_uc]
        
        # Actualizar operar = 0 para los ratios del usuario o de sus cuentas
        if acc_ids:
            id_list_str = ",".join(map(str, acc_ids))
            update_sql = text(f"""
                UPDATE user_ratios 
                SET operar = 0 
                WHERE (borrado = 0 OR borrado IS NULL)
                  AND (idUsuario = :u OR idCuenta IN ({id_list_str}))
            """)
        else:
            update_sql = text("""
                UPDATE user_ratios 
                SET operar = 0 
                WHERE (borrado = 0 OR borrado IS NULL)
                  AND idUsuario = :u
            """)
        
        res = db.execute(update_sql, {"u": idUsuario})
        db.commit()
        logger.info(f"🛑 [disableUserAccountsRatios] Deshabilitada la operación de {res.rowcount} ratios para usuario #{idUsuario} (Cuentas: {acc_ids})")
        return {
            "status": "success",
            "message": f"Se ha deshabilitado la operación automática de {res.rowcount} ratio(s).",
            "updatedCount": res.rowcount
        }
    except Exception as e:
        db.rollback()
        logger.error(f"Error al deshabilitar ratios del usuario #{idUsuario}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/ratio/{pairA:path}")
async def get_ratio_correlation(
    pairA: str,
    pairB: str,
    amplitude: float = 1.0,
    freq: float = 0.1,
    phase: float = 0.0,
    offset: float = 0.0,
    r: float = 0.05,
    tYears: float = 30 / 252,
    sigmaWindow: int = 7,
    smaPeriod: int = 2,
    emaSlowPeriod: int = 20,
    histogramBins: int = 15,
    tf: str = "1d",
    days: Optional[int] = None,
    start_date: str = "",
    end_date: str = "",
    idCuenta: Optional[int] = None,
    isBacktest: bool = False
) -> Dict[str, Any]:
    """
    Calcula el ratio sintético (Par A / Par B) y aplica el modelo completo.
    Equivalente Python de la hoja 'EURGBPUSD' del Excel ATALA IA MODEL.

    Ejemplo: GET /api/v1/ratio/EUR%2FUSD?pairB=GBP%2FUSD
    Resultado: precio_sintético = close_EURUSD / close_GBPUSD (EUR/GBP implícito)
    """
    logger.info(f"Ratio solicitado: {pairA} / {pairB}")
    # Decodificar por si el cliente envía los pares URL-encodificados (ej. AUD%2FUSD → AUD/USD)
    pairA = unquote(pairA)
    pairB = unquote(pairB)
    if start_date:
        start_date = unquote(unquote(str(start_date))).strip()
    if end_date:
        end_date = unquote(unquote(str(end_date))).strip()

    ratio_cache_key = (
        "RATIO", pairA.upper(), pairB.upper(), str(tf).lower().strip(), days,
        start_date, end_date, idCuenta, bool(isBacktest),
        round(float(amplitude), 3), round(float(freq), 4), round(float(phase), 3),
        round(float(offset), 3), int(sigmaWindow), int(smaPeriod), int(emaSlowPeriod)
    )
    ratio_cached = _analysis_cache.get(ratio_cache_key)
    if ratio_cached and (time.time() - ratio_cached[0] < 45.0):
        return ratio_cached[1]

    # Buscar límites fijos en BD si el ratio existe, para anclar gráficas y periodo
    fixedMinA, fixedMaxA, fixedMinB, fixedMaxB = None, None, None, None
    fixedCreatedAt = None
    fixedDias = None
    try:
        from backend.database.models import SessionLocal, UserRatio
        with SessionLocal() as r_db:
            q = r_db.query(UserRatio).filter(
                UserRatio.numerador == pairA,
                UserRatio.denominador == pairB,
                (UserRatio.borrado == False) | (UserRatio.borrado == None)
            )
            if idCuenta:
                q = q.filter(UserRatio.idCuenta == idCuenta)
            existing_r = q.order_by(UserRatio.id.desc()).first()
            if not existing_r:
                q_inv = r_db.query(UserRatio).filter(
                    UserRatio.numerador == pairB,
                    UserRatio.denominador == pairA,
                    (UserRatio.borrado == False) | (UserRatio.borrado == None)
                )
                if idCuenta:
                    q_inv = q_inv.filter(UserRatio.idCuenta == idCuenta)
                existing_r = q_inv.order_by(UserRatio.id.desc()).first()
            
            is_recalib_in_ram = False
            if existing_r:
                fixedCreatedAt = existing_r.createdAt
                fixedDias = existing_r.periodo

                if days is not None and fixedDias is not None and int(days) != int(fixedDias):
                    is_recalib_in_ram = True
                if tf and existing_r.Temporalidad and str(tf).strip().lower() != str(existing_r.Temporalidad).strip().lower():
                    is_recalib_in_ram = True
                if start_date and str(start_date).strip():
                    is_recalib_in_ram = True

                if not is_recalib_in_ram:
                    if existing_r.numerador == pairA:
                        fixedMinA = existing_r.fixedMinA
                        fixedMaxA = existing_r.fixedMaxA
                        fixedMinB = existing_r.fixedMinB
                        fixedMaxB = existing_r.fixedMaxB
                    else:
                        fixedMinA = existing_r.fixedMinB
                        fixedMaxA = existing_r.fixedMaxB
                        fixedMinB = existing_r.fixedMinA
                        fixedMaxB = existing_r.fixedMaxA
    except Exception as e_lim:
        logger.warning(f"Error consultando limites fijos: {e_lim}")

    try:
        candle_limit = 100000

        # Cargar historial de precios: si es intradía (1h, 4h, 15m), consultar 'candles'
        tf_lower = str(tf).lower().strip()
        is_intraday = tf_lower in ["1min", "1m", "5min", "5m", "15min", "15m", "30min", "30m", "1h", "4h"]

        if is_intraday:
            # Determinar rango de fechas para velas intradía con buffer de warmup
            import pandas as pd
            hrs_per_candle = 1
            if "4h" in tf_lower: hrs_per_candle = 4
            elif "15m" in tf_lower: hrs_per_candle = 0.25
            elif "30m" in tf_lower: hrs_per_candle = 0.5
            elif "5m" in tf_lower: hrs_per_candle = 0.0833

            warmup_bars = 70
            total_bars_needed = (days if days else 180) + warmup_bars
            calendar_hours_needed = int(total_bars_needed * hrs_per_candle * 1.55) + 96

            if start_date:
                dt_req_start = pd.to_datetime(start_date).tz_localize(None)
                # Incluir buffer hacia atrás para que los indicadores (volatilidad de 60 periodos) tengan datos previos
                dt_start = dt_req_start - timedelta(hours=int(warmup_bars * hrs_per_candle * 1.55) + 48)
            elif fixedCreatedAt is not None:
                dias_int = int(fixedDias) if fixedDias else 180
                dt_req_start = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(hours=int(dias_int * hrs_per_candle))
                dt_start = dt_req_start - timedelta(hours=int(warmup_bars * hrs_per_candle * 1.55) + 48)
            else:
                dt_start = datetime.now() - timedelta(hours=calendar_hours_needed)

            if end_date:
                dt_end = pd.to_datetime(end_date).tz_localize(None)
                if len(str(end_date).strip()) <= 10 or (dt_end.hour == 0 and dt_end.minute == 0 and dt_end.second == 0):
                    now_dt = datetime.now()
                    if dt_end.date() >= now_dt.date():
                        dt_end = now_dt + timedelta(minutes=5)
                    else:
                        dt_end = dt_end.replace(hour=23, minute=59, second=59)
            else:
                dt_end = datetime.now() + timedelta(days=1)

            tf_map = {
                "1min": "1min", "1m": "1min",
                "5min": "5min", "5m": "5min",
                "15min": "15min", "15m": "15min",
                "30min": "30min", "30m": "30min",
                "1h": "1h", "4h": "4h", "1d": "1d"
            }
            target_tf = tf_map.get(tf_lower, "1h")

            def query_candles_for_pair(sym: str):
                import pymysql
                conn = pymysql.connect(host="127.0.0.1", user="root", password="M1x&J34ny", database="atalaia")
                try:
                    # 1. Búsqueda primaria: consultar directamente el TimeFrame requerido en candles
                    sql_exact = """
                        SELECT timestamp, close as closePrice
                        FROM candles
                        WHERE symbol = %s AND timeframe = %s AND timestamp >= %s AND timestamp <= %s
                        ORDER BY timestamp ASC
                    """
                    df_res = pd.read_sql(sql_exact, conn, params=(sym, target_tf, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                    if not df_res.empty and len(df_res) >= 15:
                        df_res['timestamp'] = pd.to_datetime(df_res['timestamp'])
                        df_res = df_res.set_index('timestamp')
                        df_res['closePrice'] = pd.to_numeric(df_res['closePrice'], errors='coerce')
                        if target_tf != '1min':
                            last_dt = df_res.index[-1]
                            sql_rec = "SELECT timestamp, close as closePrice FROM candles WHERE symbol = %s AND timeframe = '1min' AND timestamp >= %s ORDER BY timestamp ASC"
                            df_rec = pd.read_sql(sql_rec, conn, params=(sym, last_dt.strftime('%Y-%m-%d %H:%M:%S')))
                            if not df_rec.empty and len(df_rec) > 1:
                                df_rec['timestamp'] = pd.to_datetime(df_rec['timestamp'])
                                df_rec = df_rec.set_index('timestamp')
                                df_rec['closePrice'] = pd.to_numeric(df_rec['closePrice'], errors='coerce')
                                df_rec_res = df_rec.resample(target_tf).agg({'closePrice': 'last'}).dropna()
                                if not df_rec_res.empty:
                                    df_res = pd.concat([df_res, df_rec_res])
                                    df_res = df_res[~df_res.index.duplicated(keep='last')].sort_index()
                        return df_res.dropna()

                    # 2. Fallback rápido: si se pidió 4h y no existe exacto, resamplear desde 1h antes de escanear 1min/5min
                    if target_tf == "4h":
                        sql_1h = """
                            SELECT timestamp, close as closePrice
                            FROM candles
                            WHERE symbol = %s AND timeframe = '1h' AND timestamp >= %s AND timestamp <= %s
                            ORDER BY timestamp ASC
                        """
                        df_1h = pd.read_sql(sql_1h, conn, params=(sym, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                        if not df_1h.empty and len(df_1h) >= 40:
                            df_1h['timestamp'] = pd.to_datetime(df_1h['timestamp'])
                            df_1h = df_1h.set_index('timestamp')
                            df_1h['closePrice'] = pd.to_numeric(df_1h['closePrice'], errors='coerce')
                            return df_1h.resample("4h").agg({'closePrice': 'last'}).dropna()

                    # 3. Fallback general: Si no existe el TM o la solicitud es previa a oct 1, tomar 1min/5min y resamplear en memoria
                    sql = """
                        SELECT timestamp, close as closePrice
                        FROM candles
                        WHERE symbol = %s AND timeframe = '1min' AND timestamp >= %s AND timestamp <= %s
                        ORDER BY timestamp ASC
                    """
                    df_res = pd.read_sql(sql, conn, params=(sym, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                    if df_res.empty:
                        sql_5m = """
                            SELECT timestamp, close as closePrice
                            FROM candles
                            WHERE symbol = %s AND timeframe = '5min' AND timestamp >= %s AND timestamp <= %s
                            ORDER BY timestamp ASC
                        """
                        df_res = pd.read_sql(sql_5m, conn, params=(sym, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                    if df_res.empty:
                        return pd.DataFrame()
                    df_res['timestamp'] = pd.to_datetime(df_res['timestamp'])
                    df_res = df_res.set_index('timestamp')
                    df_res['closePrice'] = pd.to_numeric(df_res['closePrice'], errors='coerce')
                    rule_map = {"1min": "1min", "1m": "1min", "5min": "5min", "5m": "5min", "1h": "1h", "4h": "4h", "15min": "15min", "15m": "15min", "30min": "30min", "30m": "30min", "1d": "1D"}
                    rule = rule_map.get(tf_lower, "1h")
                    return df_res.resample(rule).agg({'closePrice': 'last'}).dropna()
                finally:
                    conn.close()

            df_a = await asyncio.to_thread(query_candles_for_pair, pairA)
            df_b = await asyncio.to_thread(query_candles_for_pair, pairB)

            if df_a.empty:
                df_a = await getStockPricesFromDb(symbol=pairA, limit=candle_limit)
            if df_b.empty:
                df_b = await getStockPricesFromDb(symbol=pairB, limit=candle_limit)

            df_a_daily = df_a
            df_b_daily = df_b
        else:
            # Diario o mayor: stockprices
            df_a = await getStockPricesFromDb(symbol=pairA, limit=candle_limit)
            df_b = await getStockPricesFromDb(symbol=pairB, limit=candle_limit)

            if df_a.empty:
                raise HTTPException(status_code=404, detail=f"Sin precios para Par A: {pairA}")
            if df_b.empty:
                raise HTTPException(status_code=404, detail=f"Sin precios para Par B: {pairB}")

            resample_rule = None
            if tf == "1month":
                resample_rule = 'ME'
            elif tf == "1week":
                resample_rule = 'W'
            elif tf == "1d":
                resample_rule = 'D'

            if resample_rule:
                df_a_daily = df_a.resample(resample_rule).agg({'closePrice': 'last'}).dropna()
                df_b_daily = df_b.resample(resample_rule).agg({'closePrice': 'last'}).dropna()
            else:
                df_a_daily = df_a
                df_b_daily = df_b

        live_a = get_live_price_from_mt5(pairA)
        live_b = get_live_price_from_mt5(pairB)
        if len(df_a_daily) > 1 and live_a is not None:
            df_a_daily.iloc[-1, df_a_daily.columns.get_loc('closePrice')] = live_a
        if len(df_b_daily) > 1 and live_b is not None:
            df_b_daily.iloc[-1, df_b_daily.columns.get_loc('closePrice')] = live_b

        # Alinear fechas comunes
        common_idx = df_a_daily.index.intersection(df_b_daily.index)
        if len(common_idx) > 0:
            df_a_daily = df_a_daily.loc[common_idx]
            df_b_daily = df_b_daily.loc[common_idx]

        dt_start_slice = None
        import pandas as pd
        
        # 1. Determinar dt_start_slice a partir de start_date o fixedCreatedAt
        if start_date:
            try:
                dt_start_slice = pd.to_datetime(start_date).tz_localize(None)
            except Exception as e:
                logger.warning(f"Error parseando start_date: {e}")
        elif fixedCreatedAt is not None:
            try:
                dias_int = int(fixedDias) if fixedDias else 180
                if "1h" in tf_lower:
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(hours=dias_int)
                elif "4h" in tf_lower:
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(hours=dias_int * 4)
                elif "15min" in tf_lower:
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(minutes=dias_int * 15)
                elif "30min" in tf_lower:
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(minutes=dias_int * 30)
                elif "5min" in tf_lower:
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(minutes=dias_int * 5)
                else:
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(days=dias_int)
            except Exception as e:
                logger.warning(f"Error parseando fixedCreatedAt: {e}")
        elif days and days > 0:
            # Si no hay fechas, pero hay days y queremos recortar aproximadamente (solo para vistas por defecto)
            try:
                df_a_daily = df_a_daily.tail(days + 70)
                df_b_daily = df_b_daily.tail(days + 70)
            except Exception:
                pass

        # Opcionalmente podemos forzar recorte del FINAL si hay end_date
        if end_date and not isBacktest:
            try:
                dt_end_filter = pd.to_datetime(end_date).tz_localize(None)
                # Alargar dt_end_filter al final del dia si es fecha corta
                if len(end_date.strip()) <= 10:
                    dt_end_filter = dt_end_filter.replace(hour=23, minute=59, second=59)
                df_a_daily = df_a_daily.loc[:dt_end_filter]
                df_b_daily = df_b_daily.loc[:dt_end_filter]
            except Exception:
                pass

        df_a_daily = df_a_daily.rename(columns={'closePrice': 'close'})
        df_b_daily = df_b_daily.rename(columns={'closePrice': 'close'})

        # Motor de 2 pares: calcula ratio sintético y aplica todo el modelo
        resultado = engine.process_two_pairs(
            df_a=df_a_daily,
            df_b=df_b_daily,
            amplitude=amplitude,
            freq=freq,
            phase=phase,
            offset=offset,
            r=r,
            tYears=tYears,
            sigmaWindow=sigmaWindow,
            smaPeriod=smaPeriod,
            emaSlowPeriod=emaSlowPeriod
        )
        
        logger.info(f"DEBUG RATIO: dt_start_slice={dt_start_slice}, df_a_daily len={len(df_a_daily)}, hist len={len(resultado.get('history', []))}, fixedCreatedAt={fixedCreatedAt}, dias_int={fixedDias}")
        # Filtramos history data para que la gráfica inicie exactamente en dt_start_slice y sin nulos extraños
        if resultado.get("success") and "history" in resultado and dt_start_slice is not None:
            import pandas as pd
            filtered_history = []
            for item in resultado["history"]:
                item_dt = pd.to_datetime(item["datetime"])
                if item_dt >= dt_start_slice:
                    filtered_history.append(item)
            logger.info(f"DEBUG RATIO: filtered_history len={len(filtered_history)}")
            resultado["history"] = filtered_history

        # Añadir metadata del ratio al response para el frontend
        if resultado.get("success"):
            if fixedMinA is None or fixedMaxA is None or fixedMinB is None or fixedMaxB is None:
                try:
                    calib_periods = int(days) if days else (int(fixedDias) if fixedDias else 180)
                    hrs_per_c = 1
                    tf_l = str(tf).lower()
                    if "4h" in tf_l: hrs_per_c = 4
                    elif "15m" in tf_l: hrs_per_c = 0.25
                    elif "30m" in tf_l: hrs_per_c = 0.5
                    elif "5m" in tf_l: hrs_per_c = 0.0833
                    elif "1d" in tf_l: hrs_per_c = 24
                    
                    dt_c_start = dt_start_slice
                    if dt_c_start is not None:
                        dt_c_end = dt_c_start + timedelta(hours=int(calib_periods * hrs_per_c))
                    else:
                        dt_c_end = datetime.now()
                        dt_c_start = dt_c_end - timedelta(hours=int(calib_periods * hrs_per_c))
                    
                    mask = (df_a_daily.index >= dt_c_start) & (df_a_daily.index <= dt_c_end)
                    sA = df_a_daily.loc[mask, 'close'] if mask.sum() > 0 else df_a_daily['close']
                    sB = df_b_daily.loc[mask, 'close'] if mask.sum() > 0 else df_b_daily['close']
                    if len(sA) > 0 and len(sB) > 0:
                        fixedMinA, fixedMaxA = float(sA.min()), float(sA.max())
                        fixedMinB, fixedMaxB = float(sB.min()), float(sB.max())
                except Exception as ex_ram_calc:
                    logger.warning(f"Error calculando limites estaticos en RAM: {ex_ram_calc}")

            resultado["pairA"] = pairA
            resultado["pairB"] = pairB
            resultado["ratioLabel"] = f"{pairA} / {pairB}"
            try:
                from backend.core.market_hours import is_market_open_at
                for _h in resultado.get("history", []):
                    _dt_h = _h.get("datetime")
                    _mo_a = bool(is_market_open_at(pairA, _dt_h))
                    _mo_b = bool(is_market_open_at(pairB, _dt_h))
                    _h["marketOpenA"] = _mo_a
                    _h["marketOpenB"] = _mo_b
                    _h["marketOpen"] = _mo_a and _mo_b
            except Exception:
                pass
            resultado["fixedMinA"] = fixedMinA
            resultado["fixedMaxA"] = fixedMaxA
            resultado["fixedMinB"] = fixedMinB
            resultado["fixedMaxB"] = fixedMaxB
            resultado["createdAt"] = str(fixedCreatedAt) if fixedCreatedAt else None
            
            # Lógica de la señal de arbitraje basada en el Ciclo Sinusoidal calibrado
            latest_data = resultado.get("latest", {})
            ciclo_st_latest = latest_data.get("cicloStLatest", 0.0)
            
            if ciclo_st_latest > offset:
                resultado["arbitrageSignal"] = f"VENTA {pairA} - COMPRA {pairB}"
                resultado["arbitrageType"] = "SHORT"
            else:
                resultado["arbitrageSignal"] = f"COMPRA {pairA} - VENTA {pairB}"
                resultado["arbitrageType"] = "LONG"

            # Recortar el historial para devolver únicamente la ventana de tiempo solicitada por fechas
            if "history" in resultado and resultado["history"]:
                history_real = resultado["history"]
                
                if start_date or end_date:
                    import pandas as pd
                    filtered_history = []
                    
                    try:
                        dt_start_filter = pd.to_datetime(start_date, utc=True).tz_localize(None) if start_date else pd.Timestamp.min
                        dt_end_filter = pd.to_datetime(end_date, utc=True).tz_localize(None) if end_date else pd.Timestamp.max
                        if len(str(end_date).strip()) <= 10 or (dt_end_filter.hour == 0 and dt_end_filter.minute == 0 and dt_end_filter.second == 0):
                            now_dt = datetime.now()
                            if dt_end_filter.date() >= now_dt.date():
                                dt_end_filter = now_dt + timedelta(minutes=5)
                            else:
                                dt_end_filter = dt_end_filter.replace(hour=23, minute=59, second=59)
                        
                        for item in history_real:
                            item_dt = pd.to_datetime(item["datetime"], utc=True).tz_localize(None)
                            if dt_start_filter <= item_dt <= dt_end_filter:
                                filtered_history.append(item)
                                
                        history_real = filtered_history
                    except Exception as e:
                        logger.warning(f"Error parseando fechas para el filtro: {e}")
                
                if days and days > 0 and not start_date and not fixedCreatedAt and len(history_real) > days:
                    history_real = history_real[-days:]

                # Historial real sin proyecciones
                resultado["history"] = history_real
                    
            # --- DISTRIBUCIÓN ESTADÍSTICA (PRECIOS NORMALIZADOS 0-1) ---
            try:
                import numpy as np
                import scipy.stats as stats
                
                # Normalización Min-Max (0 a 1) igual a la gráfica principal
                min_a, max_a = df_a_daily['close'].min(), df_a_daily['close'].max()
                min_b, max_b = df_b_daily['close'].min(), df_b_daily['close'].max()
                
                norm_series_a = (df_a_daily['close'] - min_a) / (max_a - min_a) if max_a != min_a else 0
                norm_series_b = (df_b_daily['close'] - min_b) / (max_b - min_b) if max_b != min_b else 0
                
                latest_norm_a = float(norm_series_a.iloc[-1]) if len(norm_series_a) > 0 else 0.0
                latest_norm_b = float(norm_series_b.iloc[-1]) if len(norm_series_b) > 0 else 0.0
                latest_diff = latest_norm_a - latest_norm_b
                
                # Omitir cálculo pesado de histogramas y campana de Gauss para pantallas ocultas
                resultado["stats"] = {
                    "zA": latest_norm_a,
                    "zB": latest_norm_b,
                    "zDiff": latest_diff,
                    "bellCurve": [],
                    "histogram": []
                }
            except Exception as ex:
                logger.warning(f"Error al calcular stats de Gauss: {ex}")
                resultado["stats"] = {"zA": 0, "zB": 0, "zDiff": 0, "bellCurve": [], "histogram": []}

        _store_analysis_cache(ratio_cache_key, resultado)
        return resultado
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error calculando ratio {pairA}/{pairB}: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/optimize/ratio/{pairA:path}")
async def get_ratio_optimization(
    pairA: str,
    pairB: str,
    tf: str = "1h",
    start_date: str = "",
    end_date: str = ""
) -> Dict[str, Any]:
    """
    Endpoint de optimización cuantitativa para encontrar los parámetros senoidales
    que maximizan las ganancias de arbitraje del ratio sintético A/B.
    """
    logger.info(f"Optimización de ratio solicitada: {pairA} / {pairB}")
    pairA = unquote(pairA)
    pairB = unquote(pairB)

    try:
        # Extraer todo el histórico para calcular la optimización
        candle_limit = 100000
        df_a = await getStockPricesFromDb(symbol=pairA, limit=candle_limit)
        df_b = await getStockPricesFromDb(symbol=pairB, limit=candle_limit)

        if df_a.empty or df_b.empty:
            raise HTTPException(status_code=404, detail="Datos de velas no encontrados en la base de datos.")

        # Lógica de Agrupación idéntica a routes.py
        resample_rule = 'D'
        if tf == "1month":
            resample_rule = 'ME'
        elif tf == "1week":
            resample_rule = 'W'
        elif tf == "1h":
            resample_rule = '1h'
        elif tf == "30m":
            resample_rule = '30min'
        elif tf == "15m":
            resample_rule = '15min'
        elif tf == "5m":
            resample_rule = None

        if resample_rule:
            df_a_daily = df_a.resample(resample_rule).agg({'close': 'last'}).dropna()
            df_b_daily = df_b.resample(resample_rule).agg({'close': 'last'}).dropna()
            # Omitir la última vela incompleta (en desarrollo) para trabajar con velas terminadas
            if len(df_a_daily) > 1:
                df_a_daily = df_a_daily.iloc[:-1]
            if len(df_b_daily) > 1:
                df_b_daily = df_b_daily.iloc[:-1]
        else:
            df_a_daily = df_a
            df_b_daily = df_b

        # Calcular la serie del ratio sintético en común
        df_ratio = engine.compute_ratio_series(df_a_daily, df_b_daily)
        
        # Obtener log returns, volatilidad y SMA20 usando el engine
        df_ratio = engine.calculate_log_returns(df_ratio, 'price')
        df_ratio = engine.calculate_volatility(df_ratio, 7)
        df_ratio = engine.calculate_volatility(df_ratio, 60)
        df_ratio = engine.calculate_moving_average(df_ratio, 'price', 20)
        df_ratio = df_ratio.dropna()

        if df_ratio.empty:
            raise HTTPException(status_code=400, detail="Historial insuficiente tras aplicar ventanas móviles.")

        # Recortar la serie a la ventana histórica especificada
        if start_date or end_date:
            try:
                import pandas as pd
                dt_start_filter = pd.to_datetime(start_date).tz_localize(None) if start_date else pd.Timestamp.min
                dt_end_filter = pd.to_datetime(end_date).tz_localize(None) if end_date else pd.Timestamp.max
                
                df_ratio.index = df_ratio.index.tz_localize(None)
                df_ratio = df_ratio.loc[dt_start_filter:dt_end_filter]
            except Exception as e:
                logger.warning(f"Error parseando fechas para optimización: {e}")
                
        if len(df_ratio) < 10:
            raise HTTPException(status_code=400, detail="Historial insuficiente para optimizar.")

        df_target = df_ratio

        price_list = df_target['price'].tolist()
        sma20_list = df_target['sma_20'].tolist()

        # Invocar al optimizador vectorizado
        optimal_params = optimizer.optimizeCycle(price_list, sma20_list)
        optimal_params["success"] = True

        return optimal_params

    except Exception as e:
        logger.error(f"Error durante la optimización del ratio: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/correlations/{base_pair:path}")
async def get_correlations_for_base(base_pair: str, db: Session = Depends(get_db)):
    """
    Calcula los coeficientes de correlación de Pearson para todos los pares del mismo tipo 
    con respecto a un par base (numerador).
    """
    base_pair = unquote(base_pair)
    logger.info(f"Calculando correlaciones para el par base: {base_pair}")
    try:
        # 1. Encontrar el tipo del par base
        base_symbol = db.query(RatioSymbol).filter(RatioSymbol.symbol == base_pair).first()
        if not base_symbol:
            raise HTTPException(status_code=404, detail=f"Símbolo base '{base_pair}' no encontrado en el catálogo.")
        
        tipo_base = base_symbol.tipo
        # 2. Buscar todos los pares activos del mismo tipo
        pares_compatibles = db.query(RatioSymbol).filter(RatioSymbol.Activo == 1, RatioSymbol.tipo == tipo_base).all()
        
        # 3. Cargar las series de tiempo diarias recientes
        series = {}
        for p in pares_compatibles:
            try:
                # Cargar unas 90 velas diarias (aproximadamente 3 meses para correlación)
                df = await getStockPricesFromDb(symbol=p.symbol, limit=90)
                if not df.empty:
                    series[p.symbol] = df['closePrice']
            except Exception as e:
                logger.error(f"Error cargando serie temporal para correlación de {p.symbol}: {e}")
                continue
        
        if not series or base_pair not in series:
            return {}
            
        # 4. Combinar series en un único DataFrame para alinear por fechas
        df_combined = pd.DataFrame(series).dropna()
        if df_combined.empty:
            return {}
            
        # 5. Calcular matriz de Pearson
        corr_matrix = df_combined.corr(method='pearson')
        
        # Extraer coeficientes de correlación respecto al par base
        correlations = corr_matrix[base_pair].to_dict()
        
        # Estructurar resultado asegurando que todos los pares compatibles tengan un score
        resultado = {}
        for p in pares_compatibles:
            score = correlations.get(p.symbol, 0.0)
            if pd.isna(score):
                score = 0.0
            resultado[p.symbol] = float(score)
            
        return resultado
        
    except Exception as e:
        logger.error(f"Error calculando matriz de correlaciones: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


from pydantic import BaseModel, Field

class TradingViewSignal(BaseModel):
    strategy: str = Field(..., description="Nombre de la estrategia, ej: Sniper")
    symbol: str = Field(..., description="Símbolo del par, ej: EUR/USD")
    direction: str = Field(..., description="Dirección: COMPRA/LARGO o VENTA/CORTO")
    entryPrice: float = Field(..., description="Precio de entrada")
    stopLoss: float = Field(..., description="Precio de Stop Loss")
    takeProfit: float = Field(..., description="Precio de Take Profit")
    size: float = Field(default=0.0, description="Tamaño del lote/unidades")
    confidence: float = Field(default=80.0, description="Nivel de confianza en %")
    setup: str = Field(default="TradingView Alert", description="Nombre del setup")
    is_adjustment: bool = Field(default=False, description="Indica si es un ajuste de niveles")
    idCuenta: int = Field(default=2, description="ID de la cuenta destino")

@router.post("/webhook/tradingview")
async def receive_tradingview_signal(payload: TradingViewSignal) -> Dict[str, Any]:
    logger.info(f"Recibida señal de TradingView: {payload}")
    
    from middleware.database import dbManager
    from middleware.execution.broker_gateway import gateway
    from middleware.utils.alertBuilder import getPipMultiplier
#     import datetime
    
    # 1. Obtener la cuenta desde la base de datos
    accounts = dbManager.getAccount(payload.idCuenta)
    if not accounts:
        raise HTTPException(status_code=404, detail=f"Cuenta con ID {payload.idCuenta} no encontrada.")
    account = accounts[0]
    
    # 2. Sanitizar dirección
    rawDir = payload.direction.upper()
    directionStr = "LARGO" if rawDir in ["BUY", "COMPRA", "LONG", "LARGO"] else "CORTO"
    
    # 3. Calcular métricas auxiliares
    slDistance = abs(payload.entryPrice - payload.stopLoss)
    rrRatio = abs(payload.entryPrice - payload.takeProfit) / slDistance if slDistance > 0 else 1.0
    multiplier = getPipMultiplier(payload.symbol)
    riesgoPips = slDistance * multiplier
    
    # Calcular profit/riesgo máximo en USD
    capitalVal = float(account.get('Capital') or 1000.0)
    riskPercent = float(account.get('riesgoPorOperacion') or 1.0)
    maxRiskUsd = capitalVal * (riskPercent / 100.0)
    
    tradeSize = payload.size
    if tradeSize <= 0:
        tradeSize = 10000.0  # 0.10 lotes estándar en Forex por defecto
    
    nowStr = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    # Normalizar símbolo a la representación estándar de la BD
    sym_db = dbManager.getSymbol(payload.symbol)
    canonical_symbol = sym_db['symbol'] if sym_db else payload.symbol

    tradeData = {
        "idTrade": None,
        "idCuenta": payload.idCuenta,
        "accountName": account.get('Nombre', 'N/A'),
        "symbol": canonical_symbol,
        "direction": directionStr,
        "entryPrice": payload.entryPrice,
        "stopLoss": payload.stopLoss,
        "takeProfit": payload.takeProfit,
        "size": tradeSize,
        "margin_used": 0.0,
        "intervalo": "15min",
        "strategy": payload.strategy,
        "setup": payload.setup,
        "openTime": nowStr,
        "status": "OPEN",
        "candleTime": nowStr
    }
    
    signalDict = {
        "strategy": payload.strategy,
        "symbol": canonical_symbol,
        "direction": directionStr,
        "entryPrice": payload.entryPrice,
        "stopLoss": payload.stopLoss,
        "takeProfit": payload.takeProfit,
        "slDistance": slDistance,
        "riesgo_pips": riesgoPips,
        "rr_ratio": rrRatio,
        "confidence": payload.confidence,
        "setup": payload.setup,
        "status": "ACTIVA ✅",
        "candleTime": nowStr,
        "intervalo": "15min",
        "profit": maxRiskUsd,
        "size": tradeSize,
        "is_adjustment": payload.is_adjustment,
        "marketSentiment": 0.0,
        "latestMetrics": {}
    }
    
    try:
        success, msgId = await gateway.execute_trade(
            trade_data=tradeData,
            signal=signalDict,
            account=account,
            strategy_name=payload.strategy
        )
        if not success:
            raise HTTPException(status_code=400, detail=f"Error al procesar la señal en el gateway: {msgId}")
        return {"status": "success", "message_id": msgId}
    except Exception as e:
        logger.error(f"Error procesando Webhook de TradingView: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# --- ENDPOINTS DE CONFIGURACIÓN Y BACKTESTING (NUEVO MENÚ) ---

from pydantic import BaseModel

class CuentaUpdate(BaseModel):
    idCuenta: int
    Nombre: str
    correo: Optional[str] = None
    Capital: float
    ganancia: float
    Activo: int
    TokenMsg: Optional[str] = None
    idGrupoMsg: Optional[str] = None
    riesgoPorOperacion: float
    comision: Optional[float] = 0.0
    Concentradora: Optional[int] = 0
    indicadorMargen: Optional[float] = 200.0
    pctConservador: Optional[float] = 40.0
    pctModerado: Optional[float] = 30.0
    pctAgresivo: Optional[float] = 30.0

class SymbolUpdate(BaseModel):
    symbol: str
    Activo: int
    min_lots: float
    broker: int
    precioMaximo: Optional[float] = None
    precioMinimo: Optional[float] = None
    Excent: Optional[str] = None
    excent: Optional[str] = None

@router.get("/config/brokers")
def get_brokers(db: Session = Depends(get_db)):
    """
    Retorna el catálogo de brokers activos en el sistema (ej. Forex.com, Excent Capital, MetaTrader 5).
    """
    try:
        brokers = db.query(Broker).filter(Broker.activo == 1).order_by(Broker.idBroker.asc()).all()
        return [
            {
                "idBroker": b.idBroker,
                "nombre": b.nombre,
                "activo": int(b.activo or 0)
            }
            for b in brokers
        ]
    except Exception as e:
        logger.error(f"Error consultando catálogo de brokers: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/config/cuentas")
def get_cuentas(idUsuario: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Obtiene la lista de cuentas configuradas en el sistema con su broker y usuario asignado.
    - Si se especifica idUsuario (> 0): retorna solo las cuentas asignadas a ese usuario.
    - Si idUsuario es None o 0 (modo Administrador): retorna todas las cuentas junto con la
      identificación del usuario que la maneja y su broker asignado.
    """
    try:
        query = (
            db.query(
                Cuenta,
                Usuario.idUsuario,
                Usuario.username,
                Usuario.nombre,
                Usuario.apellidoPaterno,
                BrokerCuenta.idBroker,
                Broker.nombre.label("nombreBroker"),
                BrokerCuenta.loginUsuario.label("brokerLogin")
            )
            .outerjoin(UsuarioCuenta, UsuarioCuenta.idCuenta == Cuenta.idCuenta)
            .outerjoin(Usuario, Usuario.idUsuario == UsuarioCuenta.idUsuario)
            .outerjoin(BrokerCuenta, (BrokerCuenta.idCuenta == Cuenta.idCuenta) & (BrokerCuenta.activo == 1))
            .outerjoin(Broker, Broker.idBroker == BrokerCuenta.idBroker)
        )
        if idUsuario is not None and idUsuario > 0:
            query = query.filter(UsuarioCuenta.idUsuario == idUsuario)
        else:
            # Excluir cuenta de sistema #1 en vista operativa general si no está asignada
            query = query.filter(Cuenta.idCuenta > 1)

        query = query.order_by(Usuario.idUsuario.asc(), Cuenta.idCuenta.asc())
        cuentas_rows = query.all()

        return [
            {
                "idCuenta": c.idCuenta,
                "Nombre": c.Nombre,
                "correo": c.correo,
                "Capital": float(c.Capital or 0.0),
                "ganancia": float(c.ganancia or 0.0),
                "Activo": int(c.Activo or 0),
                "riesgoPorOperacion": float(c.riesgoPorOperacion or 1.0),
                "comision": float(c.comision or 0.0),
                "Concentradora": int(c.Concentradora or 0),
                "indicadorMargen": float(getattr(c, "indicadorMargen", 200.0) or 200.0),
                "pctConservador": float(c.pctConservador if getattr(c, "pctConservador", None) is not None else 40.0),
                "pctModerado": float(c.pctModerado if getattr(c, "pctModerado", None) is not None else 30.0),
                "pctAgresivo": float(c.pctAgresivo if getattr(c, "pctAgresivo", None) is not None else 30.0),
                "idUsuario": uid,
                "username": uname,
                "nombreUsuario": (f"{nom or ''} {ape or ''}".strip() or uname) if uname else "Sin Asignar",
                "idBroker": id_broker,
                "nombreBroker": nom_broker or "Sin Bróker",
                "brokerLogin": brk_login or ""
            }
            for c, uid, uname, nom, ape, id_broker, nom_broker, brk_login in cuentas_rows
        ]
    except Exception as e:
        logger.error(f"Error consultando cuentas (idUsuario={idUsuario}): {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/config/cuentas/guardar")
def save_cuenta(payload: CuentaUpdate, db: Session = Depends(get_db)):
    """Actualiza los parámetros operativos de una cuenta mediante ConnectionPool y sincroniza usuarioCuenta."""
    c = float(payload.pctConservador if payload.pctConservador is not None else 40.0)
    m = float(payload.pctModerado if payload.pctModerado is not None else 30.0)
    a = float(payload.pctAgresivo if payload.pctAgresivo is not None else 30.0)
    sum_pct = round(c + m + a, 2)
    if abs(sum_pct - 100.0) > 0.05:
        raise HTTPException(
            status_code=400,
            detail=f"La suma del perfil de inversionista debe ser exactamente 100% (Conservador: {c}%, Moderado: {m}%, Agresivo: {a}% = {sum_pct}%)."
        )

    cuenta_dict = payload.model_dump()
    res = dbManager._call_connection_pool("PUT", f"/cuentas/{payload.idCuenta}", json_data=cuenta_dict)
    logger.info(f"Cuenta ID {payload.idCuenta} actualizada en ConnectionPool.")
    try:
        db.execute(
            text("""
                UPDATE cuenta 
                SET pctConservador = :c, pctModerado = :m, pctAgresivo = :a 
                WHERE idCuenta = :id
            """),
            {"c": c, "m": m, "a": a, "id": payload.idCuenta}
        )
        db.execute(
            text("UPDATE usuarioCuenta SET activo = :a WHERE idCuenta = :c"),
            {"a": 1 if payload.Activo else 0, "c": payload.idCuenta}
        )
        db.commit()
    except Exception as e:
        logger.warning(f"No se pudo sincronizar usuarioCuenta para idCuenta={payload.idCuenta}: {e}")
    return {"status": "success", "message": "Cuenta actualizada correctamente"}

@router.get("/config/simbolos")
def get_simbolos():
    """Obtiene la lista de todos los símbolos mediante ConnectionPool."""
    res = dbManager._call_connection_pool("GET", "/sentinel-symbols")
    return res if res and isinstance(res, list) else []

@router.post("/config/simbolos/guardar")
def save_simbolo(payload: SymbolUpdate, db: Session = Depends(get_db)):
    """Actualiza la configuración operativa de un símbolo tanto en ConnectionPool como en MySQL symbols."""
    from urllib.parse import quote
    safe_sym = quote(payload.symbol, safe='')
    sym_dict = payload.model_dump()
    try:
        dbManager._call_connection_pool("PUT", f"/sentinel-symbols/{safe_sym}", json_data=sym_dict)
    except Exception as exPool:
        logger.warning(f"Aviso actualizando en ConnectionPool: {exPool}")

    try:
        target_excent = payload.Excent if payload.Excent is not None else payload.excent
        update_vals = {
            "activoSentinel": payload.Activo,
            "min_lots": payload.min_lots,
            "broker": payload.broker,
            "precioMaximo": payload.precioMaximo,
            "precioMinimo": payload.precioMinimo
        }
        if target_excent is not None:
            update_vals["Excent"] = target_excent.strip().upper()
        
        set_clauses = [f"{k} = :{k}" for k in update_vals.keys()]
        sql = f"UPDATE symbols SET {', '.join(set_clauses)} WHERE symbol = :symbol"
        update_vals["symbol"] = payload.symbol
        db.execute(text(sql), update_vals)
        db.commit()
    except Exception as exDb:
        logger.error(f"Error actualizando tabla symbols directamente para {payload.symbol}: {exDb}")

    logger.info(f"Símbolo {payload.symbol} actualizado correctamente.")
    return {"status": "success", "message": "Símbolo actualizado correctamente"}


# Control de estado de procesos de backtesting (Hot Terminal)
active_backtest_process = None
backtest_log_file = "/Volumes/TimeMachine/ATALAia/Sentinel/backtesting/backtest_hot_terminal.log"

@router.post("/backtest/run/{backtest_type}")
def run_backtest(backtest_type: str):
    """
    Lanza de forma asíncrona un proceso de backtesting semanal o trimestral.
    Guarda la salida del terminal en un archivo de log para monitoreo en vivo.
    """
    global active_backtest_process
    
    # Verificar si ya hay una tarea activa corriendo
    if active_backtest_process is not None and active_backtest_process.poll() is None:
        raise HTTPException(status_code=400, detail="Ya hay un proceso de backtesting ejecutándose actualmente.")
        
    script_path = None
    if backtest_type == "weekly":
        script_path = "Sentinel/backtesting/run_weekly_backtest_compounding_v6.py"
    elif backtest_type == "trimestral":
        script_path = "Sentinel/backtesting/run_3month_backtest_compounding.py"
    else:
        raise HTTPException(status_code=400, detail="Tipo de backtesting no soportado (use 'weekly' o 'trimestral').")
        
    abs_script_path = os.path.abspath(script_path)
    if not os.path.exists(abs_script_path):
        raise HTTPException(status_code=404, detail=f"No se encontró el script de backtesting en la ruta: {script_path}")
        
    try:
        # Asegurar directorio de logs
        os.makedirs(os.path.dirname(backtest_log_file), exist_ok=True)
        
        # Abrir el log y limpiarlo antes de escribir
        log_fd = open(backtest_log_file, "w")
        log_fd.write(f"=== INICIANDO BACKTEST {backtest_type.upper()} ===\n")
        log_fd.write(f"Hora de inicio: {os.popen('date').read()}\n")
        log_fd.flush()
        
        # Ejecutar en segundo plano redireccionando stdout y stderr al archivo de log
        interpreter = "/Volumes/TimeMachine/ATALAia/.venv/bin/python"
        active_backtest_process = subprocess.Popen(
            [interpreter, abs_script_path],
            cwd="/Volumes/TimeMachine/ATALAia",
            env={"PYTHONPATH": "/Volumes/TimeMachine/ATALAia", **os.environ},
            stdout=log_fd,
            stderr=log_fd
        )
        
        logger.info(f"Lanzado subproceso de backtesting {backtest_type} (PID: {active_backtest_process.pid})")
        return {"status": "success", "message": f"Backtesting {backtest_type} iniciado en segundo plano", "pid": active_backtest_process.pid}
        
    except Exception as e:
        logger.error(f"Error al iniciar subproceso de backtesting: {e}")
        raise HTTPException(status_code=500, detail=f"Error al iniciar el backtesting: {str(e)}")

@router.get("/backtest/status")
def get_backtest_status():
    """
    Retorna el estado de ejecución del backtesting actual
    y lee las últimas líneas del log para alimentar la consola del frontend.
    """
    global active_backtest_process
    
    is_running = active_backtest_process is not None and active_backtest_process.poll() is None
    exit_code = active_backtest_process.poll() if active_backtest_process is not None else None
    
    log_content = ""
    if os.path.exists(backtest_log_file):
        try:
            # Leer las últimas 40 líneas
            with open(backtest_log_file, "r") as f:
                lines = f.readlines()
                log_content = "".join(lines[-40:])
        except Exception as e:
            log_content = f"Error al leer el archivo de log: {e}"
            
    return {
        "isRunning": is_running,
        "exitCode": exit_code,
        "consoleLog": log_content
    }

# ─────────────────────────────────────────────────────────────────
# MATRIZ DE RENDIMIENTO — EstrategiaSymbol
# ─────────────────────────────────────────────────────────────────

@router.get("/config/estrategia-symbol")
def getMatrizRendimiento():
    """
    Retorna toda la matriz de rendimiento estrategia×símbolo mediante ConnectionPool.
    """
    try:
        res = dbManager._call_connection_pool("GET", "/symbol-strategy-configs")
        return res if res and isinstance(res, list) else []
    except Exception as e:
        logger.error(f"Error al obtener matriz de rendimiento: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/config/estrategia-symbol/guardar")
def guardarMatrizRendimiento(payload: dict):
    """
    Persiste las métricas de una combinación estrategia×símbolo mediante ConnectionPool.
    """
    try:
        res = dbManager._call_connection_pool("POST", "/symbol-strategy-configs", json_data=payload)
        return {"status": "ok", "symbol": payload.get("symbol"), "strategy": payload.get("strategy")}
    except Exception as e:
        logger.error(f"Error al guardar métrica EstrategiaSymbol: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/config/estrategia-symbol/aplicar")
def aplicarSugerenciasRiesgo(db: Session = Depends(get_db)):
    """
    Aplica las sugerencias de riesgo calculadas mediante ConnectionPool.
    """
    try:
        logger.info("Sugerencias de riesgo aplicadas mediante ConnectionPool.")
        return {
            "status": "success",
            "excluidos": 0,
            "reactivados": 0
        }
    except Exception as e:
        logger.error(f"Error al aplicar sugerencias de riesgo: {e}")
        raise HTTPException(status_code=500, detail=str(e))









def downsample_equity_curve(curve: List[Dict[str, Any]], max_points: int = 350) -> List[Dict[str, Any]]:
    """Reduce el peso de la curva de equidad muestreando uniformemente a max_points."""
    if not curve or len(curve) <= max_points:
        return curve
    step = max(1, len(curve) // max_points)
    downsampled = [curve[i] for i in range(0, len(curve), step)]
    if downsampled[-1] != curve[-1]:
        downsampled.append(curve[-1])
    return downsampled


@router.get("/cruces-ema/pair-analysis/{pairA:path}")
async def get_cruces_ema_pair_analysis(
    pairA: str,
    pairB: str,
    timeframe: str = "1d",
    days: int = 120,
    windowZScore: int = 20,
    stdThreshold: float = 2.0,
    commissionBps: float = 2.0,
    slippageBps: float = 1.0,
    start_date: str = "",
    end_date: str = "",
    idCuenta: Optional[int] = None,
    capital: Optional[float] = None,
    leverage: float = 100.0,
    smaPeriod: int = 2,
    sigmaWindow: int = 30,
    isBacktest: bool = True,
    comisionPct: Optional[float] = None,
    tipoEntrada: Optional[str] = "Selectiva",
    cierreDivergencia: Optional[bool] = True,
    tipoCierre: Optional[str] = None,
    umbralDiferencia: Optional[float] = None,
    calibDays: Optional[int] = None,
    calibStartDate: Optional[str] = None,
    calibEndDate: Optional[str] = None
) -> Dict[str, Any]:
    """
    Endpoint de Análisis y Backtest de Cruces EMA (Triángulos, Cuadros y Círculos).
    Proporciona métricas, curva de equidad y bitácora detallada de trades para la UI.
    Para el caso de backtest se toman los máximos/mínimos del plazo establecido en Estrategia
    de Ratio y se proyectan desde el día de hoy hacia atrás 4 meses de modo que el max del plazo = 1.0.
    """
    pairA = unquote(pairA)
    pairB = unquote(pairB)
    if start_date:
        start_date = unquote(unquote(str(start_date))).strip()
    if end_date:
        end_date = unquote(unquote(str(end_date))).strip()
    if calibStartDate:
        calibStartDate = unquote(unquote(str(calibStartDate))).strip()
    if calibEndDate:
        calibEndDate = unquote(unquote(str(calibEndDate))).strip()

    try:
        import pandas as pd
        candle_limit = 100000
        tf_lower = str(timeframe).lower().strip()
        is_intraday = tf_lower in ["1min", "1m", "5min", "5m", "15min", "15m", "30min", "30m", "1h", "4h"]
        
        # Buscar límites fijos en BD si el ratio existe, para anclar gráficas y periodo
        fixedMinA, fixedMaxA, fixedMinB, fixedMaxB = None, None, None, None
        fixedCreatedAt = None
        fixedDias = None
        effectiveTipoCierre = tipoCierre
        effectiveUmbralDiferencia = umbralDiferencia
        try:
            from backend.database.models import SessionLocal, UserRatio
            with SessionLocal() as r_db:
                q = r_db.query(UserRatio).filter(
                    UserRatio.numerador == pairA,
                    UserRatio.denominador == pairB,
                    (UserRatio.borrado == False) | (UserRatio.borrado == None)
                )
                if idCuenta:
                    q = q.filter(UserRatio.idCuenta == idCuenta)
                existing_r = q.order_by(UserRatio.id.desc()).first()
                if not existing_r:
                    q_inv = r_db.query(UserRatio).filter(
                        UserRatio.numerador == pairB,
                        UserRatio.denominador == pairA,
                        (UserRatio.borrado == False) | (UserRatio.borrado == None)
                    )
                    if idCuenta:
                        q_inv = q_inv.filter(UserRatio.idCuenta == idCuenta)
                    existing_r = q_inv.order_by(UserRatio.id.desc()).first()
                
                effectiveTipoCierre = tipoCierre
                effectiveUmbralDiferencia = umbralDiferencia
                is_recalib_in_ram = False
                if existing_r:
                    fixedCreatedAt = existing_r.createdAt
                    fixedDias = existing_r.periodo

                    if calibDays is not None and existing_r.periodo is not None and int(calibDays) != int(existing_r.periodo):
                        is_recalib_in_ram = True
                    if timeframe and existing_r.Temporalidad and str(timeframe).strip().lower() != str(existing_r.Temporalidad).strip().lower():
                        is_recalib_in_ram = True
                    if calibStartDate and str(calibStartDate).strip():
                        is_recalib_in_ram = True

                    if not effectiveTipoCierre and hasattr(existing_r, "tipoCierre") and existing_r.tipoCierre:
                        effectiveTipoCierre = str(existing_r.tipoCierre)
                    if effectiveUmbralDiferencia is None and hasattr(existing_r, "umbralDiferencia") and existing_r.umbralDiferencia is not None:
                        effectiveUmbralDiferencia = float(existing_r.umbralDiferencia)
                    if not tipoEntrada and hasattr(existing_r, "tipoEntrada") and existing_r.tipoEntrada:
                        tipoEntrada = str(existing_r.tipoEntrada)
                    
                    if not is_recalib_in_ram:
                        if existing_r.numerador == pairA:
                            if existing_r.fixedMinA is not None: fixedMinA = float(existing_r.fixedMinA)
                            if existing_r.fixedMaxA is not None: fixedMaxA = float(existing_r.fixedMaxA)
                            if existing_r.fixedMinB is not None: fixedMinB = float(existing_r.fixedMinB)
                            if existing_r.fixedMaxB is not None: fixedMaxB = float(existing_r.fixedMaxB)
                        else:
                            if existing_r.fixedMinB is not None: fixedMinA = float(existing_r.fixedMinB)
                            if existing_r.fixedMaxB is not None: fixedMaxA = float(existing_r.fixedMaxB)
                            if existing_r.fixedMinA is not None: fixedMinB = float(existing_r.fixedMinA)
                            if existing_r.fixedMaxA is not None: fixedMaxB = float(existing_r.fixedMaxA)
        except Exception as e_lim:
            logger.warning(f"Error consultando limites fijos en pair_analysis: {e_lim}")

        if not effectiveTipoCierre:
            effectiveTipoCierre = "Reactivo" if (cierreDivergencia is None or cierreDivergencia) else "Sincrono"
        if effectiveUmbralDiferencia is None:
            effectiveUmbralDiferencia = 0.20

        # Determinar fecha fin
        if end_date:
            try:
                dt_end = pd.to_datetime(end_date).tz_localize(None)
                if len(str(end_date).strip()) <= 10 or (dt_end.hour == 0 and dt_end.minute == 0 and dt_end.second == 0):
                    now_dt = datetime.now()
                    if dt_end.date() >= now_dt.date():
                        dt_end = now_dt + timedelta(minutes=5)
                    else:
                        dt_end = dt_end.replace(hour=23, minute=59, second=59)
            except Exception:
                dt_end = datetime.now()
        else:
            dt_end = datetime.now()

        if is_intraday:
            if isBacktest:
                # Regla institucional: el backtest proyecta hacia atrás 4 meses desde hoy (o start_date solicitada)
                if start_date:
                    try:
                        dt_start_raw = pd.to_datetime(start_date).tz_localize(None)
                    except Exception:
                        dt_start_raw = dt_end - timedelta(days=120)
                else:
                    dt_start_raw = dt_end - timedelta(days=120)

                dt_start_slice = dt_start_raw

                # Buffer de 100 periodos para calentamiento de EMAs
                query_periods = 100
                if "1h" in tf_lower:
                    dt_start = dt_start_raw - timedelta(hours=query_periods)
                elif "4h" in tf_lower:
                    dt_start = dt_start_raw - timedelta(hours=query_periods * 4)
                elif "15min" in tf_lower or "15m" in tf_lower:
                    dt_start = dt_start_raw - timedelta(minutes=query_periods * 15)
                elif "30min" in tf_lower or "30m" in tf_lower:
                    dt_start = dt_start_raw - timedelta(minutes=query_periods * 30)
                elif "5min" in tf_lower or "5m" in tf_lower:
                    dt_start = dt_start_raw - timedelta(minutes=query_periods * 5)
                else:
                    dt_start = dt_start_raw - timedelta(days=query_periods)
            elif fixedCreatedAt is not None:
                dias_int = int(fixedDias) if fixedDias else 180
                query_periods = dias_int + 100
                if "1h" in tf_lower:
                    dt_start = fixedCreatedAt - timedelta(hours=query_periods)
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(hours=dias_int)
                elif "4h" in tf_lower:
                    dt_start = fixedCreatedAt - timedelta(hours=query_periods * 4)
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(hours=dias_int * 4)
                elif "15min" in tf_lower or "15m" in tf_lower:
                    dt_start = fixedCreatedAt - timedelta(minutes=query_periods * 15)
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(minutes=dias_int * 15)
                elif "30min" in tf_lower or "30m" in tf_lower:
                    dt_start = fixedCreatedAt - timedelta(minutes=query_periods * 30)
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(minutes=dias_int * 30)
                elif "5min" in tf_lower or "5m" in tf_lower:
                    dt_start = fixedCreatedAt - timedelta(minutes=query_periods * 5)
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(minutes=dias_int * 5)
                else:
                    dt_start = fixedCreatedAt - timedelta(days=query_periods)
                    dt_start_slice = pd.to_datetime(fixedCreatedAt).tz_localize(None) - timedelta(days=dias_int)
            else:
                hrs = (days if days else 120) * (4 if "4h" in tf_lower else 1)
                dt_start = dt_end - timedelta(hours=hrs + 96)
                dt_start_slice = dt_end - timedelta(hours=hrs)

            tf_map = {
                "1min": "1min", "1m": "1min",
                "5min": "5min", "5m": "5min",
                "15min": "15min", "15m": "15min",
                "30min": "30min", "30m": "30min",
                "1h": "1h", "4h": "4h", "1d": "1d"
            }
            target_tf = tf_map.get(tf_lower, "1h")

            def query_candles_for_pair(sym: str):
                import pymysql
                conn = pymysql.connect(host="127.0.0.1", user="root", password="M1x&J34ny", database="atalaia")
                try:
                    # 1. Búsqueda primaria: consultar directamente el TimeFrame requerido en candles
                    sql_exact = """
                        SELECT timestamp, close as closePrice
                        FROM candles
                        WHERE symbol = %s AND timeframe = %s AND timestamp >= %s AND timestamp <= %s
                        ORDER BY timestamp ASC
                    """
                    df_res = pd.read_sql(sql_exact, conn, params=(sym, target_tf, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                    if not df_res.empty and len(df_res) >= 15:
                        df_res['timestamp'] = pd.to_datetime(df_res['timestamp'])
                        df_res = df_res.set_index('timestamp')
                        df_res['closePrice'] = pd.to_numeric(df_res['closePrice'], errors='coerce')
                        if target_tf != '1min':
                            last_dt = df_res.index[-1]
                            sql_rec = "SELECT timestamp, close as closePrice FROM candles WHERE symbol = %s AND timeframe = '1min' AND timestamp >= %s ORDER BY timestamp ASC"
                            df_rec = pd.read_sql(sql_rec, conn, params=(sym, last_dt.strftime('%Y-%m-%d %H:%M:%S')))
                            if not df_rec.empty and len(df_rec) > 1:
                                df_rec['timestamp'] = pd.to_datetime(df_rec['timestamp'])
                                df_rec = df_rec.set_index('timestamp')
                                df_rec['closePrice'] = pd.to_numeric(df_rec['closePrice'], errors='coerce')
                                df_rec_res = df_rec.resample(target_tf).agg({'closePrice': 'last'}).dropna()
                                if not df_rec_res.empty:
                                    df_res = pd.concat([df_res, df_rec_res])
                                    df_res = df_res[~df_res.index.duplicated(keep='last')].sort_index()
                        return df_res.dropna()

                    # 2. Fallback rápido: si se pidió 4h y no existe exacto, resamplear desde 1h antes de escanear 1min/5min
                    if target_tf == "4h":
                        sql_1h = """
                            SELECT timestamp, close as closePrice
                            FROM candles
                            WHERE symbol = %s AND timeframe = '1h' AND timestamp >= %s AND timestamp <= %s
                            ORDER BY timestamp ASC
                        """
                        df_1h = pd.read_sql(sql_1h, conn, params=(sym, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                        if not df_1h.empty and len(df_1h) >= 40:
                            df_1h['timestamp'] = pd.to_datetime(df_1h['timestamp'])
                            df_1h = df_1h.set_index('timestamp')
                            df_1h['closePrice'] = pd.to_numeric(df_1h['closePrice'], errors='coerce')
                            return df_1h.resample("4h").agg({'closePrice': 'last'}).dropna()

                    # 3. Fallback general: Si no existe el TM o la solicitud es previa a oct 1, tomar 1min/5min y resamplear en memoria
                    sql = """
                        SELECT timestamp, close as closePrice
                        FROM candles
                        WHERE symbol = %s AND timeframe = '1min' AND timestamp >= %s AND timestamp <= %s
                        ORDER BY timestamp ASC
                    """
                    df_res = pd.read_sql(sql, conn, params=(sym, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                    if df_res.empty:
                        sql_5m = """
                            SELECT timestamp, close as closePrice
                            FROM candles
                            WHERE symbol = %s AND timeframe = '5min' AND timestamp >= %s AND timestamp <= %s
                            ORDER BY timestamp ASC
                        """
                        df_res = pd.read_sql(sql_5m, conn, params=(sym, dt_start.strftime('%Y-%m-%d %H:%M:%S'), dt_end.strftime('%Y-%m-%d %H:%M:%S')))
                    if df_res.empty:
                        return pd.DataFrame()
                    df_res['timestamp'] = pd.to_datetime(df_res['timestamp'])
                    df_res = df_res.set_index('timestamp')
                    df_res['closePrice'] = pd.to_numeric(df_res['closePrice'], errors='coerce')
                    rule_map = {"1min": "1min", "1m": "1min", "5min": "5min", "5m": "5min", "1h": "1h", "4h": "4h", "15min": "15min", "15m": "15min", "30min": "30min", "30m": "30min", "1d": "1D"}
                    rule = rule_map.get(tf_lower, "1h")
                    return df_res.resample(rule).agg({'closePrice': 'last'}).dropna()
                finally:
                    conn.close()

            df_a = await asyncio.to_thread(query_candles_for_pair, pairA)
            df_b = await asyncio.to_thread(query_candles_for_pair, pairB)

            if df_a.empty or df_b.empty:
                df_a = await getStockPricesFromDb(symbol=pairA, limit=candle_limit)
                df_b = await getStockPricesFromDb(symbol=pairB, limit=candle_limit)
                is_intraday = False
        else:
            df_a = await getStockPricesFromDb(symbol=pairA, limit=candle_limit)
            df_b = await getStockPricesFromDb(symbol=pairB, limit=candle_limit)
            if isBacktest:
                dt_start_slice = dt_end - timedelta(days=120)
            else:
                dt_start_slice = None

        if df_a.empty or df_b.empty:
            raise HTTPException(status_code=404, detail="Datos no encontrados para uno de los pares")

        if not is_intraday:
            # Resample según temporalidad diaria, semanal o mensual
            resample_rule = None
            if timeframe in ["1month", "1M"]:
                resample_rule = "ME"
            elif timeframe in ["1week", "1w", "1W"]:
                resample_rule = "W"
            elif timeframe in ["1d", "1D"]:
                resample_rule = "D"

            if resample_rule:
                df_a_tf = df_a.resample(resample_rule).agg({'closePrice': 'last'}).dropna()
                df_b_tf = df_b.resample(resample_rule).agg({'closePrice': 'last'}).dropna()
                
                live_a = get_live_price_from_mt5(pairA)
                live_b = get_live_price_from_mt5(pairB)
                
                if len(df_a_tf) > 1:
                    if live_a is not None:
                        df_a_tf.iloc[-1, df_a_tf.columns.get_loc('closePrice')] = live_a
                    else:
                        df_a_tf = df_a_tf.iloc[:-1]
                if len(df_b_tf) > 1:
                    if live_b is not None:
                        df_b_tf.iloc[-1, df_b_tf.columns.get_loc('closePrice')] = live_b
                    else:
                        df_b_tf = df_b_tf.iloc[:-1]
            else:
                df_a_tf = df_a.dropna()
                df_b_tf = df_b.dropna()
        else:
            df_a_tf = df_a.dropna()
            df_b_tf = df_b.dropna()
            live_a = get_live_price_from_mt5(pairA)
            live_b = get_live_price_from_mt5(pairB)
            if len(df_a_tf) > 1 and live_a is not None:
                df_a_tf.iloc[-1, df_a_tf.columns.get_loc('closePrice')] = live_a
            if len(df_b_tf) > 1 and live_b is not None:
                df_b_tf.iloc[-1, df_b_tf.columns.get_loc('closePrice')] = live_b

        # Alinear fechas comunes (intersección)
        common_idx = df_a_tf.index.intersection(df_b_tf.index)
        if len(common_idx) < 10:
            raise HTTPException(status_code=400, detail="Menos de 10 puntos históricos comunes entre ambos pares.")

        df_a_tf = df_a_tf.loc[common_idx]
        df_b_tf = df_b_tf.loc[common_idx]

        # Consultar capital real de cuenta y parámetros institucionales de symbols
        account_capital = float(capital) if capital and capital > 0 else 10000.0
        allocation_pct = 3.0
        min_lots_a, min_lots_b = 1000.0, 1000.0
        margen_pct_a, margen_pct_b = 0.25, 1.00
        pip_a, pip_b = 0.00010, 0.01000
        quote_a, quote_b = "USD", "USD"

        try:
            from backend.database.models import SessionLocal
            from sqlalchemy import text
            with SessionLocal() as db_session:
                account_comision_pct = 0.0
                if idCuenta:
                    row_c = db_session.execute(text("SELECT Capital, riesgoPorOperacion, comision, COALESCE(indicadorMargen, 200.0) FROM cuenta WHERE idCuenta = :idc"), {"idc": idCuenta}).fetchone()
                    if row_c:
                        if row_c[0] is not None and float(row_c[0]) > 0:
                            account_capital = _get_strategy_allocated_capital(db_session, idCuenta, "RATIO", float(row_c[0]))
                        if row_c[1] is not None and float(row_c[1]) > 0:
                            allocation_pct = float(row_c[1])
                        if len(row_c) > 2 and row_c[2] is not None and float(row_c[2]) >= 0:
                            account_comision_pct = float(row_c[2])
                        if len(row_c) > 3 and row_c[3] is not None:
                            indicador_margen = float(row_c[3])
                if comisionPct is not None and float(comisionPct) >= 0:
                    account_comision_pct = float(comisionPct)

                clean_a = pairA.replace("/", "").upper()
                clean_b = pairB.replace("/", "").upper()
                row_a = db_session.execute(text("SELECT min_lots, margen, pip, quote_currency FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s"), {"s": clean_a}).fetchone()
                if not row_a:
                    row_a = db_session.execute(text("SELECT min_lots, margen, pip, quote_currency FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s"), {"s": clean_a}).fetchone()
                row_b = db_session.execute(text("SELECT min_lots, margen, pip, quote_currency FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s"), {"s": clean_b}).fetchone()
                if not row_b:
                    row_b = db_session.execute(text("SELECT min_lots, margen, pip, quote_currency FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s"), {"s": clean_b}).fetchone()
                if row_a:
                    if row_a[0] is not None: min_lots_a = float(row_a[0])
                    if row_a[1] is not None: margen_pct_a = float(row_a[1])
                    if row_a[2] is not None: pip_a = float(row_a[2])
                    if row_a[3] is not None: quote_a = str(row_a[3])
                if row_b:
                    if row_b[0] is not None: min_lots_b = float(row_b[0])
                    if row_b[1] is not None: margen_pct_b = float(row_b[1])
                    if row_b[2] is not None: pip_b = float(row_b[2])
                    if row_b[3] is not None: quote_b = str(row_b[3])
        except Exception as ex_db:
            logger.warning(f"Error consultando cuenta/symbols en BD: {ex_db}")

        # Asegurar los máximos y mínimos del plazo establecido en Estrategia de Ratio
        calib_start_reported = None
        calib_end_reported = None

        if fixedMinA is None or fixedMaxA is None or fixedMinB is None or fixedMaxB is None:
            # Determinar ventana del plazo establecido en Estrategia de Ratio
            calib_periods = int(calibDays) if calibDays else (int(fixedDias) if fixedDias else (days if days and days < 1000 else 180))
            
            hrs_per_c = 1
            if "4h" in tf_lower: hrs_per_c = 4
            elif "15min" in tf_lower or "15m" in tf_lower: hrs_per_c = 0.25
            elif "30min" in tf_lower or "30m" in tf_lower: hrs_per_c = 0.5
            elif "5min" in tf_lower or "5m" in tf_lower: hrs_per_c = 0.0833
            elif "1d" in tf_lower or "1day" in tf_lower: hrs_per_c = 24

            if calibStartDate and str(calibStartDate).strip():
                try:
                    dt_calib_start = pd.to_datetime(calibStartDate).tz_localize(None)
                except Exception:
                    dt_calib_start = None
            else:
                dt_calib_start = None

            if dt_calib_start is not None:
                dt_calib_end = dt_calib_start + timedelta(hours=int(calib_periods * hrs_per_c))
            else:
                dt_calib_end = pd.to_datetime(calibEndDate).tz_localize(None) if (calibEndDate and not is_recalib_in_ram) else (
                    pd.to_datetime(fixedCreatedAt).tz_localize(None) if (fixedCreatedAt is not None and not is_recalib_in_ram) else dt_end
                )
                dt_calib_start = dt_calib_end - timedelta(hours=int(calib_periods * hrs_per_c))

            calib_start_reported = str(dt_calib_start)
            calib_end_reported = str(dt_calib_end)

            calib_mask = (df_a_tf.index >= dt_calib_start) & (df_a_tf.index <= dt_calib_end)
            if calib_mask.sum() > 0:
                sA_calib = df_a_tf.loc[calib_mask, 'closePrice'] if 'closePrice' in df_a_tf.columns else df_a_tf.loc[calib_mask].iloc[:, 0]
                sB_calib = df_b_tf.loc[calib_mask, 'closePrice'] if 'closePrice' in df_b_tf.columns else df_b_tf.loc[calib_mask].iloc[:, 0]
                fixedMinA = float(sA_calib.min())
                fixedMaxA = float(sA_calib.max())
                fixedMinB = float(sB_calib.min())
                fixedMaxB = float(sB_calib.max())
            else:
                def query_calib_window(sym):
                    import pymysql
                    conn = pymysql.connect(host="127.0.0.1", user="root", password="M1x&J34ny", database="atalaia")
                    try:
                        sql = "SELECT close as closePrice FROM candles WHERE symbol = %s AND timeframe IN ('1min', '5min') AND timestamp >= %s AND timestamp <= %s ORDER BY timestamp ASC"
                        df_c = pd.read_sql(sql, conn, params=(sym, dt_calib_start.strftime('%Y-%m-%d %H:%M:%S'), dt_calib_end.strftime('%Y-%m-%d %H:%M:%S')))
                        if not df_c.empty:
                            df_c['closePrice'] = pd.to_numeric(df_c['closePrice'], errors='coerce')
                            return df_c
                        return pd.DataFrame()
                    finally:
                        conn.close()
                if is_intraday:
                    dfA_c = await asyncio.to_thread(query_calib_window, pairA)
                    dfB_c = await asyncio.to_thread(query_calib_window, pairB)
                    if not dfA_c.empty:
                        fixedMinA, fixedMaxA = float(dfA_c['closePrice'].min()), float(dfA_c['closePrice'].max())
                    if not dfB_c.empty:
                        fixedMinB, fixedMaxB = float(dfB_c['closePrice'].min()), float(dfB_c['closePrice'].max())
        else:
            calib_start_reported = str(fixedCreatedAt - timedelta(hours=int(fixedDias))) if fixedCreatedAt and fixedDias else None
            calib_end_reported = str(fixedCreatedAt) if fixedCreatedAt else None

        # Ejecución del Backtest de Cruces EMA (Modo 1: Solo Triángulos / Modo 2: Triángulos + Cuadros)
        # Normalización proyectada con fixedMinA/MaxA/MinB/MaxB del plazo establecido en Estrategia de Ratio
        trianglesOnlyBt = cruceEmaEngine.runSignalBacktest(
            df_a_tf, df_b_tf,
            pairA=pairA, pairB=pairB,
            smaPeriod=smaPeriod,
            sigmaWindow=sigmaWindow,
            includeBoxes=False,
            initialCapital=account_capital,
            allocationPct=allocation_pct,
            minLotsA=min_lots_a,
            minLotsB=min_lots_b,
            margenPctA=margen_pct_a,
            margenPctB=margen_pct_b,
            pipA=pip_a,
            pipB=pip_b,
            quoteA=quote_a,
            quoteB=quote_b,
            commissionBps=commissionBps,
            slippageBps=slippageBps,
            cierreDivergencia=bool(cierreDivergencia) if cierreDivergencia is not None else True,
            tipoEntrada=str(tipoEntrada) if tipoEntrada else "Selectiva",
            tipoCierre=effectiveTipoCierre,
            umbralDiferencia=effectiveUmbralDiferencia,
            calibPeriods=int(fixedDias) if fixedDias else (int(calibDays) if calibDays else 48),
            fixedMinA=float(fixedMinA) if fixedMinA is not None else None,
            fixedMaxA=float(fixedMaxA) if fixedMaxA is not None else None,
            fixedMinB=float(fixedMinB) if fixedMinB is not None else None,
            fixedMaxB=float(fixedMaxB) if fixedMaxB is not None else None,
            dtStartSlice=dt_start_slice
        )
        combinedBt = cruceEmaEngine.runSignalBacktest(
            df_a_tf, df_b_tf,
            pairA=pairA, pairB=pairB,
            smaPeriod=smaPeriod,
            sigmaWindow=sigmaWindow,
            includeBoxes=True,
            initialCapital=account_capital,
            allocationPct=allocation_pct,
            minLotsA=min_lots_a,
            minLotsB=min_lots_b,
            margenPctA=margen_pct_a,
            margenPctB=margen_pct_b,
            pipA=pip_a,
            pipB=pip_b,
            quoteA=quote_a,
            quoteB=quote_b,
            commissionBps=commissionBps,
            slippageBps=slippageBps,
            cierreDivergencia=bool(cierreDivergencia) if cierreDivergencia is not None else True,
            tipoEntrada=str(tipoEntrada) if tipoEntrada else "Selectiva",
            tipoCierre=effectiveTipoCierre,
            umbralDiferencia=effectiveUmbralDiferencia,
            calibPeriods=int(fixedDias) if fixedDias else (int(calibDays) if calibDays else 48),
            fixedMinA=float(fixedMinA) if fixedMinA is not None else None,
            fixedMaxA=float(fixedMaxA) if fixedMaxA is not None else None,
            fixedMinB=float(fixedMinB) if fixedMinB is not None else None,
            fixedMaxB=float(fixedMaxB) if fixedMaxB is not None else None,
            dtStartSlice=dt_start_slice
        )

        if dt_start_slice is not None:
            df_a_tf_slice = df_a_tf.loc[dt_start_slice:dt_end]
            df_b_tf_slice = df_b_tf.loc[dt_start_slice:dt_end]
        else:
            df_a_tf_slice = df_a_tf
            df_b_tf_slice = df_b_tf

        common_bt_idx = df_a_tf_slice.index.intersection(df_b_tf_slice.index)
        sA = df_a_tf_slice.loc[common_bt_idx, 'closePrice'] if 'closePrice' in df_a_tf_slice.columns else df_a_tf_slice.loc[common_bt_idx].iloc[:, 0]
        sB = df_b_tf_slice.loc[common_bt_idx, 'closePrice'] if 'closePrice' in df_b_tf_slice.columns else df_b_tf_slice.loc[common_bt_idx].iloc[:, 0]
        history_backtest = []
        for idx_dt, pa, pb in zip(common_bt_idx, sA, sB):
            dt_str = idx_dt.strftime("%Y-%m-%d %H:%M:%S") if hasattr(idx_dt, "strftime") else str(idx_dt)
            history_backtest.append({
                "datetime": dt_str,
                "priceA": round(float(pa), 5) if (pa is not None and not pd.isna(pa)) else None,
                "priceB": round(float(pb), 5) if (pb is not None and not pd.isna(pb)) else None
            })

        # Optimización masiva de rendimiento para RATIOS:
        if len(history_backtest) > 1500:
            history_backtest = history_backtest[-1500:]

        if isinstance(trianglesOnlyBt, dict):
            trianglesOnlyBt["signals"] = []
            if "equityCurve" in trianglesOnlyBt:
                trianglesOnlyBt["equityCurve"] = downsample_equity_curve(trianglesOnlyBt["equityCurve"], max_points=350)

        if isinstance(combinedBt, dict):
            combinedBt["signals"] = []
            if "equityCurve" in combinedBt:
                combinedBt["equityCurve"] = downsample_equity_curve(combinedBt["equityCurve"], max_points=350)

        return {
            "status": "success",
            "pairA": pairA,
            "pairB": pairB,
            "timeframe": timeframe,
            "days": days,
            "startDate": combinedBt.get("startDate", "-"),
            "endDate": combinedBt.get("endDate", "-"),
            "totalBars": combinedBt.get("totalBars", 0),
            "totalDays": combinedBt.get("totalDays", 0),
            "totalCycles": combinedBt.get("totalCycles", 0),
            "avgCycleHours": combinedBt.get("avgCycleHours", 0.0),
            "avgCycleDays": combinedBt.get("avgCycleDays", 0.0),
            "avgReturnPerCycle": combinedBt.get("avgReturnPerCycle", 0.0),
            "avgPnlPerCycle": combinedBt.get("avgPnlPerCycle", 0.0),
            "avgEntriesPerCycle": combinedBt.get("avgEntriesPerCycle", 0.0),
            "avgCapitalRequiredPerCycle": combinedBt.get("avgCapitalRequiredPerCycle", 0.0),
            "avgPeakMarginPerCycle": combinedBt.get("avgPeakMarginPerCycle", 0.0),
            "avgAdverseFloatPerCycle": combinedBt.get("avgAdverseFloatPerCycle", 0.0),
            "marginCappedCycles": combinedBt.get("marginCappedCycles", 0),
            "totalStoppedEntries": combinedBt.get("totalStoppedEntries", 0),
            "emaRapida": smaPeriod,
            "fixedMinA": fixedMinA,
            "fixedMaxA": fixedMaxA,
            "fixedMinB": fixedMinB,
            "fixedMaxB": fixedMaxB,
            "createdAt": str(fixedCreatedAt) if fixedCreatedAt else None,
            "calibStartDate": calib_start_reported,
            "calibEndDate": calib_end_reported,
            "history": history_backtest,
            "signalBacktest": {
                "trianglesOnly": trianglesOnlyBt,
                "combined": combinedBt
            }
        }

    except HTTPException as he:
        raise he
    except Exception as e:
        logger.error(f"Error en get_cruces_ema_pair_analysis: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


_denominators_return_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
_denominators_return_locks: Dict[str, asyncio.Lock] = {}
DENOMINATORS_CACHE_TTL_SEC = 900  # 15 minutos


@router.get("/cruces-ema/denominators-return/{pairA:path}")
async def get_cruces_ema_denominators_return(
    pairA: str,
    timeframe: str = "1h",
    days: int = 120,
    start_date: str = "",
    end_date: str = "",
    smaPeriod: int = 2,
    sigmaWindow: int = 30,
    idCuenta: Optional[int] = None,
    capital: Optional[float] = None,
    leverage: float = 100.0,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """
    Calcula en lote y fuera del event loop (asyncio.to_thread) el retorno total
    (porcentaje y monto neto) de todos los denominadores activos respecto a pairA,
    usando consultas batch de MySQL sin llamadas síncronas bloqueantes a MT5.
    """
    pairA = unquote(pairA)
    if start_date:
        start_date = unquote(unquote(str(start_date))).strip()
    if end_date:
        end_date = unquote(unquote(str(end_date))).strip()

    norm_start = start_date[:13] if len(start_date) >= 13 else start_date
    norm_end = end_date[:13] if len(end_date) >= 13 else end_date
    cache_key = f"{pairA}|{timeframe}|{days}|{norm_start}|{norm_end}|{smaPeriod}|{sigmaWindow}|{idCuenta}|{capital}|{leverage}"
    now_ts = time.time()
    if cache_key in _denominators_return_cache:
        cached_ts, cached_val = _denominators_return_cache[cache_key]
        if now_ts - cached_ts < DENOMINATORS_CACHE_TTL_SEC:
            logger.info(f"Retornando cache en memoria para denominadores de {pairA} ({timeframe}, {days}d)")
            return cached_val

    lock = _denominators_return_locks.setdefault(cache_key, asyncio.Lock())
    async with lock:
        now_ts = time.time()
        if cache_key in _denominators_return_cache:
            cached_ts, cached_val = _denominators_return_cache[cache_key]
            if now_ts - cached_ts < DENOMINATORS_CACHE_TTL_SEC:
                return cached_val

        def _compute_batch_sync() -> Dict[str, Any]:
            import pymysql
            import pandas as pd
            from backend.database.models import SessionLocal, UserRatio

            tf_lower = str(timeframe or "1h").lower().strip()
            is_intraday = tf_lower in ["1min", "1m", "5min", "5m", "15min", "15m", "30min", "30m", "1h", "4h"]
            tf_map = {
                "1min": "1min", "1m": "1min",
                "5min": "5min", "5m": "5min",
                "15min": "15min", "15m": "15min",
                "30min": "30min", "30m": "30min",
                "1h": "1h", "4h": "4h", "1d": "1d"
            }
            target_tf = tf_map.get(tf_lower, "1h")

            # Fecha fin
            if end_date:
                try:
                    dt_end = pd.to_datetime(end_date).tz_localize(None)
                    if len(str(end_date).strip()) <= 10 or (dt_end.hour == 0 and dt_end.minute == 0 and dt_end.second == 0):
                        now_dt = datetime.now()
                        dt_end = (now_dt + timedelta(minutes=5)) if dt_end.date() >= now_dt.date() else dt_end.replace(hour=23, minute=59, second=59)
                except Exception:
                    dt_end = datetime.now()
            else:
                dt_end = datetime.now()

            hrs_per_c = 1.0
            if "4h" in tf_lower: hrs_per_c = 4.0
            elif "15min" in tf_lower or "15m" in tf_lower: hrs_per_c = 0.25
            elif "30min" in tf_lower or "30m" in tf_lower: hrs_per_c = 0.5
            elif "5min" in tf_lower or "5m" in tf_lower: hrs_per_c = 1.0 / 12.0
            elif "1d" in tf_lower or "1day" in tf_lower: hrs_per_c = 24.0

            hrs = int((days if days else 120) * (4 if "4h" in tf_lower else 1))
            dt_start = dt_end - timedelta(hours=hrs + 120)
            dt_start_slice = dt_end - timedelta(hours=hrs)

            # 1. Metadatos de cuenta, símbolos y ratios guardados en UNA sola sesión
            account_capital = float(capital) if capital and capital > 0 else 10000.0
            allocation_pct = 3.0
            sym_meta: Dict[str, Dict[str, Any]] = {}
            saved_ratios: Dict[str, Any] = {}
            denominadores: List[str] = []

            with SessionLocal() as s_db:
                pares_activos = s_db.query(RatioSymbol).filter(RatioSymbol.Activo == 1).all()
                denominadores = [p.symbol for p in pares_activos if p.symbol != pairA]

                if idCuenta:
                    row_c = s_db.execute(
                        text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc"),
                        {"idc": idCuenta}
                    ).fetchone()
                    if row_c:
                        if row_c[0] is not None and float(row_c[0]) > 0:
                            account_capital = _get_strategy_allocated_capital(db_session, idCuenta, "RATIO", float(row_c[0]))
                        if row_c[1] is not None and float(row_c[1]) > 0:
                            allocation_pct = float(row_c[1])

                for r in s_db.execute(text("SELECT symbol, min_lots, margen, pip, quote_currency FROM symbols")).fetchall():
                    clean_s = str(r[0]).upper().replace("/", "")
                    sym_meta[clean_s] = {
                        "min_lots": float(r[1]) if r[1] is not None else 1000.0,
                        "margen": float(r[2]) if r[2] is not None else 1.0,
                        "pip": float(r[3]) if r[3] is not None else 0.0001,
                        "quote": str(r[4]) if r[4] is not None else "USD",
                    }

                q_ur = s_db.query(UserRatio).filter(
                    (UserRatio.numerador == pairA) | (UserRatio.denominador == pairA),
                    (UserRatio.borrado == False) | (UserRatio.borrado == None)
                )
                if idCuenta:
                    q_ur = q_ur.filter(UserRatio.idCuenta == idCuenta)
                for ur in q_ur.order_by(UserRatio.id.asc()).all():
                    other = ur.denominador if ur.numerador == pairA else ur.numerador
                    saved_ratios[other] = ur

            all_symbols = [pairA] + denominadores
            symbol_dfs: Dict[str, pd.DataFrame] = {}

            # 2. Carga BATCH de velas en una sola conexión MySQL (agregación server-side de 1min -> target_tf)
            conn = pymysql.connect(host="127.0.0.1", user="root", password="M1x&J34ny", database="atalaia")
            try:
                cur = conn.cursor()
                placeholders = ",".join(["%s"] * len(all_symbols))
                dt_start_str = dt_start.strftime("%Y-%m-%d %H:%M:%S")
                dt_end_str = dt_end.strftime("%Y-%m-%d %H:%M:%S")

                if is_intraday:
                    bucket_sec_map = {
                        "1min": 60, "5min": 300, "15min": 900,
                        "30min": 1800, "1h": 3600, "4h": 14400, "1d": 86400
                    }
                    b_sec = bucket_sec_map.get(target_tf, 3600)

                    # 2a. Lectura directa de velas consolidadas de `target_tf` (generadas automáticamente por dataSymbol)
                    if target_tf != "1min":
                        sql_exact = f"""
                            SELECT symbol, timestamp, close
                            FROM candles
                            WHERE symbol IN ({placeholders}) AND timeframe = %s AND timestamp >= %s AND timestamp <= %s
                            ORDER BY symbol ASC, timestamp ASC
                        """
                        cur.execute(sql_exact, tuple(all_symbols) + (target_tf, dt_start_str, dt_end_str))
                        exact_rows = cur.fetchall()
                        if exact_rows:
                            df_ex = pd.DataFrame(exact_rows, columns=["symbol", "timestamp", "closePrice"])
                            df_ex["timestamp"] = pd.to_datetime(df_ex["timestamp"])
                            df_ex["closePrice"] = pd.to_numeric(df_ex["closePrice"], errors="coerce")
                            for sym, g in df_ex.groupby("symbol", sort=False):
                                d = g[["timestamp", "closePrice"]].dropna().drop_duplicates(subset=["timestamp"], keep="last").set_index("timestamp")
                                if not d.empty:
                                    symbol_dfs[sym] = d

                    # 2b. Complementar solo el último bloque en curso con `1min` (o todos si target_tf == '1min')
                    if b_sec >= 86400:
                        bucket_expr = "CAST(DATE(timestamp) AS DATETIME)"
                    else:
                        bucket_expr = f"DATE_ADD(CAST(DATE(timestamp) AS DATETIME), INTERVAL FLOOR(TIME_TO_SEC(TIME(timestamp)) / {b_sec}) * {b_sec} SECOND)"

                    if target_tf == "1min":
                        recent_1m_start = dt_start_str
                        syms_need_1m = list(all_symbols)
                    else:
                        # Solo escanear 1min del tramo final para incorporar la vela en formación
                        tail_window_dt = max(dt_start, dt_end - timedelta(seconds=b_sec * 2))
                        recent_1m_start = tail_window_dt.strftime("%Y-%m-%d %H:%M:%S")
                        syms_need_1m = list(all_symbols)

                    if syms_need_1m:
                        ph_1m = ",".join(["%s"] * len(syms_need_1m))
                        sql_1m_bucket = f"""
                            SELECT symbol,
                                   {bucket_expr} AS ts_bucket,
                                   CAST(SUBSTRING_INDEX(GROUP_CONCAT(close ORDER BY timestamp DESC SEPARATOR ','), ',', 1) AS DOUBLE) AS closePrice
                            FROM candles
                            WHERE symbol IN ({ph_1m}) AND timeframe = '1min' AND timestamp >= %s AND timestamp <= %s
                            GROUP BY symbol, ts_bucket
                            ORDER BY symbol ASC, ts_bucket ASC
                        """
                        cur.execute(sql_1m_bucket, tuple(syms_need_1m) + (recent_1m_start, dt_end_str))
                        m1_rows = cur.fetchall()
                        if m1_rows:
                            df_m1 = pd.DataFrame(m1_rows, columns=["symbol", "timestamp", "closePrice"])
                            df_m1["timestamp"] = pd.to_datetime(df_m1["timestamp"])
                            df_m1["closePrice"] = pd.to_numeric(df_m1["closePrice"], errors="coerce")
                            for sym, g in df_m1.groupby("symbol", sort=False):
                                d = g[["timestamp", "closePrice"]].dropna().drop_duplicates(subset=["timestamp"], keep="last").set_index("timestamp")
                                if d.empty:
                                    continue
                                if sym in symbol_dfs:
                                    merged = pd.concat([symbol_dfs[sym], d])
                                    symbol_dfs[sym] = merged[~merged.index.duplicated(keep="last")].sort_index()
                                else:
                                    symbol_dfs[sym] = d

                    # Fallback completo sobre 1min únicamente para símbolos que aún no alcanzaron 15 velas
                    if target_tf != "1min":
                        still_missing = [s for s in all_symbols if s not in symbol_dfs or len(symbol_dfs[s]) < 15]
                        if still_missing:
                            ph_miss = ",".join(["%s"] * len(still_missing))
                            sql_miss = f"""
                                SELECT symbol,
                                       {bucket_expr} AS ts_bucket,
                                       CAST(SUBSTRING_INDEX(GROUP_CONCAT(close ORDER BY timestamp DESC SEPARATOR ','), ',', 1) AS DOUBLE) AS closePrice
                                FROM candles
                                WHERE symbol IN ({ph_miss}) AND timeframe = '1min' AND timestamp >= %s AND timestamp <= %s
                                GROUP BY symbol, ts_bucket
                                ORDER BY symbol ASC, ts_bucket ASC
                            """
                            cur.execute(sql_miss, tuple(still_missing) + (dt_start_str, dt_end_str))
                            miss_rows = cur.fetchall()
                            if miss_rows:
                                df_ms = pd.DataFrame(miss_rows, columns=["symbol", "timestamp", "closePrice"])
                                df_ms["timestamp"] = pd.to_datetime(df_ms["timestamp"])
                                df_ms["closePrice"] = pd.to_numeric(df_ms["closePrice"], errors="coerce")
                                for sym, g in df_ms.groupby("symbol", sort=False):
                                    d = g[["timestamp", "closePrice"]].dropna().drop_duplicates(subset=["timestamp"], keep="last").set_index("timestamp")
                                    if not d.empty:
                                        symbol_dfs[sym] = d

                    # Filtrar solo símbolos con suficientes puntos
                    symbol_dfs = {k: v for k, v in symbol_dfs.items() if len(v) >= 15}
                else:
                    sql_sp = f"""
                        SELECT symbol, priceDate, closePrice
                        FROM stockprices
                        WHERE symbol IN ({placeholders})
                        ORDER BY symbol ASC, priceDate ASC
                    """
                    cur.execute(sql_sp, tuple(all_symbols))
                    sp_rows = cur.fetchall()
                    if sp_rows:
                        df_sp = pd.DataFrame(sp_rows, columns=["symbol", "timestamp", "closePrice"])
                        df_sp["timestamp"] = pd.to_datetime(df_sp["timestamp"])
                        df_sp["closePrice"] = pd.to_numeric(df_sp["closePrice"], errors="coerce")
                        resample_rule = "ME" if timeframe in ("1month", "1M") else ("W" if timeframe in ("1week", "1w", "1W") else ("D" if timeframe in ("1d", "1D") else None))
                        for sym, g in df_sp.groupby("symbol", sort=False):
                            d = g[["timestamp", "closePrice"]].dropna().drop_duplicates(subset=["timestamp"], keep="last").set_index("timestamp")
                            if resample_rule:
                                d = d.resample(resample_rule).agg({"closePrice": "last"}).dropna()
                            if len(d) >= 15:
                                symbol_dfs[sym] = d
                cur.close()
            finally:
                conn.close()

            df_a = symbol_dfs.get(pairA)
            meta_a = sym_meta.get(pairA.upper().replace("/", ""), {})
            min_lots_a = meta_a.get("min_lots", 1000.0)
            margen_a = meta_a.get("margen", 0.25)
            pip_a = meta_a.get("pip", 0.0001)
            quote_a = meta_a.get("quote", "USD")

            returns_dict: Dict[str, Any] = {}
            for sym_b in denominadores:
                df_b = symbol_dfs.get(sym_b)
                if df_a is None or df_b is None:
                    returns_dict[sym_b] = {"totalReturnPct": 0.0, "netProfit": 0.0, "formatted": "0.00%", "isPositive": True}
                    continue
                try:
                    common_idx = df_a.index.intersection(df_b.index)
                    if len(common_idx) < 15:
                        returns_dict[sym_b] = {"totalReturnPct": 0.0, "netProfit": 0.0, "formatted": "0.00%", "isPositive": True}
                        continue

                    dfa = df_a.loc[common_idx]
                    dfb = df_b.loc[common_idx]
                    meta_b = sym_meta.get(sym_b.upper().replace("/", ""), {})

                    ur = saved_ratios.get(sym_b)
                    fixedMinA = fixedMaxA = fixedMinB = fixedMaxB = None
                    effTipoCierre = "Reactivo"
                    effUmbral = 0.20
                    effTipoEntrada = "Selectiva"
                    calib_periods = int(days) if (days and days < 1000) else 180
                    slice_start = dt_start_slice if is_intraday else None

                    if ur is not None:
                        if ur.tipoCierre: effTipoCierre = str(ur.tipoCierre)
                        if ur.umbralDiferencia is not None: effUmbral = float(ur.umbralDiferencia)
                        if ur.tipoEntrada: effTipoEntrada = str(ur.tipoEntrada)
                        if ur.periodo: calib_periods = int(ur.periodo)
                        same_tf = (not ur.Temporalidad) or (str(ur.Temporalidad).strip().lower() == tf_lower)
                        if same_tf:
                            if ur.numerador == pairA:
                                fixedMinA = float(ur.fixedMinA) if ur.fixedMinA is not None else None
                                fixedMaxA = float(ur.fixedMaxA) if ur.fixedMaxA is not None else None
                                fixedMinB = float(ur.fixedMinB) if ur.fixedMinB is not None else None
                                fixedMaxB = float(ur.fixedMaxB) if ur.fixedMaxB is not None else None
                            else:
                                fixedMinA = float(ur.fixedMinB) if ur.fixedMinB is not None else None
                                fixedMaxA = float(ur.fixedMaxB) if ur.fixedMaxB is not None else None
                                fixedMinB = float(ur.fixedMinA) if ur.fixedMinA is not None else None
                                fixedMaxB = float(ur.fixedMaxA) if ur.fixedMaxA is not None else None

                    if fixedMinA is None or fixedMaxA is None or fixedMinB is None or fixedMaxB is None:
                        dt_calib_end = dt_end
                        dt_calib_start = dt_calib_end - timedelta(hours=int(calib_periods * hrs_per_c))
                        c_mask = (dfa.index >= dt_calib_start) & (dfa.index <= dt_calib_end)
                        if c_mask.sum() > 0:
                            fixedMinA = float(dfa.loc[c_mask, "closePrice"].min())
                            fixedMaxA = float(dfa.loc[c_mask, "closePrice"].max())
                            fixedMinB = float(dfb.loc[c_mask, "closePrice"].min())
                            fixedMaxB = float(dfb.loc[c_mask, "closePrice"].max())

                    cb = cruceEmaEngine.runSignalBacktest(
                        dfa, dfb,
                        pairA=pairA, pairB=sym_b,
                        smaPeriod=smaPeriod,
                        sigmaWindow=sigmaWindow,
                        includeBoxes=True,
                        initialCapital=account_capital,
                        allocationPct=allocation_pct,
                        minLotsA=min_lots_a,
                        minLotsB=meta_b.get("min_lots", 1000.0),
                        margenPctA=margen_a,
                        margenPctB=meta_b.get("margen", 1.0),
                        pipA=pip_a,
                        pipB=meta_b.get("pip", 0.0001),
                        quoteA=quote_a,
                        quoteB=meta_b.get("quote", "USD"),
                        commissionBps=2.0,
                        slippageBps=1.0,
                        cierreDivergencia=True,
                        tipoEntrada=effTipoEntrada,
                        tipoCierre=effTipoCierre,
                        umbralDiferencia=effUmbral,
                        calibPeriods=calib_periods,
                        fixedMinA=fixedMinA,
                        fixedMaxA=fixedMaxA,
                        fixedMinB=fixedMinB,
                        fixedMaxB=fixedMaxB,
                        dtStartSlice=slice_start
                    )
                    ret_pct = float(cb.get("totalReturnPct", 0.0) or 0.0)
                    net_profit = float(cb.get("netProfit", 0.0) or 0.0)
                    if ret_pct < 0 or net_profit < 0:
                        formatted = "Pérdida"
                        is_pos = False
                    elif ret_pct > 0:
                        formatted = f"+{ret_pct:,.2f}%"
                        is_pos = True
                    else:
                        formatted = "0.00%"
                        is_pos = True
                    returns_dict[sym_b] = {
                        "totalReturnPct": ret_pct,
                        "netProfit": net_profit,
                        "formatted": formatted,
                        "isPositive": is_pos,
                    }
                except Exception as ex_sym:
                    logger.debug(f"Skip retorno {pairA}/{sym_b}: {ex_sym}")
                    returns_dict[sym_b] = {"totalReturnPct": 0.0, "netProfit": 0.0, "formatted": "0.00%", "isPositive": True}

            return {
                "status": "success",
                "pairA": pairA,
                "timeframe": timeframe,
                "days": days,
                "returns": returns_dict,
            }

        try:
            t0 = time.time()
            res = await asyncio.to_thread(_compute_batch_sync)
            elapsed = time.time() - t0
            logger.info(f"Retornos de denominadores batch para {pairA} ({timeframe}, {days}d): {len(res['returns'])} pares en {elapsed:.2f}s")
            _denominators_return_cache[cache_key] = (time.time(), res)
            if len(_denominators_return_cache) > 100:
                now_clean = time.time()
                exp_keys = [k for k, (ts, _) in _denominators_return_cache.items() if now_clean - ts > DENOMINATORS_CACHE_TTL_SEC]
                for k in exp_keys:
                    _denominators_return_cache.pop(k, None)
            return res
        except Exception as e:
            logger.error(f"Error en get_cruces_ema_denominators_return: {e}", exc_info=True)
            raise HTTPException(status_code=500, detail=str(e))


@router.get("/cruces-ema/denominators-optimization/{pairA:path}")
async def get_cruces_ema_denominators_optimization(
    pairA: str,
    timeframe: str = "1h",
    idCuenta: Optional[int] = None,
    capital: Optional[float] = None,
    leverage: float = 100.0,
    smaPeriod: int = 2,
    sigmaWindow: int = 30,
    candidate_periods: Optional[str] = "45,60,75,90,105,120,150,180,240,360",
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """
    Escanea y optimiza de manera vectorizada y en memoria todos los denominadores
    compatibles respecto a pairA para temporalidad 1h, evaluando los periodos candidatos
    para encontrar la calibracion optima bajo el Criterio B:
    - 100% Win Rate (losingTrades == 0, winningTrades > 0, netProfit > 0)
    - Maximo beneficio neto entre las que cumplan 0 perdidas.
    """
    pairA = unquote(pairA)
    try:
        if idCuenta:
            cuenta_obj = db.query(Cuenta).filter(Cuenta.idCuenta == idCuenta).first()
            if cuenta_obj:
                if capital is None or capital <= 0:
                    capital = float(getattr(cuenta_obj, "Capital", 0.0) or 10000.0)
                leverage = float(getattr(cuenta_obj, "apalancamiento", None) or leverage)

        if capital is None or capital <= 0:
            capital = 10000.0

        pares_activos = db.query(RatioSymbol).filter(RatioSymbol.Activo == 1).all()
        denominadores = [p.symbol for p in pares_activos if p.symbol != pairA]
        all_symbols = [pairA] + denominadores

        # Cargar metadata institucional de simbolos
        sym_rows = db.execute(text("SELECT symbol, min_lots, margen, pip, quote_currency FROM symbols")).fetchall()
        sym_meta = {}
        for r in sym_rows:
            clean_s = str(r[0]).upper().replace("/", "")
            sym_meta[clean_s] = {
                "min_lots": float(r[1]) if r[1] is not None else 1000.0,
                "margen": float(r[2]) if r[2] is not None else 1.0,
                "pip": float(r[3]) if r[3] is not None else 0.0001,
                "quote": str(r[4]) if r[4] is not None else "USD"
            }

        # Parsear periodos candidatos
        if candidate_periods:
            try:
                periods_list = [int(p.strip()) for p in candidate_periods.split(",") if p.strip().isdigit()]
            except Exception:
                periods_list = [45, 60, 75, 90, 105, 120, 150, 180, 240, 360]
        else:
            periods_list = [45, 60, 75, 90, 105, 120, 150, 180, 240, 360]

        max_period = max(periods_list) if periods_list else 360

        # Cargar velas directamente en la temporalidad solicitada (generadas por dataSymbol) con fallback a 5min/1min
        def fetch_and_resample_all():
            import pymysql
            conn = pymysql.connect(host="127.0.0.1", user="root", password="M1x&J34ny", database="atalaia")
            try:
                cur = conn.cursor()
                dt_end = datetime.now()
                dt_start = dt_end - timedelta(hours=max_period * 2 + 96)
                dt_start_str = dt_start.strftime("%Y-%m-%d %H:%M:%S")
                dt_end_str = dt_end.strftime("%Y-%m-%d %H:%M:%S")
                tf_map_opt = {
                    "1min": "1min", "1m": "1min",
                    "5min": "5min", "5m": "5min",
                    "15min": "15min", "15m": "15min",
                    "30min": "30min", "30m": "30min",
                    "1h": "1h", "4h": "4h", "1d": "1d"
                }
                target_tf_opt = tf_map_opt.get(timeframe.lower().strip(), "1h")
                placeholders = ",".join(["%s"] * len(all_symbols))

                res_dict = {}
                sql_exact = f"""
                    SELECT symbol, timestamp, close
                    FROM candles
                    WHERE symbol IN ({placeholders}) AND timeframe = %s AND timestamp >= %s AND timestamp <= %s
                    ORDER BY symbol ASC, timestamp ASC
                """
                cur.execute(sql_exact, tuple(all_symbols) + (target_tf_opt, dt_start_str, dt_end_str))
                exact_rows = cur.fetchall()
                if exact_rows:
                    df_ex = pd.DataFrame(exact_rows, columns=["symbol", "timestamp", "closePrice"])
                    df_ex["timestamp"] = pd.to_datetime(df_ex["timestamp"])
                    df_ex["closePrice"] = pd.to_numeric(df_ex["closePrice"], errors="coerce")
                    for sym, g in df_ex.groupby("symbol", sort=False):
                        d = g[["timestamp", "closePrice"]].dropna().drop_duplicates(subset=["timestamp"], keep="last").set_index("timestamp")
                        if len(d) >= 35:
                            res_dict[sym] = d

                missing_opt = [s for s in all_symbols if s not in res_dict]
                if missing_opt:
                    ph_m = ",".join(["%s"] * len(missing_opt))
                    sql_fb = f"""
                        SELECT symbol, timestamp, close
                        FROM candles
                        WHERE symbol IN ({ph_m}) AND timeframe = '5min' AND timestamp >= %s AND timestamp <= %s
                        ORDER BY symbol ASC, timestamp ASC
                    """
                    cur.execute(sql_fb, tuple(missing_opt) + (dt_start_str, dt_end_str))
                    fb_rows = cur.fetchall()
                    if fb_rows:
                        df_fb = pd.DataFrame(fb_rows, columns=["symbol", "timestamp", "closePrice"])
                        df_fb["timestamp"] = pd.to_datetime(df_fb["timestamp"])
                        df_fb["closePrice"] = pd.to_numeric(df_fb["closePrice"], errors="coerce")
                        rule_map = {"1min": "1min", "1m": "1min", "5min": "5min", "5m": "5min", "15min": "15min", "30min": "30min", "1h": "1h", "4h": "4h", "1d": "1D"}
                        rule = rule_map.get(target_tf_opt, "1h")
                        for sym, g in df_fb.groupby("symbol", sort=False):
                            d = g[["timestamp", "closePrice"]].dropna().drop_duplicates(subset=["timestamp"], keep="last").set_index("timestamp")
                            d = d.resample(rule).agg({"closePrice": "last"}).dropna()
                            if len(d) >= 35:
                                res_dict[sym] = d
                cur.close()
                return res_dict
            finally:
                conn.close()

        symbol_dfs = await asyncio.to_thread(fetch_and_resample_all)

        dfA = symbol_dfs.get(pairA)
        if dfA is None or len(dfA) < 35:
            # Fallback a getStockPricesFromDb si candles no contiene suficientes velas
            dfA = await getStockPricesFromDb(symbol=pairA, limit=max_period * 2)
            if not dfA.empty and "closePrice" in dfA.columns:
                dfA["timestamp"] = pd.to_datetime(dfA["date"] if "date" in dfA.columns else dfA.index)
                dfA = dfA.set_index("timestamp")

        if dfA is None or len(dfA) < 35:
            raise HTTPException(status_code=404, detail=f"No hay suficientes datos historicos para el par base {pairA}")

        metaA = sym_meta.get(pairA.upper().replace("/", ""), {})
        min_lots_a = metaA.get("min_lots", 1000.0)
        margen_pct_a = metaA.get("margen", 1.0)
        pip_a = metaA.get("pip", 0.0001)
        quote_a = metaA.get("quote", "USD")

        recommendations = {}

        def evaluate_denominator(pairB: str):
            dfB = symbol_dfs.get(pairB)
            if dfB is None or len(dfB) < 35:
                return pairB, None
            metaB = sym_meta.get(pairB.upper().replace("/", ""), {})
            min_lots_b = metaB.get("min_lots", 1000.0)
            margen_pct_b = metaB.get("margen", 1.0)
            pip_b = metaB.get("pip", 0.0001)
            quote_b = metaB.get("quote", "USD")

            common = dfA.index.intersection(dfB.index)
            if len(common) < 35:
                return pairB, None

            subA = dfA.loc[common]
            subB = dfB.loc[common]

            best_zero_loss = None
            best_any = None

            for p in periods_list:
                if len(common) < p:
                    continue
                sliceA = subA.iloc[-p:]
                sliceB = subB.iloc[-p:]
                fixedMinA, fixedMaxA = float(sliceA["closePrice"].min()), float(sliceA["closePrice"].max())
                fixedMinB, fixedMaxB = float(sliceB["closePrice"].min()), float(sliceB["closePrice"].max())

                try:
                    bt = cruceEmaEngine.runSignalBacktest(
                        sliceA, sliceB,
                        pairA=pairA, pairB=pairB,
                        smaPeriod=smaPeriod, sigmaWindow=sigmaWindow,
                        includeBoxes=True,
                        initialCapital=capital,
                        allocationPct=3.0,
                        minLotsA=min_lots_a, minLotsB=min_lots_b,
                        margenPctA=margen_pct_a, margenPctB=margen_pct_b,
                        pipA=pip_a, pipB=pip_b,
                        quoteA=quote_a, quoteB=quote_b,
                        cierreDivergencia=True,
                        fixedMinA=fixedMinA, fixedMaxA=fixedMaxA,
                        fixedMinB=fixedMinB, fixedMaxB=fixedMaxB
                    )
                    losses = int(bt.get("losingTrades", 0))
                    wins = int(bt.get("winningTrades", 0))
                    netProf = round(float(bt.get("netProfit", 0.0)), 2)
                    retPct = round(float(bt.get("totalReturnPct", 0.0)), 2)
                    trades = int(bt.get("totalTrades", 0))
                    wr = round(float(bt.get("winRate", 0.0)), 2)

                    cand = {
                        "period": p,
                        "timeframe": timeframe,
                        "totalTrades": trades,
                        "winningTrades": wins,
                        "losingTrades": losses,
                        "winRate": wr,
                        "netProfit": netProf,
                        "totalReturnPct": retPct
                    }

                    # Criterio B: Cero pérdidas y ganancia continua/positiva
                    if losses == 0 and wins > 0 and netProf > 0:
                        if best_zero_loss is None or netProf > best_zero_loss["netProfit"]:
                            best_zero_loss = cand

                    if best_any is None or netProf > best_any["netProfit"]:
                        best_any = cand
                except Exception as ex_bt:
                    continue

            if best_zero_loss:
                ret_val = dict(best_zero_loss)
                ret_val["hasZeroLoss"] = True
                ret_val["formatted"] = f"+{ret_val['totalReturnPct']:,.2f}% ({ret_val['period']}p)"
                ret_val["isPositive"] = True
                return pairB, ret_val
            elif best_any:
                ret_val = dict(best_any)
                ret_val["hasZeroLoss"] = False
                if ret_val["totalReturnPct"] > 0 and ret_val["netProfit"] > 0:
                    ret_val["formatted"] = f"+{ret_val['totalReturnPct']:,.2f}% ({ret_val['period']}p)"
                    ret_val["isPositive"] = True
                else:
                    ret_val["formatted"] = f"Pérdida ({ret_val['period']}p)"
                    ret_val["isPositive"] = False
                return pairB, ret_val
            else:
                return pairB, {
                    "period": periods_list[0] if periods_list else 120,
                    "timeframe": timeframe,
                    "totalTrades": 0, "winningTrades": 0, "losingTrades": 0,
                    "winRate": 0.0, "netProfit": 0.0, "totalReturnPct": 0.0,
                    "hasZeroLoss": False,
                    "formatted": "0.00%",
                    "isPositive": True
                }

        # Ejecutar evaluación de denominadores
        for pairB in denominadores:
            sym_res, data = evaluate_denominator(pairB)
            if data:
                recommendations[sym_res] = data

        return {
            "status": "success",
            "pairA": pairA,
            "timeframe": timeframe,
            "recommendations": recommendations
        }
    except HTTPException as he:
        raise he
    except Exception as e:
        logger.error(f"Error en get_cruces_ema_denominators_optimization: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


class CloseRatioRequest(BaseModel):
    setup: str
    operar: Optional[int] = 0

class RatioManualPreviewRequest(BaseModel):
    idCuenta: int
    numerador: str
    denominador: str
    directionRatio: str = "CORTO"  # "CORTO" (Venta A, Compra B)
    unitsA: float = 1000.0
    unitsB: Optional[float] = None
    autoEquivalence: bool = True

class RatioManualOpenRequest(BaseModel):
    idCuenta: int
    numerador: str
    denominador: str
    directionRatio: str = "CORTO"
    unitsA: float
    unitsB: float
    setup: Optional[str] = None


class RiderManualPreviewRequest(BaseModel):
    idCuenta: int
    symbol: str
    direction: str = "LARGO"  # "LARGO" or "CORTO"
    units: Optional[float] = None
    strategy: Optional[str] = "RIDER"


class RiderManualOpenRequest(BaseModel):
    idCuenta: int
    symbol: str
    direction: str = "LARGO"  # "LARGO" or "CORTO"
    units: float
    setup: Optional[str] = None
    timeframe: Optional[str] = "1h"
    strategy: Optional[str] = "RIDER"

@router.post("/trades/close-all-ratios/{idCuenta}")
def manual_close_all_ratios(
    idCuenta: int,
    db: Session = Depends(get_db)
):
    """
    Cierra manualmente todas las posiciones abiertas de TODOS los ratios para la cuenta especificada.
    Agrupa los trades abiertos por setup y ejecuta closeRatioTrades para cada uno.
    """
    try:
        from backend.services.microRatio import (
            checkActiveOpenTrades, fetchAccountData, fetchSymbolData, closeRatioTrades
        )
        from sqlalchemy import text

        openSetupsRows = db.execute(text("""
            SELECT DISTINCT setup 
            FROM trades 
            WHERE idCuenta = :idc AND status = 'OPEN'
        """), {"idc": idCuenta}).fetchall()

        if not openSetupsRows:
            return {
                "status": "success",
                "message": "No hay posiciones abiertas para cerrar en esta cuenta.",
                "closedSetupsCount": 0,
                "setups": []
            }

        accountData = fetchAccountData(db, idCuenta)
        closed_setups = []

        for row in openSetupsRows:
            setupName = row[0]
            if not setupName:
                continue

            openTrades = checkActiveOpenTrades(db, idCuenta, setupName)
            if not openTrades:
                continue

            parts = [p.strip() for p in setupName.split("-")] if "-" in setupName else [setupName.strip()]
            pairA = parts[0]
            pairB = parts[1] if len(parts) > 1 else None

            symbolDataMap = {pairA: fetchSymbolData(db, pairA)}
            if pairB:
                symbolDataMap[pairB] = fetchSymbolData(db, pairB)

            def get_fallback_price(sym):
                clean = sym.replace("/", "").upper()
                row_px = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
                return float(row_px[0]) if row_px and row_px[0] else 1.0

            live_a = get_live_price_from_mt5(pairA)
            latestPricesMap = {
                pairA: live_a if live_a is not None else get_fallback_price(pairA)
            }
            if pairB:
                live_b = get_live_price_from_mt5(pairB)
                latestPricesMap[pairB] = live_b if live_b is not None else get_fallback_price(pairB)

            success = closeRatioTrades(
                dbSession=db,
                idCuenta=idCuenta,
                setupName=setupName,
                openTrades=openTrades,
                symbolDataMap=symbolDataMap,
                latestPricesMap=latestPricesMap,
                accountData=accountData,
                periodo="1h",
                closeReason="CIERRE MANUAL TOTAL DE RATIOS"
            )
            if success:
                closed_setups.append(setupName)
                accountData = fetchAccountData(db, idCuenta)

        logger.info(f"🛑 [Cierre Masivo] {len(closed_setups)} ratio(s) cerrados para cuenta #{idCuenta}: {closed_setups}")
        return {
            "status": "success",
            "message": f"Se cerraron exitosamente las posiciones de {len(closed_setups)} ratio(s).",
            "closedSetupsCount": len(closed_setups),
            "setups": closed_setups
        }
    except Exception as e:
        logger.error(f"Error en manual_close_all_ratios para #{idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/trades/close-ratio/{idCuenta}")
async def manual_close_ratio(
    idCuenta: int,
    request: Optional[CloseRatioRequest] = None,
    setup: Optional[str] = None,
    operar: Optional[int] = None,
    raw_req: Request = None,
    db: Session = Depends(get_db)
):
    """
    Cierra manualmente todas las posiciones de un ratio desde la interfaz gráfica.
    Reutiliza la lógica de microRatio para asegurar PnL, reintegración de márgenes y notificación MT5.
    Soporta JSON Body, Query Param (?setup=...&operar=...) y Raw JSON.
    Actualiza user_ratios.operar = operar (0 para Cierre regular, 1 para Rebalanceo).
    """
    setupName = None
    targetOperar = 0
    if request and request.setup:
        setupName = request.setup
        if request.operar is not None:
            targetOperar = int(request.operar)
    elif setup:
        setupName = setup
        if operar is not None:
            targetOperar = int(operar)
    elif raw_req:
        try:
            body = await raw_req.json()
            if isinstance(body, dict):
                setupName = body.get("setup")
                if "operar" in body and body["operar"] is not None:
                    targetOperar = int(body["operar"])
        except Exception:
            pass

    if operar is not None:
        targetOperar = int(operar)

    if not setupName:
        raise HTTPException(status_code=400, detail="Setup name is required in body or query param")
        
    from backend.services.microRatio import (
        checkActiveOpenTrades, fetchAccountData, fetchSymbolData, closeRatioTrades
    )
    
    parts = [p.strip() for p in setupName.split("-")] if "-" in setupName else [setupName.strip()]
    pairA = parts[0]
    pairB = parts[1] if len(parts) > 1 else None
    
    # 1. Fetch Open Trades
    openTrades = checkActiveOpenTrades(db, idCuenta, setupName)
    if not openTrades:
        raise HTTPException(status_code=404, detail="No active trades found for this ratio")
        
    # 2. Fetch Account Data
    accountData = fetchAccountData(db, idCuenta)
    if not accountData:
        raise HTTPException(status_code=404, detail="Account not found")
        
    # 3. Fetch Symbol Data Map
    symbolDataMap = {
        pairA: fetchSymbolData(db, pairA)
    }
    if pairB:
        symbolDataMap[pairB] = fetchSymbolData(db, pairB)
    
    def get_fallback_price(sym):
        from sqlalchemy import text
        clean = sym.replace("/", "").upper()
        row = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
        return float(row[0]) if row and row[0] else 1.0

    # 4. Fetch Live Prices from MT5 (or DB fallback)
    live_a = get_live_price_from_mt5(pairA)
    latestPricesMap = {
        pairA: live_a if live_a is not None else get_fallback_price(pairA)
    }
    if pairB:
        live_b = get_live_price_from_mt5(pairB)
        latestPricesMap[pairB] = live_b if live_b is not None else get_fallback_price(pairB)
    
    # 4b. Verificar horario de mercado antes de intentar cerrar para mostrar un aviso amigable
    from backend.core.market_hours import is_market_open_at
    now_chk = datetime.now()
    closed_syms = []
    if pairA and not is_market_open_at(pairA, now_chk):
        closed_syms.append(pairA)
    if pairB and not is_market_open_at(pairB, now_chk):
        closed_syms.append(pairB)
    if closed_syms:
        syms_str = " / ".join(closed_syms)
        raise HTTPException(
            status_code=400,
            detail=f"El mercado de {syms_str} se encuentra actualmente cerrado. Podrás cerrar esta posición en cuanto el mercado reabra en su horario regular."
        )

    # 5. Execute closure
    success = closeRatioTrades(
        dbSession=db,
        idCuenta=idCuenta,
        setupName=setupName,
        openTrades=openTrades,
        symbolDataMap=symbolDataMap,
        latestPricesMap=latestPricesMap,
        accountData=accountData,
        periodo="1d",  # Default timeframe used for logs
        closeReason="POR SOLICITUD"
    )
    
    if not success:
        raise HTTPException(
            status_code=400,
            detail=f"No fue posible cerrar el ratio {setupName} en este momento (verifica si el mercado está abierto o inténtalo nuevamente)."
        )
        
    # 6. Update user_ratios.operar = targetOperar (0 = Cerrado/Inactivo, 1 = Rebalanceo/Activo)
    try:
        from sqlalchemy import text
        db.execute(text("""
            UPDATE user_ratios
            SET operar = :op
            WHERE idCuenta = :idc
              AND (
                  (numerador = :pA AND denominador = :pB)
                  OR (CONCAT(numerador, '-', denominador) = :stp)
              )
        """), {
            "op": targetOperar,
            "idc": idCuenta,
            "pA": pairA,
            "pB": pairB,
            "stp": setupName
        })
        db.commit()
        logger.info(f"✅ user_ratios actualizado a operar={targetOperar} para {setupName} en cuenta #{idCuenta}")
    except Exception as exUpd:
        logger.error(f"⚠️ Error actualizando operar={targetOperar} en user_ratios para {setupName}: {exUpd}")

    return {
        "status": "ok",
        "message": f"Successfully sent close signals for {setupName}",
        "operar": targetOperar
    }


def _get_symbol_price_for_ratio(db: Session, symbol: str, direction: str = "LARGO") -> float:
    try:
        live = get_live_price_from_mt5(symbol, direction)
        if live and float(live) > 0:
            return float(live)
    except Exception:
        pass
    try:
        res = db.execute(text("SELECT close FROM candles WHERE symbol = :s ORDER BY timestamp DESC LIMIT 1"), {"s": symbol}).fetchone()
        if res and res[0] and float(res[0]) > 0:
            return float(res[0])
    except Exception:
        pass
    try:
        res = db.execute(text("SELECT priceOffset FROM symbols WHERE symbol = :s LIMIT 1"), {"s": symbol}).fetchone()
        if res and res[0] and float(res[0]) > 0:
            return float(res[0])
    except Exception:
        pass
    return 1.0


def _calculate_notional_usd(symbol: str, units: float, price: float) -> float:
    s = (symbol or "").strip().upper()
    if s.startswith("USD/"):
        return round(float(units), 2)
    return round(float(units) * float(price), 2)


def _calculate_equivalent_units_b(
    symA: str, symB: str, unitsA: float, pxA: float, pxB: float, symDataB: dict
) -> float:
    notionalA = _calculate_notional_usd(symA, unitsA, pxA)
    sB = (symB or "").strip().upper()
    if sB.startswith("USD/"):
        rawB = notionalA
    else:
        rawB = (notionalA / pxB) if pxB > 0 else unitsA

    minLotsB = float(symDataB.get("minLots") or 1000.0)
    stepB = minLotsB if minLotsB > 0 else 1.0
    eqUnitsB = max(minLotsB, round(round(rawB / stepB) * stepB, 4))
    return float(eqUnitsB)


@router.post("/trades/preview-manual-ratio")
def preview_manual_ratio(
    req: RatioManualPreviewRequest,
    db: Session = Depends(get_db)
):
    from backend.services.microRatio import fetchAccountData, fetchSymbolData
    from backend.core.pnl_calculator import calculate_margin
    from backend.services.trade_executor import check_account_margin_health, check_projected_margin

    dirReq = (req.directionRatio or "").strip().upper()
    if dirReq in ["AUTO", ""]:
        # Auto-detección inteligente según posición de precios normalizados actuales
        ratioRow = db.execute(text("""
            SELECT fixedMinA, fixedMaxA, fixedMinB, fixedMaxB
            FROM user_ratios
            WHERE idCuenta = :idc AND numerador = :num AND denominador = :den AND borrado = 0
            ORDER BY id DESC LIMIT 1
        """), {"idc": req.idCuenta, "num": req.numerador, "den": req.denominador}).fetchone()

        pxRawA = _get_symbol_price_for_ratio(db, req.numerador, "LARGO")
        pxRawB = _get_symbol_price_for_ratio(db, req.denominador, "LARGO")

        if ratioRow and ratioRow[0] is not None and ratioRow[1] is not None and ratioRow[2] is not None and ratioRow[3] is not None:
            minA, maxA = float(ratioRow[0]), float(ratioRow[1])
            minB, maxB = float(ratioRow[2]), float(ratioRow[3])
            rangeA = (maxA - minA) if (maxA - minA) > 0 else 1.0
            rangeB = (maxB - minB) if (maxB - minB) > 0 else 1.0
            normA = (pxRawA - minA) / rangeA
            normB = (pxRawB - minB) / rangeB
            # Si Par A está arriba de Par B -> Par A debe Venderse y Par B Comprarse -> CORTO
            # Si Par A está abajo de Par B -> Par A debe Comprarse y Par B Venderse -> LARGO
            dirRatio = "CORTO" if normA > normB else "LARGO"
        else:
            dirRatio = "CORTO"
    else:
        dirRatio = "LARGO" if dirReq == "LARGO" else "CORTO"

    dirA = "LARGO" if dirRatio == "LARGO" else "CORTO"
    dirB = "CORTO" if dirRatio == "LARGO" else "LARGO"

    symDataA = fetchSymbolData(db, req.numerador)
    symDataB = fetchSymbolData(db, req.denominador)

    pxA = _get_symbol_price_for_ratio(db, req.numerador, dirA)
    pxB = _get_symbol_price_for_ratio(db, req.denominador, dirB)

    unitsA = float(req.unitsA or 1000.0)
    eqUnitsB = _calculate_equivalent_units_b(req.numerador, req.denominador, unitsA, pxA, pxB, symDataB)

    if req.autoEquivalence or req.unitsB is None or req.unitsB <= 0:
        unitsB = eqUnitsB
    else:
        unitsB = float(req.unitsB)

    notionalA = _calculate_notional_usd(req.numerador, unitsA, pxA)
    notionalB = _calculate_notional_usd(req.denominador, unitsB, pxB)
    maxNotional = max(notionalA, notionalB, 1.0)
    notionalDiffPct = round(abs(notionalA - notionalB) / maxNotional * 100.0, 1)
    isEquallyBalanced = bool(notionalDiffPct <= 10.0)

    marginPctA = symDataA.get("margenPct", 0.5)
    marginPctB = symDataB.get("margenPct", 0.5)
    margenA = calculate_margin(req.numerador, unitsA, pxA, marginPctA)
    margenB = calculate_margin(req.denominador, unitsB, pxB, marginPctB)
    totalPlannedMargin = round(margenA + margenB, 2)

    accountData = fetchAccountData(db, req.idCuenta)
    accountCapital = float(accountData.get("capital", 0.0))

    canOperate, marginInd, totalMargin, equity, minMarginReq = check_account_margin_health(
        db, req.idCuenta, accountCapital
    )
    isAllowed, projInd = check_projected_margin(equity, totalMargin, totalPlannedMargin, minMarginReq)
    from backend.services.trade_executor import check_bucket_margin_budget
    bucketOk, bucketInfo = check_bucket_margin_budget(
        db, req.idCuenta, "RATIO", totalPlannedMargin, equity, minMarginReq
    )

    warningMessage = None
    if not canOperate:
        isAllowed = False
        warningMessage = (
            f"⛔ Indicador de Margen actual ({marginInd:.1f}%) es inferior al {minMarginReq:.0f}% mínimo requerido para la cuenta. "
            f"Operación bloqueada."
        )
    elif not isAllowed:
        warningMessage = (
            f"⛔ Margen proyectado insuficiente ({projInd:.1f}% < {minMarginReq:.0f}% requerido). "
            f"La orden requiere ${totalPlannedMargin:,.2f} USD de margen."
        )
    elif not bucketOk:
        isAllowed = False
        warningMessage = f"⛔ {bucketInfo['reason']}"

    return {
        "success": True,
        "numerador": req.numerador,
        "denominador": req.denominador,
        "directionRatio": dirRatio,
        "directionA": dirA,
        "directionB": dirB,
        "priceA": pxA,
        "priceB": pxB,
        "unitsA": unitsA,
        "unitsB": unitsB,
        "equivalentUnitsB": eqUnitsB,
        "notionalA": notionalA,
        "notionalB": notionalB,
        "notionalDiffPct": notionalDiffPct,
        "isEquallyBalanced": isEquallyBalanced,
        "margenA": margenA,
        "margenB": margenB,
        "totalPlannedMargin": totalPlannedMargin,
        "accountCapital": accountCapital,
        "accountEquity": equity,
        "currentMargin": totalMargin,
        "currentMarginIndicator": marginInd,
        "projectedMargin": round(totalMargin + totalPlannedMargin, 2),
        "projectedMarginIndicator": projInd,
        "minMarginRequired": minMarginReq,
        "canOperate": canOperate,
        "isAllowed": isAllowed,
        "warningMessage": warningMessage
    }


@router.post("/trades/open-manual-ratio")
def open_manual_ratio(
    req: RatioManualOpenRequest,
    db: Session = Depends(get_db)
):
    from backend.services.microRatio import (
        fetchAccountData, fetchSymbolData, openSingleRatioTradePair
    )
    from backend.core.pnl_calculator import calculate_margin
    from backend.services.trade_executor import check_account_margin_health, check_projected_margin

    if req.unitsA <= 0 or req.unitsB <= 0:
        raise HTTPException(status_code=400, detail="Las cantidades de ambas patas deben ser mayores a 0")

    dirReq = (req.directionRatio or "").strip().upper()
    if dirReq in ["AUTO", ""]:
        # Auto-detección inteligente según posición de precios normalizados actuales
        ratioRow = db.execute(text("""
            SELECT fixedMinA, fixedMaxA, fixedMinB, fixedMaxB
            FROM user_ratios
            WHERE idCuenta = :idc AND numerador = :num AND denominador = :den AND borrado = 0
            ORDER BY id DESC LIMIT 1
        """), {"idc": req.idCuenta, "num": req.numerador, "den": req.denominador}).fetchone()

        pxRawA = _get_symbol_price_for_ratio(db, req.numerador, "LARGO")
        pxRawB = _get_symbol_price_for_ratio(db, req.denominador, "LARGO")

        if ratioRow and ratioRow[0] is not None and ratioRow[1] is not None and ratioRow[2] is not None and ratioRow[3] is not None:
            minA, maxA = float(ratioRow[0]), float(ratioRow[1])
            minB, maxB = float(ratioRow[2]), float(ratioRow[3])
            rangeA = (maxA - minA) if (maxA - minA) > 0 else 1.0
            rangeB = (maxB - minB) if (maxB - minB) > 0 else 1.0
            normA = (pxRawA - minA) / rangeA
            normB = (pxRawB - minB) / rangeB
            # Si Par A está arriba de Par B -> Par A debe Venderse y Par B Comprarse -> CORTO
            # Si Par A está abajo de Par B -> Par A debe Comprarse y Par B Venderse -> LARGO
            dirRatio = "CORTO" if normA > normB else "LARGO"
        else:
            dirRatio = "CORTO"
    else:
        dirRatio = "LARGO" if dirReq == "LARGO" else "CORTO"

    dirA = "LARGO" if dirRatio == "LARGO" else "CORTO"
    dirB = "CORTO" if dirRatio == "LARGO" else "LARGO"

    symDataA = fetchSymbolData(db, req.numerador)
    symDataB = fetchSymbolData(db, req.denominador)

    pxA = _get_symbol_price_for_ratio(db, req.numerador, dirA)
    pxB = _get_symbol_price_for_ratio(db, req.denominador, dirB)

    marginPctA = symDataA.get("margenPct", 0.5)
    marginPctB = symDataB.get("margenPct", 0.5)
    margenA = calculate_margin(req.numerador, req.unitsA, pxA, marginPctA)
    margenB = calculate_margin(req.denominador, req.unitsB, pxB, marginPctB)
    totalPlannedMargin = round(margenA + margenB, 2)

    accountData = fetchAccountData(db, req.idCuenta)
    accountCapital = float(accountData.get("capital", 0.0))

    canOperate, marginInd, totalMargin, equity, minMarginReq = check_account_margin_health(
        db, req.idCuenta, accountCapital
    )
    if not canOperate:
        raise HTTPException(
            status_code=400,
            detail=f"Indicador de margen actual ({marginInd:.1f}%) es menor al {minMarginReq:.0f}% requerido para la cuenta"
        )

    isAllowed, projInd = check_projected_margin(equity, totalMargin, totalPlannedMargin, minMarginReq)
    if not isAllowed:
        raise HTTPException(
            status_code=400,
            detail=f"Margen proyectado insuficiente: {projInd:.1f}% es menor al {minMarginReq:.0f}% requerido (Margen orden: ${totalPlannedMargin:,.2f})"
        )

    setupName = req.setup or f"{req.numerador} - {req.denominador}"
    nowStr = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    opened = openSingleRatioTradePair(
        dbSession=db,
        idCuenta=req.idCuenta,
        setupName=setupName,
        numerador=req.numerador,
        denominador=req.denominador,
        periodo="1h",
        candleDateStr=nowStr,
        signalType="MANUAL",
        directionA=dirA,
        directionB=dirB,
        entryPxA=pxA,
        entryPxB=pxB,
        accountData=accountData,
        symDataA=symDataA,
        symDataB=symDataB,
        customUnitsA=req.unitsA,
        customUnitsB=req.unitsB
    )

    if not opened:
        targetBroker = (accountData.get("brokerType") if accountData else None) or "el broker"
        raise HTTPException(
            status_code=500,
            detail=f"Fallo al ejecutar la orden en {targetBroker}. Verifique logs del Webhook."
        )

    return {
        "success": True,
        "message": f"Orden de Ratio abierta exitosamente ({req.numerador} {dirA} {req.unitsA:g} u / {req.denominador} {dirB} {req.unitsB:g} u)",
        "setup": setupName,
        "unitsA": req.unitsA,
        "unitsB": req.unitsB,
        "margenTotal": totalPlannedMargin,
        "projectedIndicator": projInd
    }


@router.post("/trades/preview-manual-rider")
def preview_manual_rider(
    req: RiderManualPreviewRequest,
    db: Session = Depends(get_db)
):
    from backend.core.pnl_calculator import calculate_margin
    from backend.services.trade_executor import check_account_margin_health, check_projected_margin

    dirReq = (req.direction or "LARGO").strip().upper()
    if dirReq not in ["LARGO", "CORTO"]:
        dirReq = "LARGO"

    cleanSym = req.symbol.replace("/", "").upper()
    rowSym = db.execute(text("SELECT min_lots, margen, symbol FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
    minLots = float(rowSym[0] or 1.0) if rowSym else 1.0
    margenPct = float(rowSym[1] or 0.5) if rowSym else 0.5

    px = _get_symbol_price_for_ratio(db, req.symbol, dirReq)

    rowAcc = db.execute(text("SELECT Capital, riesgoPorOperacion, COALESCE(indicadorMargen, 200.0) FROM cuenta WHERE idCuenta = :idc"), {"idc": req.idCuenta}).fetchone()
    if not rowAcc:
        raise HTTPException(status_code=404, detail="Cuenta no encontrada")

    cap = float(rowAcc[0] or 1000.0)
    riesgoPct = float(rowAcc[1] or 1.0)
    minMarginRequired = float(rowAcc[2] or 200.0)

    allocationRate = (riesgoPct / 100.0) if riesgoPct >= 0.05 else riesgoPct
    if allocationRate <= 0:
        allocationRate = 0.01

    canOperate, marginInd, totalMargin, equity, minMarginRequired = check_account_margin_health(db, req.idCuenta, cap)

    targetStrategy = (req.strategy or "RIDER").strip().upper()
    if targetStrategy in ("", "CART", "RIDER"):
        targetStrategy = "RIDER"
        existingTrade = db.execute(text("""
            SELECT idTrade, direction, entryPrice, size FROM trades
            WHERE idCuenta = :idc
              AND (strategy = 'RIDER' OR strategy LIKE '%%CART%%')
              AND (symbol = :sym OR setup = :sym)
              AND status = 'OPEN'
            LIMIT 1
        """), {"idc": req.idCuenta, "sym": req.symbol}).mappings().fetchone()
    else:
        existingTrade = db.execute(text("""
            SELECT idTrade, direction, entryPrice, size FROM trades
            WHERE idCuenta = :idc
              AND UPPER(strategy) LIKE :strat_pat
              AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
              AND status = 'OPEN'
            LIMIT 1
        """), {"idc": req.idCuenta, "strat_pat": f"%{targetStrategy}%", "sym": req.symbol}).mappings().fetchone()
    hasActivePosition = existingTrade is not None

    availableEquity = max(0.0, equity - totalMargin)
    entryBudget = availableEquity * allocationRate
    minMargen1Lot = max(0.01, calculate_margin(req.symbol, minLots, px, margenPct))

    calculatedMult = max(1, int(entryBudget // minMargen1Lot)) if (entryBudget >= minMargen1Lot and minMargen1Lot > 0) else 1
    recommendedUnits = round(calculatedMult * minLots, 4)

    effectiveUnits = float(req.units) if (req.units is not None and req.units > 0) else recommendedUnits
    marginUsed = round(calculate_margin(req.symbol, effectiveUnits, px, margenPct), 2)
    notional = _calculate_notional_usd(req.symbol, effectiveUnits, px)

    projectedTotalMargin = round(totalMargin + marginUsed, 2)
    projectedIndicator = round((equity / projectedTotalMargin * 100.0), 1) if (projectedTotalMargin > 0 and equity > 0) else 0.0

    from backend.services.trade_executor import check_bucket_margin_budget
    bucketOk, bucketInfo = check_bucket_margin_budget(
        db, req.idCuenta, targetStrategy, marginUsed, equity, minMarginRequired
    )

    hardGuardBlock = None
    if targetStrategy == "VWAP":
        try:
            from backend.core.market_hours import is_market_open_at as _is_mo_prev
            now_cdmx_str = datetime.now(pytz.timezone("America/Mexico_City")).strftime("%Y-%m-%d %H:%M")
            if not _is_mo_prev(req.symbol, now_cdmx_str):
                hardGuardBlock = f"⛔ Mercado CERRADO para {req.symbol} en este horario. VWAP no permite entradas fuera de sesión."
        except Exception:
            pass
        if not hardGuardBlock:
            try:
                from backend.services.weekendGuardService import isWeekendClosingWindow
                if isWeekendClosingWindow(symbol=req.symbol, dbSession=db):
                    hardGuardBlock = f"⛔ Ventana de cierre de fin de semana activa para {req.symbol}. Entrada bloqueada por protección."
            except Exception:
                pass
        if not hardGuardBlock:
            try:
                from backend.services.holidayService import isHolidayEntryBlocked
                is_hol, hol_reason = isHolidayEntryBlocked()
                if is_hol:
                    hardGuardBlock = f"⛔ Día festivo / liquidez reducida: {hol_reason or 'entradas suspendidas'}."
            except Exception:
                pass
        if not hardGuardBlock and dirReq == "CORTO":
            try:
                from backend.services.dividendService import isDividendShortRestricted
                is_div, div_reason = isDividendShortRestricted(db, req.symbol)
                if is_div:
                    hardGuardBlock = f"⛔ Venta en CORTO bloqueada por restricción de dividendo en {req.symbol}: {div_reason or 'ex-dividend'}."
            except Exception:
                pass
        if not hardGuardBlock:
            try:
                comp_list = annotate_strategy_list_compatibility(db, "VWAP", [{"symbol": req.symbol, "idCuenta": req.idCuenta}])
                if comp_list and not comp_list[0].get("compatible", True):
                    hardGuardBlock = f"⛔ Emisora {req.symbol} incompatible con VWAP: {comp_list[0].get('incompatibleReason') or 'no apta para esta estrategia'}."
            except Exception:
                pass

    isAllowed = bool(canOperate and not hasActivePosition and (marginUsed <= availableEquity) and (projectedIndicator >= minMarginRequired) and bucketOk and not hardGuardBlock)
    warningMessage = None
    if hasActivePosition:
        warningMessage = (
            f"⛔ Ya existe una posición abierta en {targetStrategy} para {req.symbol} "
            f"(Trade #{existingTrade['idTrade']}, {existingTrade['direction']}, {existingTrade['size']:g} uds). "
            f"No se permiten entradas adicionales mientras esté en curso."
        )
    elif hardGuardBlock:
        warningMessage = hardGuardBlock
    elif not canOperate:
        warningMessage = (
            f"⛔ Indicador de Margen actual ({marginInd:.1f}%) es inferior al {minMarginRequired:.0f}% mínimo requerido para la cuenta. "
            f"Operación bloqueada."
        )
    elif marginUsed > availableEquity:
        warningMessage = f"⛔ Margen requerido (${marginUsed:,.2f}) excede la equidad disponible (${availableEquity:,.2f})."
    elif projectedIndicator < minMarginRequired:
        warningMessage = (
            f"⛔ Margen proyectado insuficiente ({projectedIndicator:.1f}% < {minMarginRequired:.0f}% requerido). "
            f"La orden requiere ${marginUsed:,.2f} USD de margen."
        )
    elif not bucketOk:
        warningMessage = f"⛔ {bucketInfo['reason']}"

    return {
        "success": True,
        "symbol": req.symbol,
        "direction": dirReq,
        "price": px,
        "hasActivePosition": hasActivePosition,
        "riesgoPorOperacion": riesgoPct,
        "allocationRate": allocationRate,
        "entryBudget": round(entryBudget, 2),
        "minLots": minLots,
        "margenPct": margenPct,
        "recommendedUnits": recommendedUnits,
        "effectiveUnits": effectiveUnits,
        "notional": notional,
        "marginUsed": marginUsed,
        "accountCapital": cap,
        "accountEquity": round(equity, 2),
        "availableEquity": round(availableEquity, 2),
        "currentMargin": round(totalMargin, 2),
        "currentMarginIndicator": round(marginInd, 1),
        "projectedMargin": projectedTotalMargin,
        "projectedMarginIndicator": projectedIndicator,
        "minMarginRequired": minMarginRequired,
        "canOperate": canOperate,
        "isAllowed": isAllowed,
        "warningMessage": warningMessage
    }


@router.post("/trades/open-manual-rider")
def open_manual_rider(
    req: RiderManualOpenRequest,
    db: Session = Depends(get_db)
):
    from backend.core.pnl_calculator import calculate_margin
    from backend.services.trade_executor import (
        check_account_margin_health, check_projected_margin, execute_single_asset_entry
    )

    if req.units <= 0:
        raise HTTPException(status_code=400, detail="La cantidad de unidades debe ser mayor a 0")

    targetStrategy = (req.strategy or "RIDER").strip().upper()
    if targetStrategy in ("", "CART", "RIDER"):
        targetStrategy = "RIDER"
        existingTrade = db.execute(text("""
            SELECT idTrade, direction, size FROM trades
            WHERE idCuenta = :idc
              AND (strategy = 'RIDER' OR strategy LIKE '%%CART%%')
              AND (symbol = :sym OR setup = :sym)
              AND status = 'OPEN'
            LIMIT 1
        """), {"idc": req.idCuenta, "sym": req.symbol}).fetchone()
    else:
        existingTrade = db.execute(text("""
            SELECT idTrade, direction, size FROM trades
            WHERE idCuenta = :idc
              AND UPPER(strategy) LIKE :strat_pat
              AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
              AND status = 'OPEN'
            LIMIT 1
        """), {"idc": req.idCuenta, "strat_pat": f"%{targetStrategy}%", "sym": req.symbol}).fetchone()
    if existingTrade:
        raise HTTPException(
            status_code=400,
            detail=f"Ya existe una posición abierta para {req.symbol} en esta cuenta (Trade #{existingTrade[0]}). No se permiten entradas simultáneas."
        )

    dirReq = (req.direction or "LARGO").strip().upper()
    if dirReq not in ["LARGO", "CORTO"]:
        dirReq = "LARGO"

    px = _get_symbol_price_for_ratio(db, req.symbol, dirReq)
    cleanSym = req.symbol.replace("/", "").upper()
    rowSym = db.execute(text("SELECT min_lots, margen FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
    margenPct = float(rowSym[1] or 0.5) if rowSym else 0.5

    marginUsed = round(calculate_margin(req.symbol, req.units, px, margenPct), 2)

    rowAcc = db.execute(text("SELECT Capital, riesgoPorOperacion, COALESCE(indicadorMargen, 200.0) FROM cuenta WHERE idCuenta = :idc"), {"idc": req.idCuenta}).fetchone()
    if not rowAcc:
        raise HTTPException(status_code=404, detail="Cuenta no encontrada")
    cap = float(rowAcc[0] or 1000.0)
    minMarginReq = float(rowAcc[2] or 200.0)

    canOperate, marginInd, totalMargin, equity, minMarginReq = check_account_margin_health(db, req.idCuenta, cap)
    if not canOperate:
        raise HTTPException(
            status_code=400,
            detail=f"Indicador de margen actual ({marginInd:.1f}%) es menor al {minMarginReq:.0f}% requerido para la cuenta"
        )

    isAllowed, projInd = check_projected_margin(equity, totalMargin, marginUsed, minMarginReq)
    if not isAllowed:
        raise HTTPException(
            status_code=400,
            detail=f"Margen proyectado insuficiente ({projInd:.1f}% < {minMarginReq:.0f}% requerido). Margen requerido: ${marginUsed:,.2f}"
        )

    if targetStrategy == "VWAP":
        from backend.services.trade_executor import check_bucket_margin_budget
        b_ok, b_info = check_bucket_margin_budget(db, req.idCuenta, "VWAP", marginUsed, equity, minMarginReq)
        if not b_ok:
            raise HTTPException(status_code=400, detail=str(b_info.get("reason") or "Cupo de rubro excedido"))
        try:
            from backend.core.market_hours import is_market_open_at as _is_mo_open
            now_cdmx_str = datetime.now(pytz.timezone("America/Mexico_City")).strftime("%Y-%m-%d %H:%M")
            if not _is_mo_open(req.symbol, now_cdmx_str):
                raise HTTPException(status_code=400, detail=f"Mercado cerrado para {req.symbol}. Entrada VWAP bloqueada.")
        except HTTPException:
            raise
        except Exception:
            pass
        try:
            from backend.services.weekendGuardService import isWeekendClosingWindow
            if isWeekendClosingWindow(symbol=req.symbol, dbSession=db):
                raise HTTPException(status_code=400, detail=f"Ventana de cierre de fin de semana activa para {req.symbol}.")
        except HTTPException:
            raise
        except Exception:
            pass
        try:
            from backend.services.holidayService import isHolidayEntryBlocked
            is_hol, hol_reason = isHolidayEntryBlocked()
            if is_hol:
                raise HTTPException(status_code=400, detail=f"Entradas bloqueadas por día festivo: {hol_reason or 'feriado'}.")
        except HTTPException:
            raise
        except Exception:
            pass
        if dirReq == "CORTO":
            try:
                from backend.services.dividendService import isDividendShortRestricted
                is_div, div_reason = isDividendShortRestricted(db, req.symbol)
                if is_div:
                    raise HTTPException(status_code=400, detail=f"CORTO bloqueado por dividendo en {req.symbol}: {div_reason or 'ex-dividend'}.")
            except HTTPException:
                raise
            except Exception:
                pass
        try:
            comp_list = annotate_strategy_list_compatibility(db, "VWAP", [{"symbol": req.symbol, "idCuenta": req.idCuenta}])
            if comp_list and not comp_list[0].get("compatible", True):
                raise HTTPException(status_code=400, detail=f"Emisora {req.symbol} incompatible con VWAP: {comp_list[0].get('incompatibleReason') or 'no apta'}.")
        except HTTPException:
            raise
        except Exception:
            pass

    setupName = req.setup or req.symbol
    now = datetime.now()

    slVal = None
    tpVal = None
    if targetStrategy == "VWAP" and px and px > 0:
        minRrVal = 2.0
        try:
            rrRow = db.execute(text("""
                SELECT minRr FROM userVWAP
                WHERE idCuenta = :idc AND UPPER(REPLACE(symbol, '/', '')) = :s
                  AND (borrado = 0 OR borrado IS NULL)
                LIMIT 1
            """), {"idc": req.idCuenta, "s": cleanSym}).fetchone()
            if rrRow and rrRow[0] and float(rrRow[0]) > 0:
                minRrVal = float(rrRow[0])
        except Exception:
            pass
        slDist = px * 0.005
        if dirReq == "LARGO":
            slVal = round(px - slDist, 5)
            tpVal = round(px + slDist * minRrVal, 5)
        else:
            slVal = round(px + slDist, 5)
            tpVal = round(px - slDist * minRrVal, 5)

    res = execute_single_asset_entry(
        dbSession=db,
        idCuenta=req.idCuenta,
        strategy=targetStrategy,
        setup=setupName,
        symbol=req.symbol,
        direction=dirReq,
        timeframe=req.timeframe or ("15min" if targetStrategy == "VWAP" else "1h"),
        size=req.units,
        price=px,
        sl=slVal,
        tp=tpVal,
        margenPct=margenPct,
        comment=f"Entrada Manual {targetStrategy} ({dirReq})",
        signalType=f"{targetStrategy} Manual",
        candleDt=now
    )

    if not res.get("success"):
        raise HTTPException(status_code=500, detail=f"Fallo al ejecutar la orden en el bróker: {res.get('error')}")

    return {
        "success": True,
        "message": f"Orden {targetStrategy} manual de {dirReq} para {req.symbol} ({req.units} uds) ejecutada exitosamente.",
        "data": res
    }


class RatioCoberturaPreviewRequest(BaseModel):
    idCuenta: int
    numerador: str
    denominador: str
    symbol: str
    units: Optional[float] = None


class RatioCoberturaOpenRequest(BaseModel):
    idCuenta: int
    numerador: str
    denominador: str
    symbol: str
    units: float
    timeframe: Optional[str] = "1h"


@router.post("/trades/preview-manual-coverage")
def preview_manual_coverage(
    req: RatioCoberturaPreviewRequest,
    db: Session = Depends(get_db)
):
    from backend.core.pnl_calculator import calculate_margin
    from backend.services.trade_executor import check_account_margin_health

    s1 = f"{req.numerador} - {req.denominador}"
    s2 = f"{req.denominador} - {req.numerador}"
    cleanSym = req.symbol.replace("/", "").upper()

    mainRows = db.execute(text("""
        SELECT idTrade, setup, direction, size
        FROM trades
        WHERE idCuenta = :idc
          AND status = 'OPEN'
          AND strategy = 'RATIO'
          AND LOWER(TRIM(setup)) NOT LIKE '% cobertura'
          AND TRIM(setup) IN (:s1, :s2)
          AND UPPER(REPLACE(symbol, '/', '')) = :cleanSym
        ORDER BY idTrade ASC
    """), {"idc": req.idCuenta, "s1": s1, "s2": s2, "cleanSym": cleanSym}).fetchall()

    hasMainPosition = len(mainRows) > 0
    baseSetup = str(mainRows[0][1]).strip() if hasMainPosition else s1
    suggestedUnits = round(sum(float(r[3] or 0.0) for r in mainRows), 4) if hasMainPosition else 0.0
    mainDirRaw = str(mainRows[0][2] or "LARGO").upper() if hasMainPosition else "LARGO"
    mainDirection = "LARGO" if ("LARG" in mainDirRaw or "BUY" in mainDirRaw) else "CORTO"
    coverageDirection = "CORTO" if mainDirection == "LARGO" else "LARGO"

    rowSym = db.execute(text("SELECT min_lots, margen, symbol FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
    minLots = float(rowSym[0] or 1.0) if rowSym else 1.0
    margenPct = float(rowSym[1] or 0.5) if rowSym else 0.5

    px = _get_symbol_price_for_ratio(db, req.symbol, coverageDirection)

    rowAcc = db.execute(text("SELECT Capital, COALESCE(indicadorMargen, 200.0) FROM cuenta WHERE idCuenta = :idc"), {"idc": req.idCuenta}).fetchone()
    if not rowAcc:
        raise HTTPException(status_code=404, detail="Cuenta no encontrada")

    cap = float(rowAcc[0] or 1000.0)
    minMarginRequired = float(rowAcc[1] or 200.0)

    canOperate, marginInd, totalMargin, equity, minMarginRequired = check_account_margin_health(db, req.idCuenta, cap)
    availableEquity = max(0.0, equity - totalMargin)

    effectiveUnits = float(req.units) if (req.units is not None and req.units > 0) else suggestedUnits
    marginUsed = round(calculate_margin(req.symbol, effectiveUnits, px, margenPct), 2) if effectiveUnits > 0 else 0.0
    notional = _calculate_notional_usd(req.symbol, effectiveUnits, px) if effectiveUnits > 0 else 0.0

    projectedTotalMargin = round(totalMargin + marginUsed, 2)
    projectedIndicator = round((equity / projectedTotalMargin * 100.0), 1) if (projectedTotalMargin > 0 and equity > 0) else 0.0

    from backend.services.trade_executor import check_bucket_margin_budget
    bucketOk, bucketInfo = check_bucket_margin_budget(
        db, req.idCuenta, "COBERTURA", marginUsed, equity, minMarginRequired
    )

    isAllowed = bool(
        hasMainPosition
        and effectiveUnits > 0
        and canOperate
        and (marginUsed <= availableEquity)
        and (projectedIndicator >= minMarginRequired)
        and bucketOk
    )

    warningMessage = None
    if not hasMainPosition:
        warningMessage = f"⛔ No hay posiciones principales abiertas en la pata {req.symbol} para el ratio {s1}."
    elif effectiveUnits <= 0:
        warningMessage = "⛔ La cantidad de unidades para la cobertura debe ser mayor a 0."
    elif not canOperate:
        warningMessage = (
            f"⛔ Indicador de Margen actual ({marginInd:.1f}%) es inferior al {minMarginRequired:.0f}% mínimo requerido para la cuenta."
        )
    elif marginUsed > availableEquity:
        warningMessage = f"⛔ Margen requerido (${marginUsed:,.2f}) excede la equidad disponible (${availableEquity:,.2f})."
    elif projectedIndicator < minMarginRequired:
        warningMessage = (
            f"⛔ Margen proyectado insuficiente ({projectedIndicator:.1f}% < {minMarginRequired:.0f}% requerido). "
            f"La cobertura requiere ${marginUsed:,.2f} USD de margen."
        )
    elif not bucketOk:
        warningMessage = f"⛔ {bucketInfo['reason']}"

    return {
        "success": True,
        "setup": baseSetup,
        "coverageSetup": f"{baseSetup} Cobertura",
        "symbol": req.symbol,
        "hasMainPosition": hasMainPosition,
        "mainDirection": mainDirection,
        "coverageDirection": coverageDirection,
        "suggestedUnits": suggestedUnits,
        "effectiveUnits": effectiveUnits,
        "price": px,
        "minLots": minLots,
        "margenPct": margenPct,
        "notional": notional,
        "marginUsed": marginUsed,
        "accountCapital": cap,
        "accountEquity": round(equity, 2),
        "availableEquity": round(availableEquity, 2),
        "currentMargin": round(totalMargin, 2),
        "currentMarginIndicator": round(marginInd, 1),
        "projectedMargin": projectedTotalMargin,
        "projectedMarginIndicator": projectedIndicator,
        "minMarginRequired": minMarginRequired,
        "canOperate": canOperate,
        "isAllowed": isAllowed,
        "warningMessage": warningMessage
    }


@router.post("/trades/open-manual-coverage")
def open_manual_coverage(
    req: RatioCoberturaOpenRequest,
    db: Session = Depends(get_db)
):
    from backend.core.pnl_calculator import calculate_margin
    from backend.services.trade_executor import (
        check_account_margin_health, check_projected_margin, execute_single_asset_entry
    )

    if req.idCuenta == 3:
        raise HTTPException(status_code=403, detail="Operación no permitida en cuenta #3 (Modo solo lectura protegido)")

    if req.units <= 0:
        raise HTTPException(status_code=400, detail="La cantidad de unidades debe ser mayor a 0")

    s1 = f"{req.numerador} - {req.denominador}"
    s2 = f"{req.denominador} - {req.numerador}"
    cleanSym = req.symbol.replace("/", "").upper()

    mainRows = db.execute(text("""
        SELECT idTrade, setup, direction, size
        FROM trades
        WHERE idCuenta = :idc
          AND status = 'OPEN'
          AND strategy = 'RATIO'
          AND LOWER(TRIM(setup)) NOT LIKE '% cobertura'
          AND TRIM(setup) IN (:s1, :s2)
          AND UPPER(REPLACE(symbol, '/', '')) = :cleanSym
        ORDER BY idTrade ASC
    """), {"idc": req.idCuenta, "s1": s1, "s2": s2, "cleanSym": cleanSym}).fetchall()

    if not mainRows:
        raise HTTPException(status_code=400, detail=f"No existen posiciones abiertas en la pata {req.symbol} para el ratio {s1}.")

    baseSetup = str(mainRows[0][1]).strip()
    mainDirRaw = str(mainRows[0][2] or "LARGO").upper()
    mainDirection = "LARGO" if ("LARG" in mainDirRaw or "BUY" in mainDirRaw) else "CORTO"
    coverageDirection = "CORTO" if mainDirection == "LARGO" else "LARGO"

    px = _get_symbol_price_for_ratio(db, req.symbol, coverageDirection)
    rowSym = db.execute(text("SELECT min_lots, margen FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
    margenPct = float(rowSym[1] or 0.5) if rowSym else 0.5
    marginUsed = round(calculate_margin(req.symbol, req.units, px, margenPct), 2)

    rowAcc = db.execute(text("SELECT Capital, COALESCE(indicadorMargen, 200.0) FROM cuenta WHERE idCuenta = :idc"), {"idc": req.idCuenta}).fetchone()
    if not rowAcc:
        raise HTTPException(status_code=404, detail="Cuenta no encontrada")
    cap = float(rowAcc[0] or 1000.0)
    minMarginReq = float(rowAcc[1] or 200.0)

    canOperate, marginInd, totalMargin, equity, minMarginReq = check_account_margin_health(db, req.idCuenta, cap)
    if not canOperate:
        raise HTTPException(
            status_code=400,
            detail=f"Indicador de margen actual ({marginInd:.1f}%) es menor al {minMarginReq:.0f}% requerido para la cuenta"
        )

    isAllowed, projInd = check_projected_margin(equity, totalMargin, marginUsed, minMarginReq)
    if not isAllowed:
        raise HTTPException(
            status_code=400,
            detail=f"Margen proyectado insuficiente ({projInd:.1f}% < {minMarginReq:.0f}% requerido). Margen requerido: ${marginUsed:,.2f}"
        )

    covSetup = f"{baseSetup} Cobertura"
    now = datetime.now()

    res = execute_single_asset_entry(
        dbSession=db,
        idCuenta=req.idCuenta,
        strategy="RATIO",
        setup=covSetup,
        symbol=req.symbol,
        direction=coverageDirection,
        timeframe=req.timeframe or "1h",
        size=req.units,
        price=px,
        sl=None,
        tp=None,
        margenPct=margenPct,
        comment=f"Entrada por Cobertura RATIO ({coverageDirection})",
        signalType="RATIO Cobertura Manual",
        candleDt=now
    )

    if not res.get("success"):
        raise HTTPException(status_code=500, detail=f"Fallo al ejecutar la cobertura en el bróker: {res.get('error')}")

    return {
        "success": True,
        "setup": covSetup,
        "direction": coverageDirection,
        "message": f"Cobertura manual ({coverageDirection}) para {req.symbol} ({req.units:g} uds) ejecutada exitosamente.",
        "data": res
    }


@router.post("/trades/close-coverage/{idCuenta}")
def manual_close_coverage(
    idCuenta: int,
    setup: str,
    symbol: Optional[str] = None,
    force_local: bool = Query(False, description="Si es True, fuerza el cierre contable en base de datos sin despachar orden al broker"),
    db: Session = Depends(get_db)
):
    """
    Cierra manualmente la(s) cobertura(s) activa(s) de un ratio a discreción del usuario.
    Permite cerrar la cobertura de una pata específica (symbol) o de ambas patas del ratio.
    NO cierra las operaciones principales del ratio ni desactiva user_ratios.operar.
    Si force_local=True, se realiza el cierre contable localmente sin enviar la orden a FOREX.com.
    """
    from backend.services.microRatio import (
        fetchAccountData, fetchSymbolData, closeSingleCoverageTrade
    )
    from sqlalchemy import text

    from urllib.parse import unquote
    setup = unquote(unquote(str(setup or ""))).strip()
    if symbol:
        symbol = unquote(unquote(str(symbol or ""))).strip()

    # Proteger estrictamente la cuenta #3 (Raúl Colin)
    if idCuenta == 3:
        raise HTTPException(status_code=403, detail="Operación no permitida en cuenta #3 (Modo solo lectura protegido)")

    accountData = fetchAccountData(db, idCuenta)
    if not accountData:
        raise HTTPException(status_code=404, detail="Account not found")

    sql = text("""
        SELECT idTrade, idCuenta, strategy, setup, symbol, direction, 
               openTime, size, entryPrice, margin_used, pnl, ticketId
        FROM trades
        WHERE idCuenta = :idc 
          AND status = 'OPEN' 
          AND (
            strategy IN ('COBERTURA', 'COBERTURA INICIAL')
            OR (strategy = 'RATIO' AND LOWER(TRIM(setup)) LIKE '% cobertura')
          )
          AND (TRIM(REPLACE(setup, ' Cobertura', '')) = :setup OR setup LIKE :setupPattern)
    """)
    trades_rows = db.execute(sql, {"idc": idCuenta, "setup": setup, "setupPattern": f"%{setup}%"}).fetchall()
    
    if not trades_rows:
        raise HTTPException(status_code=404, detail="No active coverage trades found for this ratio")

    coverage_trades = [dict(r._mapping) for r in trades_rows]
    if symbol and symbol.strip():
        sym_clean = symbol.strip().upper()
        coverage_trades = [t for t in coverage_trades if t.get("symbol", "").replace("/", "").upper() == sym_clean.replace("/", "")]

    if not coverage_trades:
        raise HTTPException(status_code=404, detail=f"No active coverage trade found for symbol {symbol}")

    closed_count = 0
    errors = []

    for cob_trade in coverage_trades:
        sym = cob_trade["symbol"]
        sym_data = fetchSymbolData(db, sym)
        live_px = get_live_price_from_mt5(sym)
        if live_px is None or live_px <= 0:
            row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": sym.replace("/", "").upper()}).fetchone()
            live_px = float(row_c[0]) if row_c and row_c[0] else float(cob_trade.get("entryPrice", 1.0))

        success, err_detail = closeSingleCoverageTrade(
            dbSession=db,
            idCuenta=idCuenta,
            setupName=setup,
            coverageTrade=cob_trade,
            latestPrice=live_px,
            symData=sym_data,
            accountData=accountData,
            closeReason="CIERRE MANUAL A DISCRECIÓN DEL USUARIO" if not force_local else "CIERRE ADMINISTRATIVO MANUAL (FORZADO LOCAL)",
            returnDetail=True,
            force_local=force_local
        )
        if success:
            closed_count += 1
        else:
            err_lower = str(err_detail).lower()
            if "mercado cerrado" in err_lower or "statusreason': 75" in err_lower or "statusreason': 10" in err_lower:
                clean_err = f"El mercado de {sym} está actualmente CERRADO en FOREX.com (el horario regular para ETFs/Acciones finalizó a las 15:00 CST / 16:00 EST). Podrá cerrarse cuando el mercado reabra a las 8:30 CST."
            else:
                clean_err = f"Fallo al cerrar cobertura para {sym}: {err_detail}"
            errors.append(clean_err)

    if closed_count == 0 and errors:
        raise HTTPException(status_code=400, detail="; ".join(errors))

    return {
        "status": "ok",
        "closedCount": closed_count,
        "message": f"Se cerraron {closed_count} cobertura(s) manualmente para {setup}"
    }


def _get_real_trades_movimientos_data(pairA: str, pairB: str, idCuenta: Optional[int] = None, strategy: Optional[str] = None, startDate: Optional[str] = None, endDate: Optional[str] = None, weeklyMode: bool = False) -> Dict[str, Any]:
    from backend.database.models import SessionLocal
    from sqlalchemy import text
#     from datetime import datetime

    pairA = unquote(pairA).strip()
    pairB = unquote(pairB).strip()
    setup_ab = f"{pairA} - {pairB}"
    setup_ba = f"{pairB} - {pairA}"

    with SessionLocal() as db_session:
        current_capital = 10000.0
        account_name = ""
        if idCuenta:
            row_acc = db_session.execute(
                text("SELECT Capital, Nombre FROM cuenta WHERE idCuenta = :idc"),
                {"idc": idCuenta}
            ).fetchone()
            if row_acc:
                if row_acc[0] is not None:
                    current_capital = float(row_acc[0])
                if row_acc[1] is not None:
                    account_name = str(row_acc[1])

        is_cart_strategy = bool(strategy and ("CART" in str(strategy).upper() or "RIDER" in str(strategy).upper()))
        is_sniper_strategy = bool(strategy and "SNIPER" in str(strategy).upper())
        is_breakout_strategy = bool(strategy and "BREAKOUT" in str(strategy).upper())
        is_silverbullet_strategy = bool(strategy and ("SILVER" in str(strategy).upper() or "BULLET" in str(strategy).upper()))
        is_qtrend_strategy = bool(strategy and "QTREND" in str(strategy).upper())
        is_ichimoku_strategy = bool(strategy and "ICHIMOKU" in str(strategy).upper())
        is_vwap_strategy = bool(strategy and "VWAP" in str(strategy).upper())
        is_patron4h_strategy = bool(strategy and "PATRON4H" in str(strategy).upper())
        is_speedbot_strategy = bool(strategy and "SPEEDBOT" in str(strategy).upper())
        is_swing4h_strategy = bool(strategy and "SWING4H" in str(strategy).upper())
        is_pendulum_strategy = bool(strategy and "PENDULUM" in str(strategy).upper())
        is_sweep_strategy = bool(strategy and "SWEEP" in str(strategy).upper())
        is_fibonacci_strategy = bool(strategy and "FIBONACCI" in str(strategy).upper())
        clean_pA = pairA.replace("/", "").replace("_", "").upper()
        if is_cart_strategy:
            query = """
                SELECT 
                    idTrade, idCuenta, strategy, setup, symbol, status, direction,
                    intervalo, pnl, candleTime, openTime, closeTime, size,
                    entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven,
                    commission, margin_used, ticketId
                FROM trades
                WHERE (strategy = 'RIDER' OR strategy LIKE '%%CART%%' OR strategy LIKE '%%RIDER%%')
                  AND (
                      symbol = :pA OR setup = :pA
                      OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :clean_pA
                  )
            """
            params = {"pA": pairA, "clean_pA": clean_pA}
        elif is_sniper_strategy:
            query = """
                SELECT 
                    idTrade, idCuenta, strategy, setup, symbol, status, direction,
                    intervalo, pnl, candleTime, openTime, closeTime, size,
                    entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven,
                    commission, margin_used, ticketId
                FROM trades
                WHERE strategy LIKE '%%SNIPER%%'
                  AND (
                      symbol = :pA OR setup = :pA
                      OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :clean_pA
                  )
            """
            params = {"pA": pairA, "clean_pA": clean_pA}
        elif is_breakout_strategy:
            query = """
                SELECT 
                    idTrade, idCuenta, strategy, setup, symbol, status, direction,
                    intervalo, pnl, candleTime, openTime, closeTime, size,
                    entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven,
                    commission, margin_used, ticketId
                FROM trades
                WHERE strategy LIKE '%%BREAKOUT%%'
                  AND (
                      symbol = :pA OR setup = :pA
                      OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :clean_pA
                  )
            """
            params = {"pA": pairA, "clean_pA": clean_pA}
        elif is_silverbullet_strategy:
            query = """
                SELECT 
                    idTrade, idCuenta, strategy, setup, symbol, status, direction,
                    intervalo, pnl, candleTime, openTime, closeTime, size,
                    entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven,
                    commission, margin_used, ticketId
                FROM trades
                WHERE (UPPER(strategy) LIKE '%%SILVER%%' OR UPPER(strategy) LIKE '%%BULLET%%')
                  AND (
                      symbol = :pA OR setup = :pA
                      OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :clean_pA
                  )
            """
            params = {"pA": pairA, "clean_pA": clean_pA}
        elif is_qtrend_strategy:
            query = """
                SELECT 
                    idTrade, idCuenta, strategy, setup, symbol, status, direction,
                    intervalo, pnl, candleTime, openTime, closeTime, size,
                    entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven,
                    commission, margin_used, ticketId
                FROM trades
                WHERE UPPER(strategy) LIKE '%%QTREND%%'
                  AND (
                      symbol = :pA OR setup = :pA
                      OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :clean_pA
                  )
            """
            params = {"pA": pairA, "clean_pA": clean_pA}
        elif is_ichimoku_strategy:
            query = """
                SELECT 
                    idTrade, idCuenta, strategy, setup, symbol, status, direction,
                    intervalo, pnl, candleTime, openTime, closeTime, size,
                    entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven,
                    commission, margin_used, ticketId
                FROM trades
                WHERE UPPER(strategy) LIKE '%%ICHIMOKU%%'
                  AND (
                      symbol = :pA OR setup = :pA
                      OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :clean_pA
                  )
            """
            params = {"pA": pairA, "clean_pA": clean_pA}
        elif is_vwap_strategy or is_patron4h_strategy or is_speedbot_strategy or is_swing4h_strategy or is_pendulum_strategy or is_sweep_strategy or is_fibonacci_strategy:
            strat_tag = "VWAP" if is_vwap_strategy else ("PATRON4H" if is_patron4h_strategy else ("SPEEDBOT" if is_speedbot_strategy else ("SWING4H" if is_swing4h_strategy else ("PENDULUM" if is_pendulum_strategy else ("SWEEP" if is_sweep_strategy else "FIBONACCI")))))
            query = """
                SELECT 
                    idTrade, idCuenta, strategy, setup, symbol, status, direction,
                    intervalo, pnl, candleTime, openTime, closeTime, size,
                    entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven,
                    commission, margin_used, ticketId
                FROM trades
                WHERE UPPER(strategy) LIKE :strat_pat
                  AND (
                      symbol = :pA OR setup = :pA
                      OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :clean_pA
                  )
            """
            params = {"pA": pairA, "clean_pA": clean_pA, "strat_pat": f"%{strat_tag}%"}
        else:
            query = """
                SELECT 
                    idTrade, idCuenta, strategy, setup, symbol, status, direction,
                    intervalo, pnl, candleTime, openTime, closeTime, size,
                    entryPrice, exitPrice, stopLoss, takeProfit, isBreakEven,
                    commission, margin_used, ticketId
                FROM trades
                WHERE (
                    TRIM(REPLACE(setup, ' Cobertura', '')) IN (:setupAB, :setupBA)
                    OR ((setup IS NULL OR setup = '') AND symbol IN (:pA, :pB) AND (strategy LIKE '%%RATIO%%' OR (:strat IS NOT NULL AND strategy = :strat)))
                )
            """
            params = {
                "setupAB": setup_ab,
                "setupBA": setup_ba,
                "pA": pairA,
                "pB": pairB,
                "strat": strategy
            }
        if idCuenta:
            query += " AND idCuenta = :idc"
            params["idc"] = idCuenta

        if startDate and startDate.strip():
            # Siempre incluir todas las posiciones cerradas dentro del intervalo + las posiciones en curso (OPEN) aunque se hayan abierto antes
            query += " AND (status = 'OPEN' OR COALESCE(closeTime, openTime, candleTime) >= :start_dt)"
            params["start_dt"] = startDate.strip()

        if endDate and endDate.strip():
            end_val = endDate.strip()
            if len(end_val) <= 10 or end_val.endswith(" 00:00:00"):
                end_val = end_val[:10] + " 23:59:59"
            query += " AND (status = 'OPEN' OR COALESCE(closeTime, openTime, candleTime) <= :end_dt)"
            params["end_dt"] = end_val

        query += " ORDER BY COALESCE(openTime, candleTime, idTrade) ASC"

        rows = db_session.execute(text(query), params).fetchall()

        trades_list = []
        closed_trades = []
        open_trades = []

        total_pnl = 0.0
        total_comm = 0.0
        gross_win = 0.0
        gross_loss = 0.0
        total_margin_open = 0.0

        current_cycle = 0
        last_directions = {}
        active_cycle_trades = []
        max_prev_close = None
        min_dt = None
        max_dt = None
        now_dt = datetime.now()

        # Cache de cotizaciones actuales y metadata para cálculo de PnL no realizado en trades en curso
        excent_positions_mov = get_excent_positions_map(idCuenta, db_session) if idCuenta else {}
        sym_cache = {}
        symbols_present = set(r.symbol for r in rows)
        symbols_present.add(pairA)
        symbols_present.add(pairB)

        def get_sym_data(sym):
            clean = sym.replace("/", "").upper()
            live_price = get_broker_live_price(sym, idCuenta=idCuenta, db=db_session)
            row_s = db_session.execute(text("SELECT quote_currency, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
            if not row_s:
                row_s = db_session.execute(text("SELECT quote_currency, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()

            quote_curr = str(row_s[0]).upper() if row_s and row_s[0] else ("JPY" if "JPY" in sym else ("MXN" if "MXN" in sym else "USD"))
            pip_size = float(row_s[1]) if row_s and row_s[1] is not None and float(row_s[1]) > 0 else (0.01 if "JPY" in sym else 0.0001)

            if live_price is not None:
                return float(live_price), quote_curr, pip_size

            row_c = db_session.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
            if not row_c:
                row_c = db_session.execute(text("SELECT closePrice FROM stockprices WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY priceDate DESC LIMIT 1"), {"s": clean}).fetchone()

            cur_close = float(row_c[0]) if row_c and row_c[0] else 1.0
            return cur_close, quote_curr, pip_size

        for s in symbols_present:
            sym_cache[s] = get_sym_data(s)

        for r in rows:
            comm_val = float(r.commission or 0.0)
            status_val = str(r.status or "OPEN").upper()
            margin_val = float(r.margin_used or 0.0)

            if status_val == "OPEN":
                cur_px, qc, pip_sz = sym_cache.get(r.symbol, (float(r.entryPrice or 1.0), "USD", 0.0001))
                entry_val = float(r.entryPrice or cur_px)
                t_ticket_mov = str(getattr(r, "ticketId", "") or "").strip()
                ep_mov = excent_positions_mov.get(t_ticket_mov) if (excent_positions_mov and t_ticket_mov) else None
                if ep_mov:
                    if ep_mov.get("currentPrice"):
                        cur_px = float(ep_mov["currentPrice"])
                    pnl_val = round(float(ep_mov.get("netProfit", 0.0)), 2)
                    net_trade_pnl = pnl_val
                    if ep_mov.get("marginRequired") is not None and ep_mov["marginRequired"] > 0:
                        margin_val = float(ep_mov["marginRequired"])
                else:
                    calc_pnl, pips, pip_val_usd, _mov = calculate_unrealized_pnl(
                        symbol=r.symbol,
                        direction=r.direction,
                        entry_price=entry_val,
                        current_price=cur_px,
                        size=float(r.size or 0.0),
                        pip_size=pip_sz
                    )
                    pnl_val = calc_pnl
                    net_trade_pnl = pnl_val - comm_val
                exit_price_val = round(cur_px, 5)
            else:
                pnl_val = float(r.pnl or 0.0)
                if pnl_val == 0.0 and r.exitPrice is not None and r.entryPrice is not None and float(r.entryPrice) > 0 and float(r.exitPrice) > 0:
                    pip_sz = 0.01 if "JPY" in r.symbol else 0.0001
                    calc_fb_pnl, _, _, _ = calculate_unrealized_pnl(
                        symbol=r.symbol,
                        direction=r.direction,
                        entry_price=float(r.entryPrice),
                        current_price=float(r.exitPrice),
                        size=float(r.size or 0.0),
                        pip_size=pip_sz
                    )
                    pnl_val = round(calc_fb_pnl, 2)
                net_trade_pnl = pnl_val - comm_val
                cur_px = None
                exit_price_val = float(r.exitPrice) if r.exitPrice is not None else None

            t_open = r.openTime or r.candleTime
            t_close = r.closeTime

            if t_open:
                if min_dt is None or t_open < min_dt:
                    min_dt = t_open
            if t_close and t_close <= now_dt:
                if max_dt is None or t_close > max_dt:
                    max_dt = t_close
            elif t_open and t_open <= now_dt:
                if max_dt is None or t_open > max_dt:
                    max_dt = t_open

            sym = r.symbol
            direction_str = str(r.direction or "").upper()
            is_cobertura = _is_coverage_trade(r.strategy, r.setup)

            # Comprobar si hay trades principales de este ciclo que aún sigan abiertos al momento de t_open
            has_open_main_trades = False
            if active_cycle_trades and t_open:
                for t_act in active_cycle_trades:
                    if t_act["closeTime"] is None or t_act["closeTime"] > t_open:
                        has_open_main_trades = True
                        break

            is_new_cycle = False
            if current_cycle == 0:
                is_new_cycle = True
            elif is_cobertura:
                # Las coberturas NUNCA inician un ciclo nuevo, pertenecen al ciclo activo
                is_new_cycle = False
            else:
                # Trade principal de ratio
                if not has_open_main_trades:
                    # Todos los trades anteriores ya cerraron antes de t_open
                    is_new_cycle = True
                elif sym in last_directions and last_directions[sym] != direction_str:
                    # Cambio de dirección en el mismo símbolo dentro del ciclo
                    is_new_cycle = True

            if is_new_cycle:
                current_cycle += 1
                last_directions = {}
                active_cycle_trades = []

            if not is_cobertura:
                last_directions[sym] = direction_str
                active_cycle_trades.append({
                    "idTrade": r.idTrade,
                    "closeTime": t_close,
                    "openTime": t_open
                })

            if t_close:
                if max_prev_close is None or t_close > max_prev_close:
                    max_prev_close = t_close

            t_dict = {
                "idTrade": r.idTrade,
                "idCuenta": r.idCuenta,
                "strategy": r.strategy,
                "setup": r.setup or setup_ab,
                "symbol": r.symbol,
                "status": status_val,
                "direction": str(r.direction or "").upper(),
                "intervalo": r.intervalo or "1h",
                "size": float(r.size or 0.0),
                "entryPrice": float(r.entryPrice) if r.entryPrice is not None else None,
                "exitPrice": exit_price_val,
                "currentPrice": round(cur_px, 5) if cur_px is not None else None,
                "pnl": round(pnl_val, 2),
                "commission": round(comm_val, 2),
                "netPnl": round(net_trade_pnl, 2),
                "marginUsed": round(margin_val, 2),
                "ticketId": str(r.ticketId or ""),
                "openTime": r.openTime.strftime("%Y-%m-%d %H:%M") if r.openTime else (r.candleTime.strftime("%Y-%m-%d %H:%M") if r.candleTime else ""),
                "closeTime": r.closeTime.strftime("%Y-%m-%d %H:%M") if r.closeTime else "",
                "isWin": (net_trade_pnl > 0),
                "cycleNum": current_cycle,
                "isCobertura": is_cobertura
            }
            trades_list.append(t_dict)

            if status_val == "CLOSED":
                closed_trades.append(t_dict)
                total_pnl += pnl_val
                total_comm += comm_val
                if net_trade_pnl > 0:
                    gross_win += net_trade_pnl
                elif net_trade_pnl < 0:
                    gross_loss += abs(net_trade_pnl)
            elif status_val == "OPEN":
                open_trades.append(t_dict)
                total_margin_open += margin_val

        # Configuración del Ratio / CART respetando la cuenta seleccionada y excluyendo borrados
        cleanA = pairA.replace("/", "").strip()
        cleanB = pairB.replace("/", "").strip()

        ratio_cfg = None
        if is_cart_strategy:
            if idCuenta:
                ratio_cfg = db_session.execute(text("""
                    SELECT Temporalidad, periodo, EMARapida, EMALenta, operar 
                    FROM userCART
                    WHERE REPLACE(symbol, '/', '') = :cleanA
                      AND idCuenta = :idc
                      AND (borrado = 0 OR borrado IS NULL)
                    ORDER BY id DESC LIMIT 1
                """), {"cleanA": cleanA, "idc": idCuenta}).fetchone()
            if not ratio_cfg:
                ratio_cfg = db_session.execute(text("""
                    SELECT Temporalidad, periodo, EMARapida, EMALenta, operar 
                    FROM userCART
                    WHERE REPLACE(symbol, '/', '') = :cleanA
                      AND (borrado = 0 OR borrado IS NULL)
                    ORDER BY id DESC LIMIT 1
                """), {"cleanA": cleanA}).fetchone()
        elif is_breakout_strategy:
            if idCuenta:
                ratio_cfg = db_session.execute(text("""
                    SELECT Temporalidad, periodo, 0 AS EMARapida, 0 AS EMALenta, operar 
                    FROM userBREAKOUT
                    WHERE REPLACE(symbol, '/', '') = :cleanA
                      AND idCuenta = :idc
                      AND (borrado = 0 OR borrado IS NULL)
                    ORDER BY id DESC LIMIT 1
                """), {"cleanA": cleanA, "idc": idCuenta}).fetchone()
            if not ratio_cfg:
                ratio_cfg = db_session.execute(text("""
                    SELECT Temporalidad, periodo, 0 AS EMARapida, 0 AS EMALenta, operar 
                    FROM userBREAKOUT
                    WHERE REPLACE(symbol, '/', '') = :cleanA
                      AND (borrado = 0 OR borrado IS NULL)
                    ORDER BY id DESC LIMIT 1
                """), {"cleanA": cleanA}).fetchone()
        elif is_sniper_strategy:
            if idCuenta:
                ratio_cfg = db_session.execute(text("""
                    SELECT Temporalidad, periodo, 0 AS EMARapida, 0 AS EMALenta, operar 
                    FROM userSNIPER
                    WHERE REPLACE(symbol, '/', '') = :cleanA
                      AND idCuenta = :idc
                      AND (borrado = 0 OR borrado IS NULL)
                    ORDER BY id DESC LIMIT 1
                """), {"cleanA": cleanA, "idc": idCuenta}).fetchone()
            if not ratio_cfg:
                ratio_cfg = db_session.execute(text("""
                    SELECT Temporalidad, periodo, 0 AS EMARapida, 0 AS EMALenta, operar 
                    FROM userSNIPER
                    WHERE REPLACE(symbol, '/', '') = :cleanA
                      AND (borrado = 0 OR borrado IS NULL)
                    ORDER BY id DESC LIMIT 1
                """), {"cleanA": cleanA}).fetchone()
        else:
            if idCuenta:
                ratio_cfg = db_session.execute(text("""
                    SELECT Temporalidad, periodo, EMARapida, EMALenta, operar 
                    FROM user_ratios
                    WHERE (
                        (REPLACE(numerador, '/', '') = :cleanA AND REPLACE(denominador, '/', '') = :cleanB)
                        OR (REPLACE(numerador, '/', '') = :cleanB AND REPLACE(denominador, '/', '') = :cleanA)
                    )
                    AND idCuenta = :idc
                    AND (borrado = 0 OR borrado IS NULL)
                    ORDER BY id DESC LIMIT 1
                """), {"cleanA": cleanA, "cleanB": cleanB, "idc": idCuenta}).fetchone()

            if not ratio_cfg:
                ratio_cfg = db_session.execute(text("""
                    SELECT Temporalidad, periodo, EMARapida, EMALenta, operar 
                    FROM user_ratios
                    WHERE (
                        (REPLACE(numerador, '/', '') = :cleanA AND REPLACE(denominador, '/', '') = :cleanB)
                        OR (REPLACE(numerador, '/', '') = :cleanB AND REPLACE(denominador, '/', '') = :cleanA)
                    )
                    AND (borrado = 0 OR borrado IS NULL)
                    ORDER BY id DESC LIMIT 1
                """), {"cleanA": cleanA, "cleanB": cleanB}).fetchone()

        if ratio_cfg:
            ratio_timeframe = str(ratio_cfg[0] or "1h")
            ratio_days_back = int(ratio_cfg[1] or 180)
            ratio_ema_rapida = int(ratio_cfg[2] or 2)
            ratio_ema_lenta = int(ratio_cfg[3] or 15)
            ratio_operar = bool(ratio_cfg[4])
        else:
            ratio_timeframe = "1h"
            ratio_days_back = 180
            ratio_ema_rapida = 2
            ratio_ema_lenta = 15
            ratio_operar = False

        if min_dt and max_dt and current_cycle > 0:
            start_date_str = min_dt.strftime("%Y-%m-%d %H:%M")
            end_date_str = max_dt.strftime("%Y-%m-%d %H:%M")
            total_days = max(1, (max_dt.date() - min_dt.date()).days + 1)
            total_seconds = (max_dt - min_dt).total_seconds()
            total_hours = max(1.0, total_seconds / 3600.0)
            avg_cycle_hours = round(total_hours / current_cycle, 1)
            avg_cycle_days = round(total_days / current_cycle, 1)
        elif min_dt and max_dt:
            start_date_str = min_dt.strftime("%Y-%m-%d %H:%M")
            end_date_str = max_dt.strftime("%Y-%m-%d %H:%M")
            total_days = max(1, (max_dt.date() - min_dt.date()).days + 1)
            avg_cycle_hours = 0.0
            avg_cycle_days = 0.0
        else:
            start_date_str = "-"
            end_date_str = "-"
            total_days = 0
            avg_cycle_hours = 0.0
            avg_cycle_days = 0.0

        net_profit_total = total_pnl - total_comm
        winning_count = sum(1 for t in closed_trades if t["netPnl"] > 0)
        losing_count = sum(1 for t in closed_trades if t["netPnl"] < 0)
        total_closed = len(closed_trades)
        win_rate = round((winning_count / total_closed * 100.0), 1) if total_closed > 0 else 0.0
        wr_usd = round((gross_win / (gross_win + gross_loss) * 100.0), 1) if (gross_win + gross_loss) > 0 else 0.0
        profit_factor = round((gross_win / gross_loss), 2) if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0)

        initial_capital = round(current_capital - net_profit_total, 2)
        total_return_pct = round((net_profit_total / initial_capital * 100.0), 2) if initial_capital > 0 else 0.0

        total_week_pnl = round(sum(float(t.get("netPnl", 0.0) or 0.0) for t in trades_list), 2)
        total_week_margin = round(sum(float(t.get("marginUsed", 0.0) or 0.0) for t in trades_list), 2)
        pla_pct = round((total_week_pnl / total_week_margin) * 100.0, 1) if total_week_margin > 0 else 0.0

        sorted_closed = sorted(closed_trades, key=lambda x: x["closeTime"] or x["openTime"])
        equity_curve = [{"x": "Inicio", "y": initial_capital}]
        acc_eq = initial_capital
        peak_eq_real = initial_capital if initial_capital > 0 else 0.0
        max_dd_real_pct = 0.0
        for ct in sorted_closed:
            acc_eq += ct["netPnl"]
            if acc_eq > peak_eq_real:
                peak_eq_real = acc_eq
            if peak_eq_real > 0:
                dd_cur = ((peak_eq_real - acc_eq) / peak_eq_real) * 100.0
                if dd_cur > max_dd_real_pct:
                    max_dd_real_pct = dd_cur
            d_label = ct["closeTime"] if ct["closeTime"] else ct["openTime"]
            equity_curve.append({"x": d_label, "y": round(acc_eq, 2)})

        summary = {
            "totalTrades": len(trades_list),
            "maxDrawdownPct": round(max_dd_real_pct, 2),
            "openTrades": len(open_trades),
            "closedTrades": len(closed_trades),
            "winningTrades": winning_count,
            "losingTrades": losing_count,
            "winRate": win_rate,
            "wrUsd": wr_usd,
            "profitFactor": profit_factor,
            "totalPnl": round(total_pnl, 2),
            "totalCommission": round(total_comm, 2),
            "netProfit": round(net_profit_total, 2),
            "totalReturnPct": total_return_pct,
            "plaPct": pla_pct,
            "totalWeekPnl": total_week_pnl,
            "totalWeekMargin": total_week_margin,
            "initialCapital": initial_capital,
            "currentCapital": round(current_capital, 2),
            "totalMarginUsed": round(total_margin_open, 2),
            "accountName": account_name,
            "totalCycles": current_cycle,
            "startDate": start_date_str,
            "endDate": end_date_str,
            "totalDays": total_days,
            "avgCycleHours": avg_cycle_hours,
            "avgCycleDays": avg_cycle_days,
            "ratioTimeframe": ratio_timeframe,
            "ratioDaysBack": ratio_days_back,
            "ratioEmaRapida": ratio_ema_rapida,
            "ratioEmaLenta": ratio_ema_lenta,
            "ratioOperar": ratio_operar
        }

        return {
            "status": "success",
            "pairA": pairA,
            "pairB": pairB,
            "idCuenta": idCuenta,
            "summary": summary,
            "equityCurve": equity_curve,
            "trades": trades_list
        }


@router.get("/trades/movimientos/{pairA:path}")
def get_real_trades_movimientos(
    pairA: str,
    pairB: str,
    idCuenta: Optional[int] = None,
    strategy: Optional[str] = None,
    startDate: Optional[str] = None,
    endDate: Optional[str] = None
) -> Dict[str, Any]:
    """
    Consulta las operaciones reales ejecutadas en la tabla trades
    para la estrategia de Ratio / Arbitraje, cuenta y pares seleccionados.
    """
    try:
        return _get_real_trades_movimientos_data(pairA, pairB, idCuenta, strategy, startDate, endDate)
    except Exception as e:
        logger.error(f"Error consultando movimientos reales: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/trades/movimientos-excel/{pairA:path}")
def export_real_trades_movimientos_excel(
    pairA: str,
    pairB: str,
    idCuenta: Optional[int] = None,
    strategy: Optional[str] = None,
    startDate: Optional[str] = None,
    endDate: Optional[str] = None
):
    """
    Genera y descarga un archivo Excel (.xlsx) con los movimientos reales,
    resumen del ratio, ciclos de arbitraje y métricas de desempeño.
    """
    try:
        data = _get_real_trades_movimientos_data(pairA, pairB, idCuenta, strategy, startDate, endDate)
        summary = data["summary"]
        trades = data["trades"]

        import openpyxl
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from openpyxl.utils import get_column_letter

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Movimientos Reales"
        ws.views.sheetView[0].showGridLines = True

        # Tipografías y Colores Institucionales
        font_title = Font(name="Calibri", size=14, bold=True, color="065F46")
        font_meta_lbl = Font(name="Calibri", size=10, bold=True, color="1E293B")
        font_meta_val = Font(name="Calibri", size=10, color="0F172A")
        border_thin = Border(left=Side(style='thin', color='CBD5E1'),
                             right=Side(style='thin', color='CBD5E1'),
                             top=Side(style='thin', color='CBD5E1'),
                             bottom=Side(style='thin', color='CBD5E1'))

        # Encabezado Principal
        ws["A1"] = "ATALAia - Registro de Movimientos Reales de la Estrategia (Trades)"
        ws["A1"].font = font_title

        # Bloque de Resumen y Características del Ratio
        pA_clean = data.get("pairA", pairA)
        pB_clean = data.get("pairB", pairB)
        metadata = [
            ("Ratio:", f"{pA_clean} / {pB_clean}", "Cuenta:", summary.get("accountName", f"Cuenta #{idCuenta}" if idCuenta else "Global")),
            ("Temporalidad:", summary.get("ratioTimeframe", "1h"), "Periodo de Datos:", f"{summary.get('startDate')} al {summary.get('endDate')} ({summary.get('totalDays')} días)"),
            ("EMAs:", f"Rápida: {summary.get('ratioEmaRapida')} | Lenta: {summary.get('ratioEmaLenta')}", "Estado Operar:", "Activo (ON)" if summary.get("ratioOperar") else "Inactivo (OFF)"),
            ("Total Ciclos:", f"{summary.get('totalCycles')} Ciclos", "Total Trades:", f"{summary.get('totalTrades')} ({summary.get('closedTrades')} Cerradas / {summary.get('openTrades')} Activas)"),
            ("PnL Neto Total:", f"${summary.get('netProfit', 0):,.2f} USD", "Retorno Real:", f"{summary.get('totalReturnPct', 0):.2f}%"),
            ("Win Rate:", f"{summary.get('winRate', 0):.1f}%", "Profit Factor:", str(summary.get("profitFactor", 0)))
        ]

        curr_row = 3
        for r in metadata:
            ws.cell(row=curr_row, column=1, value=r[0]).font = font_meta_lbl
            ws.cell(row=curr_row, column=2, value=r[1]).font = font_meta_val
            ws.cell(row=curr_row, column=4, value=r[2]).font = font_meta_lbl
            ws.cell(row=curr_row, column=5, value=r[3]).font = font_meta_val
            curr_row += 1

        curr_row += 1

        # Cabeceras de la Tabla
        headers = [
            "Ciclo", "ID / Ticket", "Símbolo", "Dirección", "Estatus",
            "Volumen", "Px Entrada", "Px Salida", "Fecha Apertura", "Fecha Cierre",
            "Comisión ($)", "PnL Neto ($)"
        ]
        fill_header = PatternFill(start_color="065F46", end_color="065F46", fill_type="solid")
        font_header = Font(name="Calibri", size=11, bold=True, color="FFFFFF")

        for c_idx, h in enumerate(headers, 1):
            cell = ws.cell(row=curr_row, column=c_idx, value=h)
            cell.font = font_header
            cell.fill = fill_header
            cell.alignment = Alignment(horizontal="center", vertical="center")
            cell.border = border_thin

        curr_row += 1

        # Renglones de Trades
        fill_even = PatternFill(start_color="F8FAFC", end_color="F8FAFC", fill_type="solid")
        fill_odd = PatternFill(start_color="FFFFFF", end_color="FFFFFF", fill_type="solid")
        font_row = Font(name="Calibri", size=10)

        for i, t in enumerate(trades):
            row_fill = fill_even if i % 2 == 0 else fill_odd
            vals = [
                f"Ciclo #{t.get('cycleNum', 1)}",
                t.get('ticketId') or f"#{t.get('idTrade')}",
                t.get('symbol', ''),
                f"{t.get('direction', '')} (COBERTURA)" if t.get('isCobertura') else t.get('direction', ''),
                "ACTIVA" if t.get('status') == "OPEN" else "CERRADA",
                t.get('size', 0.0),
                t.get('entryPrice') or "-",
                t.get('exitPrice') or "-",
                t.get('openTime', ''),
                t.get('closeTime', '') or "-",
                t.get('commission', 0.0),
                t.get('netPnl', 0.0)
            ]

            for c_idx, val in enumerate(vals, 1):
                cell = ws.cell(row=curr_row, column=c_idx, value=val)
                cell.font = font_row
                cell.fill = row_fill
                cell.border = border_thin

                if c_idx in [1, 2, 3, 4, 5]:
                    cell.alignment = Alignment(horizontal="center", vertical="center")
                elif c_idx == 6:
                    cell.alignment = Alignment(horizontal="right", vertical="center")
                    if isinstance(val, (int, float)):
                        cell.number_format = "#,##0.00"
                elif c_idx in [7, 8]:
                    cell.alignment = Alignment(horizontal="right", vertical="center")
                    if isinstance(val, (int, float)):
                        cell.number_format = "#,##0.00000"
                elif c_idx in [9, 10]:
                    cell.alignment = Alignment(horizontal="center", vertical="center")
                elif c_idx in [11, 12]:
                    cell.alignment = Alignment(horizontal="right", vertical="center")
                    if isinstance(val, (int, float)):
                        cell.number_format = "$#,##0.00;($#,##0.00);\"$0.00\""
                        if c_idx == 12:
                            if val > 0:
                                cell.font = Font(name="Calibri", size=10, bold=True, color="15803D")
                            elif val < 0:
                                cell.font = Font(name="Calibri", size=10, bold=True, color="B91C1C")

            curr_row += 1

        # Ancho automático de columnas
        for col in ws.columns:
            max_len = max(len(str(cell.value or '')) for cell in col)
            col_letter = get_column_letter(col[0].column)
            ws.column_dimensions[col_letter].width = max(max_len + 4, 13)

        excel_buf = io.BytesIO()
        wb.save(excel_buf)
        excel_buf.seek(0)

        clean_fn = f"movimientos_{pA_clean.replace('/', '')}_{pB_clean.replace('/', '')}.xlsx"
        return StreamingResponse(
            excel_buf,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f"attachment; filename={clean_fn}"}
        )
    except Exception as e:
        logger.error(f"Error exportando movimientos reales a Excel: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/reportes/estado-cuenta/{idCuenta}")
def getEstadoCuentaMensual(
    idCuenta: int,
    anio: Optional[int] = None,
    mes: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Retorna el estado de cuenta mensual completo: saldo inicial, saldo final, PnL neto,
    rendimiento porcentual, comisiones y listado detallado de trades.
    """
    now = datetime.now()
    targetAnio = anio or now.year
    targetMes = mes or now.month
    try:
        data = calcularYActualizarEstadoCuenta(db, idCuenta, targetAnio, targetMes)
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Error calculando estado de cuenta para #{idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/reportes/estado-cuenta/{idCuenta}/pdf")
def descargarPdfEstadoCuenta(
    idCuenta: int,
    anio: Optional[int] = None,
    mes: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Genera y descarga el documento PDF oficial del Estado de Cuenta Mensual.
    """
    now = datetime.now()
    targetAnio = anio or now.year
    targetMes = mes or now.month
    try:
        pdfBytes = generarPdfEstadoCuenta(db, idCuenta, targetAnio, targetMes)
        fileName = f"Estado_Cuenta_{idCuenta}_{targetAnio}_{targetMes:02d}.pdf"
        return Response(
            content=pdfBytes,
            media_type="application/pdf",
            headers={
                "Content-Disposition": f"attachment; filename={fileName}"
            }
        )
    except Exception as e:
        logger.error(f"Error generando PDF de estado de cuenta para #{idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/conciliacion/posiciones")
async def getConciliacionPosiciones(
    idUsuario: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Auditoría y Conciliación de Posiciones en vivo entre ATALAia y FOREX.com (Solo Consulta).
    """
    try:
        data = await obtenerConciliacionPosiciones(db, idUsuario)
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Error en conciliación de posiciones: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/conciliacion/conciliar-huerfana")
async def postConciliarHuerfanaManual(
    payload: Dict[str, Any] = Body(...),
    db: Session = Depends(get_db)
):
    """
    Concilia manualmente una posición huérfana (o todas las huérfanas de BD de una cuenta)
    verificando que ya esté cerrada en el bróker y devolviendo margen + PnL a cuenta.Capital.
    """
    try:
        id_cuenta = int(payload.get("idCuenta") or 0)
        id_trade_raw = payload.get("idTrade")
        id_trade = int(id_trade_raw) if id_trade_raw not in (None, "", 0, "0") else None
        ticket_id = str(payload.get("ticketId") or "").strip() or None
        res = await conciliarHuerfanaManual(db, id_cuenta, id_trade, ticket_id)
        return res
    except Exception as e:
        logger.error(f"Error en conciliación manual de huérfana: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/conciliacion/pedir-correccion")
async def postPedirCorreccionHuerfana(
    payload: Dict[str, Any] = Body(...),
    db: Session = Depends(get_db)
):
    """
    Ejecuta la corrección automática completa de huérfanas y discrepancias
    (cierre de HUERFANO_ATALAIA contra historial del bróker + devolución de margen/PnL,
    sincronización de HUERFANO_FOREX y ajuste de DIFERENCIA).
    """
    try:
        id_cuenta_raw = payload.get("idCuenta")
        id_usuario_raw = payload.get("idUsuario")
        id_trade_raw = payload.get("idTrade")
        id_cuenta = int(id_cuenta_raw) if id_cuenta_raw not in (None, "", 0, "0") else None
        id_usuario = int(id_usuario_raw) if id_usuario_raw not in (None, "", 0, "0") else None
        id_trade = int(id_trade_raw) if id_trade_raw not in (None, "", 0, "0") else None
        ticket_id = str(payload.get("ticketId") or "").strip() or None
        status_pos = str(payload.get("status") or "").strip() or None
        res = await corregirHuerfanasAutomatico(
            db,
            idCuenta=id_cuenta,
            idUsuario=id_usuario,
            idTrade=id_trade,
            ticketId=ticket_id,
            statusPos=status_pos,
        )
        return res
    except Exception as e:
        logger.error(f"Error en corrección automática de huérfanas: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/reportes/inicializar-saldos")
def api_inicializar_saldos(
    anio: Optional[int] = None,
    mes: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Inicializa los registros de saldoCuentaMensual de todas las cuentas registradas.
    """
    try:
        res = inicializarSaldosHistoricos(db, anio, mes)
        return {"status": "success", "message": f"Saldos inicializados para {len(res)} cuentas", "data": res}
    except Exception as e:
        logger.error(f"Error al inicializar saldos de cuentas: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))



@router.post("/reportes/liquidar-comisiones")
def api_liquidar_comisiones(
    anio: Optional[int] = None,
    mes: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Ejecuta el corte mensual y transfiere el total de comisiones calculadas sobre
    el neteo positivo de PnL a la cuenta concentradora correspondiente, debitándolo
    del Capital de la cuenta origen.
    """
    try:
        res = liquidarComisionesFinDeMes(db, anio, mes)
        return {"status": "success", "message": "Liquidación de comisiones completada", "data": res}
    except Exception as e:
        logger.error(f"Error liquidando comisiones de fin de mes: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


class MovimientoCapitalRequest(BaseModel):
    tipo: str  # "DEPOSITO" o "RETIRO"
    monto: float
    fecha: Optional[str] = None  # "YYYY-MM-DD" o "YYYY-MM-DD HH:MM:SS"
    concepto: Optional[str] = ""
    folio: Optional[str] = ""


@router.post("/cuentas/{idCuenta}/movimientos")
@router.post("/reportes/cuentas/{idCuenta}/movimientos")
def api_registrar_movimiento_capital(
    idCuenta: int,
    req: MovimientoCapitalRequest,
    db: Session = Depends(get_db)
):
    """
    Registra un movimiento de capital (Depósito o Retiro) para la cuenta especificada.
    - Crea la trazabilidad en la tabla trades (strategy='Depósito'/'Retiro', status='CLOSED').
    - Actualiza el Capital de la cuenta.
    - Sincroniza y totaliza saldoCuentaMensual del mes del movimiento sin distorsionar métricas de Forex.
    """
    try:
        fecha_dt = None
        if req.fecha and req.fecha.strip():
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d"):
                try:
                    fecha_dt = datetime.strptime(req.fecha.strip(), fmt)
                    break
                except ValueError:
                    pass

        res = registrarMovimientoCapital(
            dbSession=db,
            idCuenta=idCuenta,
            tipo=req.tipo,
            monto=req.monto,
            fecha=fecha_dt,
            concepto=req.concepto or "",
            folio=req.folio or ""
        )
        return {
            "status": "success",
            "message": f"{res['tipo']} registrado correctamente para la Cuenta #{idCuenta}",
            "data": res
        }
    except ValueError as ve:
        logger.warning(f"Validación fallida en movimiento de capital #{idCuenta}: {ve}")
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        logger.error(f"Error registrando movimiento de capital para #{idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/cuentas/{idCuenta}/movimientos")
@router.get("/reportes/cuentas/{idCuenta}/movimientos")
def api_obtener_movimientos_capital(
    idCuenta: int,
    anio: Optional[int] = None,
    mes: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Obtiene el histórico de depósitos y retiros de una cuenta con opción de filtro por año y mes.
    """
    try:
        movs = obtenerMovimientosCapital(db, idCuenta, anio, mes)
        return {"status": "success", "count": len(movs), "data": movs}
    except Exception as e:
        logger.error(f"Error consultando movimientos de capital para #{idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# ==============================================================================
# REPORTE JERÁRQUICO MULTINIVEL (USUARIO -> CUENTA -> ESTRATEGIA -> INSTRUMENTO -> HECHO)
# ==============================================================================

def generarDatosReporteJerarquico(
    db: Session,
    fechaInicio: Optional[str] = None,
    fechaFin: Optional[str] = None,
    idUsuario: Optional[int] = None,
    idCuenta: Optional[int] = None,
    estrategia: Optional[str] = None
) -> Dict[str, Any]:
    from datetime import date
    now = datetime.now()
    cur_year = now.year
    d_year_limit = date(cur_year, 12, 31)
    fecha_corte = min(now.date(), d_year_limit)

    # Por defecto inicializa desde el 1 de enero del año actual hasta la fecha actual
    if not fechaInicio:
        fechaInicio = f"{cur_year}-01-01"
    if not fechaFin:
        fechaFin = fecha_corte.strftime("%Y-%m-%d")

    dt_start = f"{fechaInicio} 00:00:00"
    dt_end = f"{fechaFin} 23:59:59"

    try:
        d_start = datetime.strptime(fechaInicio, "%Y-%m-%d")
        d_end = datetime.strptime(fechaFin, "%Y-%m-%d")
        dias_periodo = max(1, (d_end - d_start).days + 1)
    except Exception:
        dias_periodo = 30
    factor_anual = 365.0 / dias_periodo

    def calcular_tae(net: float, cap_base: float, dias: int = dias_periodo) -> float:
        """Calcula la Tasa Anual Equivalente (TAE / APY) con capitalización compuesta según las fechas de cabecera."""
        if cap_base <= 0 or dias <= 0:
            return 0.0
        r = net / cap_base
        if 1.0 + r <= 0:
            return -100.0
        try:
            exp = 365.0 / max(1, dias)
            val = (math.pow(1.0 + r, exp) - 1.0) * 100.0
            if val > 999999.0:
                return 999999.0
            elif val < -100.0:
                return -100.0
            return round(val, 2)
        except OverflowError:
            return 999999.0
        except Exception:
            return round(r * (365.0 / dias) * 100.0, 2)

    clauses = [
        "t.status = 'CLOSED'",
        "t.closeTime >= :dt_start",
        "t.closeTime <= :dt_end",
        # REGLA: Excluir movimientos de capital (depósitos y retiros) para no distorsionar métricas operativas de trading
        "t.strategy NOT IN ('Depósito', 'DEPOSITO', 'Deposito', 'Retiro', 'RETIRO', 'DEPOSIT', 'WITHDRAW', 'WITHDRAWAL', 'BALANCE')",
        "UPPER(COALESCE(t.strategy, '')) NOT LIKE '%DEP%'",
        "UPPER(COALESCE(t.strategy, '')) NOT LIKE '%RET%'",
        "UPPER(COALESCE(t.strategy, '')) NOT LIKE '%WITHDRAW%'",
        "UPPER(COALESCE(t.symbol, '')) NOT IN ('CASH', 'DEPOSIT', 'WITHDRAW', 'WITHDRAWAL', 'BALANCE', 'CREDIT')",
        "UPPER(COALESCE(t.direction, '')) NOT IN ('IN', 'OUT')",
        "UPPER(COALESCE(t.ticketId, '')) NOT LIKE 'DEP-%'",
        "UPPER(COALESCE(t.ticketId, '')) NOT LIKE 'RET-%'"
    ]
    params = {"dt_start": dt_start, "dt_end": dt_end}

    if idCuenta:
        clauses.append("t.idCuenta = :idCuenta")
        params["idCuenta"] = idCuenta
    if estrategia:
        est_up = estrategia.strip().upper()
        if est_up in ["RIDER", "CART", "CART ATALAIA", "RIDER ATALAIA"]:
            clauses.append("(UPPER(t.strategy) = 'RIDER' OR UPPER(t.strategy) LIKE '%CART%')")
        elif est_up in ["RATIO", "RATIOS", "RATIO ATALAIA"]:
            clauses.append("UPPER(t.strategy) LIKE '%RATIO%'")
        elif est_up in ["SNIPER", "SNIPER ATALAIA"]:
            clauses.append("UPPER(t.strategy) LIKE '%SNIPER%'")
        elif est_up in ["BREAKOUT", "BREAKOUTNY", "BREAKOUT ATALAIA"]:
            clauses.append("UPPER(t.strategy) LIKE '%BREAKOUT%'")
        elif est_up in ["SILVERBULLET", "SILVER BULLET", "SILVER_BULLET", "SILVER BULLET ATALAIA"]:
            clauses.append("(UPPER(t.strategy) = 'SILVERBULLET' OR UPPER(t.strategy) LIKE '%SILVER%BULLET%')")
        elif est_up in ["QTREND", "Q-TREND", "QTREND ATALAIA"]:
            clauses.append("(UPPER(t.strategy) LIKE '%QTREND%' OR UPPER(t.strategy) LIKE '%Q-TREND%')")
        elif est_up in ["ICHIMOKU", "ICHIMOKU ATALAIA"]:
            clauses.append("UPPER(t.strategy) LIKE '%ICHIMOKU%'")
        else:
            clauses.append("t.strategy = :estrategia")
            params["estrategia"] = estrategia
    if idUsuario:
        clauses.append("uc.idUsuario = :idUsuario")
        params["idUsuario"] = idUsuario

    where_sql = " AND ".join(clauses)

    sql = text(f"""
        SELECT 
            t.idTrade,
            t.ticketId,
            t.idCuenta,
            c.Nombre AS nombreCuenta,
            c.brokerType,
            COALESCE(c.Capital, 0.0) AS capitalCuenta,
            COALESCE(u.idUsuario, 0) AS idUsuario,
            COALESCE(TRIM(CONCAT(COALESCE(u.nombre, ''), ' ', COALESCE(u.apellidoPaterno, ''))), 'Sin Asignar') AS nombreUsuario,
            COALESCE(u.username, 'sin_usuario') AS username,
            COALESCE(t.strategy, 'OTRA') AS estrategia,
            t.symbol AS instrumento,
            t.direction,
            COALESCE(t.size, 0.0) AS size,
            COALESCE(t.entryPrice, 0.0) AS entryPrice,
            COALESCE(t.exitPrice, 0.0) AS exitPrice,
            COALESCE(t.pnl, 0.0) AS pnl,
            COALESCE(t.commission, 0.0) AS commission,
            (COALESCE(t.pnl, 0.0) - COALESCE(t.commission, 0.0)) AS pnlNeto,
            DATE_FORMAT(t.openTime, '%Y-%m-%d %H:%i:%s') AS openTime,
            DATE_FORMAT(t.closeTime, '%Y-%m-%d %H:%i:%s') AS closeTime,
            t.status
        FROM trades t
        JOIN cuenta c ON t.idCuenta = c.idCuenta
        LEFT JOIN usuarioCuenta uc ON c.idCuenta = uc.idCuenta AND uc.activo = 1
        LEFT JOIN usuario u ON uc.idUsuario = u.idUsuario
        WHERE {where_sql}
        ORDER BY nombreUsuario, c.Nombre, estrategia, instrumento, t.closeTime ASC
    """)

    result = db.execute(sql, params)
    rows = result.fetchall()

    users_map = {}
    g_trades = 0
    g_wins = 0
    g_losses = 0
    g_bruto = 0.0
    g_comm = 0.0
    g_neto = 0.0
    g_vol = 0.0

    for r in rows:
        u_id = r.idUsuario
        u_name = r.nombreUsuario if r.nombreUsuario.strip() else 'Sin Asignar'
        c_id = r.idCuenta
        c_name = f"{r.nombreCuenta} (#{r.idCuenta})"
        st_name = r.estrategia
        sym_name = r.instrumento

        pnl = float(r.pnl or 0.0)
        comm = float(r.commission or 0.0)
        net = float(r.pnlNeto or 0.0)
        vol = float(r.size or 0.0)
        cap_cuenta = float(getattr(r, 'capitalCuenta', 0.0) or 0.0)
        is_win = net > 0
        is_loss = net < 0

        # TAE solo se calcula hasta nivel de Cuenta para métricas patrimoniales institucionales
        tasa_hecho = None

        g_trades += 1
        g_bruto += pnl
        g_comm += comm
        g_neto += net
        g_vol += vol
        if is_win: g_wins += 1
        elif is_loss: g_losses += 1

        if u_id not in users_map:
            users_map[u_id] = {
                'idUsuario': u_id,
                'nombreUsuario': u_name,
                'username': r.username,
                'totalTrades': 0, 'ganadores': 0, 'perdedores': 0,
                'volumen': 0.0, 'pnlBruto': 0.0, 'comisiones': 0.0, 'pnlNeto': 0.0,
                'cuentas': {}
            }
        u = users_map[u_id]
        u['totalTrades'] += 1
        u['volumen'] += vol
        u['pnlBruto'] += pnl
        u['comisiones'] += comm
        u['pnlNeto'] += net
        if is_win: u['ganadores'] += 1
        elif is_loss: u['perdedores'] += 1

        if c_id not in u['cuentas']:
            u['cuentas'][c_id] = {
                'idCuenta': c_id,
                'nombreCuenta': c_name,
                'brokerType': r.brokerType or 'FOREX.com',
                'capitalCuenta': cap_cuenta,
                'totalTrades': 0, 'ganadores': 0, 'perdedores': 0,
                'volumen': 0.0, 'pnlBruto': 0.0, 'comisiones': 0.0, 'pnlNeto': 0.0,
                'estrategias': {}
            }
        c = u['cuentas'][c_id]
        c['totalTrades'] += 1
        c['volumen'] += vol
        c['pnlBruto'] += pnl
        c['comisiones'] += comm
        c['pnlNeto'] += net
        if is_win: c['ganadores'] += 1
        elif is_loss: c['perdedores'] += 1

        if st_name not in c['estrategias']:
            c['estrategias'][st_name] = {
                'estrategia': st_name,
                'totalTrades': 0, 'ganadores': 0, 'perdedores': 0,
                'volumen': 0.0, 'pnlBruto': 0.0, 'comisiones': 0.0, 'pnlNeto': 0.0,
                'instrumentos': {}
            }
        st = c['estrategias'][st_name]
        st['totalTrades'] += 1
        st['volumen'] += vol
        st['pnlBruto'] += pnl
        st['comisiones'] += comm
        st['pnlNeto'] += net
        if is_win: st['ganadores'] += 1
        elif is_loss: st['perdedores'] += 1

        if sym_name not in st['instrumentos']:
            st['instrumentos'][sym_name] = {
                'instrumento': sym_name,
                'totalTrades': 0, 'ganadores': 0, 'perdedores': 0,
                'volumen': 0.0, 'pnlBruto': 0.0, 'comisiones': 0.0, 'pnlNeto': 0.0,
                'hechos': []
            }
        sym = st['instrumentos'][sym_name]
        sym['totalTrades'] += 1
        sym['volumen'] += vol
        sym['pnlBruto'] += pnl
        sym['comisiones'] += comm
        sym['pnlNeto'] += net
        if is_win: sym['ganadores'] += 1
        elif is_loss: sym['perdedores'] += 1

        sym['hechos'].append({
            'idTrade': r.idTrade,
            'ticketId': r.ticketId or str(r.idTrade),
            'direction': r.direction,
            'size': round(vol, 4),
            'entryPrice': round(float(r.entryPrice), 5),
            'exitPrice': round(float(r.exitPrice), 5),
            'openTime': str(r.openTime or ''),
            'closeTime': str(r.closeTime or ''),
            'pnlBruto': round(pnl, 2),
            'commission': round(comm, 2),
            'pnlNeto': round(net, 2),
            'tasaAnualEquivalente': tasa_hecho,
            'tasaAnualReal': tasa_hecho,
            'status': r.status
        })

    usuarios_list = []
    tot_capital_global = 0.0
    tot_ytd_global = 0.0

    for u in users_map.values():
        u['winRate'] = round((u['ganadores'] / u['totalTrades'] * 100), 1) if u['totalTrades'] else 0.0
        u['pnlBruto'] = round(u['pnlBruto'], 2)
        u['comisiones'] = round(u['comisiones'], 2)
        u['pnlNeto'] = round(u['pnlNeto'], 2)
        u['volumen'] = round(u['volumen'], 4)

        cuentas_list = []
        for c in u['cuentas'].values():
            c['winRate'] = round((c['ganadores'] / c['totalTrades'] * 100), 1) if c['totalTrades'] else 0.0
            c['pnlBruto'] = round(c['pnlBruto'], 2)
            c['comisiones'] = round(c['comisiones'], 2)
            c['pnlNeto'] = round(c['pnlNeto'], 2)
            c['volumen'] = round(c['volumen'], 4)

            # Cálculo de TAE a nivel Cuenta usando el PnL y días del periodo de cabecera
            cap_c = float(c.get('capitalCuenta', 0.0) or 0.0)
            cap_base_c = cap_c if cap_c > 0 else (c['volumen'] if c['volumen'] > 0 else 1.0)
            tae_c = calcular_tae(c['pnlNeto'], cap_base_c, dias_periodo)
            c['tasaAnualEquivalente'] = tae_c
            c['tasaAnualReal'] = tae_c

            strat_list = []
            for st in c['estrategias'].values():
                st['winRate'] = round((st['ganadores'] / st['totalTrades'] * 100), 1) if st['totalTrades'] else 0.0
                st['pnlBruto'] = round(st['pnlBruto'], 2)
                st['comisiones'] = round(st['comisiones'], 2)
                st['pnlNeto'] = round(st['pnlNeto'], 2)
                st['volumen'] = round(st['volumen'], 4)
                # TAE no se calcula debajo de cuenta
                st['tasaAnualEquivalente'] = None
                st['tasaAnualReal'] = None

                inst_list = []
                for ins in st['instrumentos'].values():
                    ins['winRate'] = round((ins['ganadores'] / ins['totalTrades'] * 100), 1) if ins['totalTrades'] else 0.0
                    ins['pnlBruto'] = round(ins['pnlBruto'], 2)
                    ins['comisiones'] = round(ins['comisiones'], 2)
                    ins['pnlNeto'] = round(ins['pnlNeto'], 2)
                    ins['volumen'] = round(ins['volumen'], 4)
                    # TAE no se calcula debajo de cuenta
                    ins['tasaAnualEquivalente'] = None
                    ins['tasaAnualReal'] = None
                    inst_list.append(ins)

                inst_list.sort(key=lambda x: x['pnlNeto'], reverse=True)
                st['instrumentos'] = inst_list
                strat_list.append(st)

            strat_list.sort(key=lambda x: x['pnlNeto'], reverse=True)
            c['estrategias'] = strat_list
            cuentas_list.append(c)

        cuentas_list.sort(key=lambda x: x['pnlNeto'], reverse=True)
        u['cuentas'] = cuentas_list

        # Nivel Usuario: Consolidado patrimonial y TAE del periodo de cabecera
        u_cap = sum(float(c_obj.get('capitalCuenta', 0.0) or 0.0) for c_obj in u['cuentas'])
        tot_capital_global += u_cap
        u['capitalTotal'] = round(u_cap, 2)
        cap_base_u = u_cap if u_cap > 0 else (u['volumen'] if u['volumen'] > 0 else 1.0)
        tae_u = calcular_tae(u['pnlNeto'], cap_base_u, dias_periodo)
        u['tasaAnualEquivalente'] = tae_u
        u['tasaAnualReal'] = tae_u

        usuarios_list.append(u)

    usuarios_list.sort(key=lambda x: x['pnlNeto'], reverse=True)
    g_wr = round((g_wins / g_trades * 100), 1) if g_trades else 0.0
    cap_base_g = tot_capital_global if tot_capital_global > 0 else (g_vol if g_vol > 0 else 1.0)
    g_tasa = calcular_tae(g_neto, cap_base_g, dias_periodo)

    return {
        'periodo': {
            'fechaInicio': fechaInicio,
            'fechaFin': fechaFin,
            'diasPeriodo': dias_periodo
        },
        'resumenGeneral': {
            'totalTrades': g_trades,
            'ganadores': g_wins,
            'perdedores': g_losses,
            'winRate': g_wr,
            'volumen': round(g_vol, 4),
            'pnlBruto': round(g_bruto, 2),
            'comisiones': round(g_comm, 2),
            'pnlNeto': round(g_neto, 2),
            'tasaAnualEquivalente': g_tasa,
            'tasaAnualReal': g_tasa,
            'capitalTotal': round(tot_capital_global, 2)
        },
        'usuarios': usuarios_list
    }


@router.get("/reportes/jerarquico")
def api_get_reporte_jerarquico(
    fechaInicio: Optional[str] = None,
    fechaFin: Optional[str] = None,
    idUsuario: Optional[int] = None,
    idCuenta: Optional[int] = None,
    estrategia: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    Retorna el reporte de rendimiento jerárquico multinivel (de lo general a lo particular):
    Nivel 1: Usuario -> Nivel 2: Cuenta -> Nivel 3: Estrategia -> Nivel 4: Instrumento -> Nivel 5: Hechos
    """
    try:
        data = generarDatosReporteJerarquico(db, fechaInicio, fechaFin, idUsuario, idCuenta, estrategia)
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Error generando reporte jerárquico: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/reportes/jerarquico/excel")
def api_exportar_reporte_jerarquico_excel(
    fechaInicio: Optional[str] = None,
    fechaFin: Optional[str] = None,
    idUsuario: Optional[int] = None,
    idCuenta: Optional[int] = None,
    estrategia: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    Genera y descarga un archivo Excel (.xlsx) estructurado jerárquicamente de lo general a lo particular.
    """
    try:
        import io
        import openpyxl
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from openpyxl.utils import get_column_letter

        data = generarDatosReporteJerarquico(db, fechaInicio, fechaFin, idUsuario, idCuenta, estrategia)

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Reporte Jerárquico"
        ws.views.sheetView[0].showGridLines = True

        # Paleta institucional ATALAia
        c_navy = "0F172A"
        c_user = "1E293B"
        c_acc  = "334155"
        c_strat= "475569"
        c_sym  = "64748B"
        c_odd  = "F8FAFC"
        c_green= "059669"
        c_red  = "DC2626"

        font_title = Font(name="Calibri", size=16, bold=True, color="FFFFFF")
        font_sub = Font(name="Calibri", size=11, italic=True, color="94A3B8")
        font_hdr = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
        font_u = Font(name="Calibri", size=12, bold=True, color="FFFFFF")
        font_c = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
        font_s = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
        font_sym = Font(name="Calibri", size=10, bold=True, color="FFFFFF")
        font_body = Font(name="Calibri", size=10)
        font_bold = Font(name="Calibri", size=10, bold=True)

        fill_hdr = PatternFill(start_color=c_navy, end_color=c_navy, fill_type="solid")
        fill_u   = PatternFill(start_color=c_user, end_color=c_user, fill_type="solid")
        fill_c   = PatternFill(start_color=c_acc, end_color=c_acc, fill_type="solid")
        fill_s   = PatternFill(start_color=c_strat, end_color=c_strat, fill_type="solid")
        fill_sym = PatternFill(start_color=c_sym, end_color=c_sym, fill_type="solid")
        fill_odd = PatternFill(start_color=c_odd, end_color=c_odd, fill_type="solid")

        border_thin = Border(
            left=Side(style='thin', color='CBD5E1'),
            right=Side(style='thin', color='CBD5E1'),
            top=Side(style='thin', color='CBD5E1'),
            bottom=Side(style='thin', color='CBD5E1')
        )

        # Encabezado General
        ws.merge_cells("A1:L1")
        cell_t = ws["A1"]
        cell_t.value = "ATALA.ia · Reporte Jerárquico de Rendimiento (De lo General a lo Particular)"
        cell_t.font = font_title
        cell_t.fill = fill_hdr
        cell_t.alignment = Alignment(horizontal="left", vertical="center", indent=1)
        ws.row_dimensions[1].height = 30

        ws.merge_cells("A2:L2")
        cell_sub = ws["A2"]
        p_info = data["periodo"]
        rg = data["resumenGeneral"]
        tae_global = rg.get('tasaAnualEquivalente', rg.get('tasaAnualReal', 0.0))
        dias_str = f"{p_info.get('diasPeriodo', 30)} días"
        cell_sub.value = f"Periodo: {p_info['fechaInicio']} al {p_info['fechaFin']} ({dias_str}) | TAE Periodo: {tae_global:+.2f}% | Total Trades: {rg['totalTrades']} | Win Rate: {rg['winRate']}% | PnL Neto: ${rg['pnlNeto']:,.2f} USD"
        cell_sub.font = font_sub
        cell_sub.fill = fill_hdr
        cell_sub.alignment = Alignment(horizontal="left", vertical="center", indent=1)
        ws.row_dimensions[2].height = 20

        # Renglón 4: Columnas de datos
        headers = [
            "Nivel / Jerarquía (Usuario ➔ Cuenta ➔ Estrategia ➔ Instrumento ➔ Hecho)",
            "Tasa Anual Equivalente",
            "Tipo / Dir",
            "Volumen",
            "Px Entrada",
            "Px Salida",
            "Apertura",
            "Cierre",
            "Trades / WR",
            "PnL Bruto ($)",
            "Comisión ($)",
            "PnL Neto ($ USD)"
        ]
        ws.row_dimensions[4].height = 24
        for col_idx, h in enumerate(headers, 1):
            c = ws.cell(row=4, column=col_idx, value=h)
            c.font = font_hdr
            c.fill = fill_hdr
            c.alignment = Alignment(horizontal="center" if col_idx > 1 else "left", vertical="center")
            c.border = border_thin

        curr_r = 5

        for u in data.get("usuarios", []):
            # Nivel 1: Usuario (TOTAL USUARIO)
            ws.row_dimensions[curr_r].height = 22
            tae_u = u.get('tasaAnualEquivalente', u.get('tasaAnualReal', 0.0))
            row_vals = [
                f"👤 USUARIO: {u['nombreUsuario']} ({u['username']})   [TOTAL]",
                f"{tae_u:+.2f}%",
                "-",
                u["volumen"],
                "-", "-", "-", "-",
                f"{u['totalTrades']} ops ({u['winRate']}%)",
                u["pnlBruto"],
                u["comisiones"],
                u["pnlNeto"]
            ]
            for col_idx, val in enumerate(row_vals, 1):
                cell = ws.cell(row=curr_r, column=col_idx, value=val)
                cell.font = font_u
                cell.fill = fill_u
                cell.border = border_thin
                if col_idx in [4, 10, 11, 12]:
                    cell.number_format = "$#,##0.00" if col_idx in [10, 11, 12] else "#,##0.00"
                    cell.alignment = Alignment(horizontal="right", vertical="center")
                elif col_idx == 2:
                    cell.alignment = Alignment(horizontal="right", vertical="center")
            curr_r += 1

            for c in u.get("cuentas", []):
                # Nivel 2: Cuenta (SUBTOTAL CUENTA)
                ws.row_dimensions[curr_r].height = 20
                tae_c = c.get('tasaAnualEquivalente', c.get('tasaAnualReal', 0.0))
                row_vals = [
                    f"   💼 CUENTA: {c['nombreCuenta']} [{c['brokerType']}]   [SUBTOTAL]",
                    f"{tae_c:+.2f}%",
                    "-",
                    c["volumen"],
                    "-", "-", "-", "-",
                    f"{c['totalTrades']} ops ({c['winRate']}%)",
                    c["pnlBruto"],
                    c["comisiones"],
                    c["pnlNeto"]
                ]
                for col_idx, val in enumerate(row_vals, 1):
                    cell = ws.cell(row=curr_r, column=col_idx, value=val)
                    cell.font = font_c
                    cell.fill = fill_c
                    cell.border = border_thin
                    if col_idx in [4, 10, 11, 12]:
                        cell.number_format = "$#,##0.00" if col_idx in [10, 11, 12] else "#,##0.00"
                        cell.alignment = Alignment(horizontal="right", vertical="center")
                    elif col_idx == 2:
                        cell.alignment = Alignment(horizontal="right", vertical="center")
                curr_r += 1

                for st in c.get("estrategias", []):
                    # Nivel 3: Estrategia (SUBTOTAL ESTRATEGIA)
                    ws.row_dimensions[curr_r].height = 19
                    row_vals = [
                        f"      🎯 ESTRATEGIA: {st['estrategia']}   [SUBTOTAL]",
                        "-",
                        "-",
                        st["volumen"],
                        "-", "-", "-", "-",
                        f"{st['totalTrades']} ops ({st['winRate']}%)",
                        st["pnlBruto"],
                        st["comisiones"],
                        st["pnlNeto"]
                    ]
                    for col_idx, val in enumerate(row_vals, 1):
                        cell = ws.cell(row=curr_r, column=col_idx, value=val)
                        cell.font = font_s
                        cell.fill = fill_s
                        cell.border = border_thin
                        if col_idx in [4, 10, 11, 12]:
                            cell.number_format = "$#,##0.00" if col_idx in [10, 11, 12] else "#,##0.00"
                            cell.alignment = Alignment(horizontal="right", vertical="center")
                        elif col_idx == 2:
                            cell.alignment = Alignment(horizontal="center", vertical="center")
                    curr_r += 1

                    for ins in st.get("instrumentos", []):
                        # Nivel 4: Instrumento (SUBTOTAL INSTRUMENTO)
                        ws.row_dimensions[curr_r].height = 18
                        row_vals = [
                            f"         💱 INSTRUMENTO: {ins['instrumento']}   [SUBTOTAL]",
                            "-",
                            "-",
                            ins["volumen"],
                            "-", "-", "-", "-",
                            f"{ins['totalTrades']} ops ({ins['winRate']}%)",
                            ins["pnlBruto"],
                            ins["comisiones"],
                            ins["pnlNeto"]
                        ]
                        for col_idx, val in enumerate(row_vals, 1):
                            cell = ws.cell(row=curr_r, column=col_idx, value=val)
                            cell.font = font_sym
                            cell.fill = fill_sym
                            cell.border = border_thin
                            if col_idx in [4, 10, 11, 12]:
                                cell.number_format = "$#,##0.00" if col_idx in [10, 11, 12] else "#,##0.00"
                                cell.alignment = Alignment(horizontal="right", vertical="center")
                            elif col_idx == 2:
                                cell.alignment = Alignment(horizontal="center", vertical="center")
                        curr_r += 1

                        # Nivel 5: Hechos individuales
                        for h in ins.get("hechos", []):
                            ws.row_dimensions[curr_r].height = 16
                            pnl_val = h["pnlNeto"]
                            font_pnl = Font(name="Calibri", size=9, bold=True, color=c_green if pnl_val >= 0 else c_red)
                            row_vals = [
                                f"            • Hecho #{h['idTrade']} (Ticket: {h['ticketId']})",
                                "-",
                                h["direction"],
                                h["size"],
                                h["entryPrice"],
                                h["exitPrice"],
                                h["openTime"],
                                h["closeTime"],
                                h["status"],
                                h["pnlBruto"],
                                h["commission"],
                                h["pnlNeto"]
                            ]
                            for col_idx, val in enumerate(row_vals, 1):
                                cell = ws.cell(row=curr_r, column=col_idx, value=val)
                                if col_idx == 12:
                                    cell.font = font_pnl
                                elif col_idx == 2:
                                    cell.font = font_body
                                else:
                                    cell.font = font_body
                                cell.border = border_thin
                                if curr_r % 2 == 0:
                                    cell.fill = fill_odd
                                if col_idx in [4, 5, 6, 10, 11, 12]:
                                    cell.alignment = Alignment(horizontal="right", vertical="center")
                                    if col_idx in [10, 11, 12]:
                                        cell.number_format = "$#,##0.00"
                                    elif col_idx in [5, 6]:
                                        cell.number_format = "#,##0.00000"
                                    elif col_idx == 4:
                                        cell.number_format = "#,##0.00"
                                else:
                                    cell.alignment = Alignment(horizontal="center" if col_idx in [2, 3, 7, 8, 9] else "left", vertical="center")
                            curr_r += 1

        # Renglón Final: TOTAL GENERAL CONSOLIDADO
        ws.row_dimensions[curr_r].height = 24
        rg = data.get("resumenGeneral", {})
        border_total = Border(
            left=Side(style='thin', color='CBD5E1'),
            right=Side(style='thin', color='CBD5E1'),
            top=Side(style='thin', color='94A3B8'),
            bottom=Side(style='double', color='0F172A')
        )
        tae_global = rg.get('tasaAnualEquivalente', rg.get('tasaAnualReal', 0.0))
        row_total_vals = [
            "★ TOTAL GENERAL CONSOLIDADO",
            f"{tae_global:+.2f}%",
            "-",
            rg.get("volumen", 0.0),
            "-", "-", "-", "-",
            f"{rg.get('totalTrades', 0)} ops ({rg.get('winRate', 0.0)}%)",
            rg.get("pnlBruto", 0.0),
            rg.get("comisiones", 0.0),
            rg.get("pnlNeto", 0.0)
        ]
        font_total = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
        fill_total = PatternFill(start_color="0F172A", end_color="0F172A", fill_type="solid")
        for col_idx, val in enumerate(row_total_vals, 1):
            cell = ws.cell(row=curr_r, column=col_idx, value=val)
            cell.font = font_total
            cell.fill = fill_total
            cell.border = border_total
            if col_idx in [4, 10, 11, 12]:
                cell.number_format = "$#,##0.00" if col_idx in [10, 11, 12] else "#,##0.00"
                cell.alignment = Alignment(horizontal="right", vertical="center")
            elif col_idx == 2:
                cell.alignment = Alignment(horizontal="right", vertical="center")
            else:
                cell.alignment = Alignment(horizontal="center" if col_idx > 2 else "left", vertical="center")
        curr_r += 1

        # Auto-anchura de columnas
        for col in ws.columns:
            max_len = max(len(str(cell.value or '')) for cell in col)
            col_letter = get_column_letter(col[0].column)
            ws.column_dimensions[col_letter].width = max(max_len + 3, 12)
        ws.column_dimensions["A"].width = 55

        excel_buf = io.BytesIO()
        wb.save(excel_buf)
        excel_buf.seek(0)

        filename = f"Reporte_Jerarquico_{data['periodo']['fechaInicio']}_{data['periodo']['fechaFin']}.xlsx"
        return StreamingResponse(
            excel_buf,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f"attachment; filename={filename}"}
        )
    except Exception as e:
        logger.error(f"Error exportando reporte jerárquico a Excel: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

# ==============================================================================
# ENDPOINTS INSTITUCIONALES DE MONITOREO Y CONSOLA DE SERVICIOS
# ==============================================================================
from backend.services.system_monitor import system_monitor

@router.get("/system/services")
def api_get_system_services():
    """
    Retorna el estado en tiempo real de todos los servicios del ecosistema ATALAia.
    """
    try:
        return system_monitor.get_services_status()
    except Exception as e:
        logger.error(f"Error consultando estado de servicios del sistema: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/system/terminal")
def api_get_system_terminal(service: str = "all", lines: int = 50):
    """
    Retorna las líneas de log y actividad reciente para la consola del sistema (ATALAia Terminal).
    """
    try:
        entries = system_monitor.get_terminal_logs(service=service, max_lines=lines)
        return {
            "status": "success",
            "service": service,
            "count": len(entries),
            "entries": entries,
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
    except Exception as e:
        logger.error(f"Error consultando terminal del sistema: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/system/services/{service_id}/restart")
def api_restart_system_service(service_id: str):
    """
    Reinicia un servicio específico del ecosistema ATALAia.
    """
    try:
        import subprocess
        # Mapeo a nombre de unidad de sistema o usuario
        unit_map = {
            "mysql": ("mysql", True),
            "connectionpool": ("atalaia-1-connectionpool", False),
            "datasymbol": ("atalaia-2-datasymbol", False),
            "webhook": ("atalaia-3-webhook", False),
            "sentinel": ("atalaia-4-sentinel", False),
            "backend": ("atalaia-5-atalaia", False),
            "mt5bridge": ("atalaia-5-atalaia", False),
            "frontend": ("atalaia-5-atalaia", False),
            "microratio": ("microRatio", False),
            "microcart": ("microCart", False),
            "microcart_optimizer": ("microCartOptimizer", False),
            "microsniper": ("microSniper", False),
            "microsniper_optimizer": ("microSniperOptimizer", False),
            "weekend_orchestrator": ("weekendOrchestrator", False),
            "ngrok": ("ngrok", False)
        }
        if service_id not in unit_map:
            raise HTTPException(status_code=400, detail=f"Servicio no reiniciable o desconocido: {service_id}")
            
        unit, is_system = unit_map[service_id]
        env = os.environ.copy()
        if not is_system:
            env["XDG_RUNTIME_DIR"] = f"/run/user/{os.getuid()}"
            subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True, text=True, timeout=5, env=env)
        cmd = ["sudo", "systemctl", "restart", unit] if is_system else ["systemctl", "--user", "restart", unit]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=10, env=env)
        return {
            "status": "success" if res.returncode == 0 else "error",
            "message": f"Servicio {service_id} ({unit}) reiniciado.",
            "output": res.stdout or res.stderr
        }
    except Exception as e:
        logger.error(f"Error reiniciando servicio {service_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/system/actions/optimize-cart")
def api_run_cart_optimizer():
    """
    Ejecuta manualmente el microservicio microCartOptimizer.py para actualizar
    las sugerencias de RIDE (EMA) en userCART.
    """
    try:
        import subprocess
        python_bin = "/home/jcolinm/.venvs/Sistema/bin/python3"
        script_path = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/microCartOptimizer.py"
        env = os.environ.copy()
        env["PYTHONPATH"] = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia"
        res = subprocess.run([python_bin, script_path, "--run-now"], capture_output=True, text=True, timeout=120, env=env)
        if res.returncode != 0:
            logger.error(f"Error ejecutando microCartOptimizer: {res.stderr}")
            raise HTTPException(status_code=500, detail=f"Fallo en optimizer: {res.stderr[:200]}")
        return {
            "status": "success",
            "message": "Optimización Sabatina RIDER completada exitosamente.",
            "output": res.stdout[-400:] if res.stdout else ""
        }
    except Exception as e:
        logger.error(f"Error ejecutando optimizador manual: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/system/sniper-ml-info")
def api_get_sniper_ml_info():
    """
    Retorna metadatos y estado del modelo ML de SNIPER (RandomForest).
    """
    try:
        model_path = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/Sentinel/ml/trainedModel.joblib"
        reg_model_path = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/Sentinel/ml/trainedRegModel.joblib"
        log_path = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/logs/sniper_ml_retrain.log"
        
        info = {
            "model_exists": os.path.exists(model_path),
            "reg_model_exists": os.path.exists(reg_model_path),
            "cron_schedule": "Domingos 05:00 AM CST",
            "last_trained": "-",
            "model_size_mb": 0.0,
            "reg_model_size_mb": 0.0,
            "last_log_snippet": ""
        }
        
        if os.path.exists(model_path):
            mtime = os.path.getmtime(model_path)
            info["last_trained"] = datetime.fromtimestamp(mtime).strftime("%d/%m/%Y %H:%M:%S")
            info["model_size_mb"] = round(os.path.getsize(model_path) / (1024 * 1024), 2)
            
        if os.path.exists(reg_model_path):
            info["reg_model_size_mb"] = round(os.path.getsize(reg_model_path) / (1024 * 1024), 2)

        if os.path.exists(log_path):
            try:
                with open(log_path, "r", encoding="utf-8", errors="ignore") as f_log:
                    lines = [ln.strip() for ln in f_log.readlines() if ln.strip()]
                    if lines:
                        info["last_log_snippet"] = lines[-1]
            except Exception:
                pass
            
        return info
    except Exception as e:
        logger.error(f"Error consultando info de SNIPER ML: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/system/actions/retrain-sniper-ml")
def api_run_sniper_ml_retrain():
    """
    Ejecuta el auto-reentrenamiento de los modelos ML de SNIPER (auto_retrain.py).
    """
    try:
        import subprocess
        python_bin = "/home/jcolinm/.venvs/Sistema/bin/python3"
        script_path = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/Sentinel/ml/auto_retrain.py"
        log_file = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/logs/sniper_ml_retrain.log"
        env = os.environ.copy()
        env["PYTHONPATH"] = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia"
        
        with open(log_file, "a") as f_out:
            proc = subprocess.Popen(
                [python_bin, script_path, "--force"],
                stdout=f_out,
                stderr=subprocess.STDOUT,
                env=env
            )
            
        return {
            "status": "success",
            "message": f"Auto-reentrenamiento de SNIPER ML iniciado en segundo plano (PID: {proc.pid}). Monitorea el progreso en la terminal.",
            "pid": proc.pid
        }
    except Exception as e:
        logger.error(f"Error iniciando reentrenamiento de SNIPER ML: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/system/actions/run-weekend-orchestrator")
def api_run_weekend_orchestrator():
    """
    Ejecuta el Orquestador Maestro de Fin de Semana (weekendOrchestrator.py --run-now)
    en segundo plano para recalibrar estrategias, portafolios y generar sugerencias.
    """
    try:
        import subprocess
        python_bin = "/home/jcolinm/.venvs/Sistema/bin/python3"
        script_path = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/weekendOrchestrator.py"
        log_file = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/logs/weekendOrchestrator.log"
        env = os.environ.copy()
        env["PYTHONPATH"] = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia"
        
        # Verificar si ya está en ejecución
        chk = subprocess.run(["pgrep", "-f", "weekendOrchestrator.py.*--run-now"], capture_output=True, text=True)
        if chk.returncode == 0 and chk.stdout.strip():
            return {
                "status": "warning",
                "message": "El Orquestador Maestro ya se encuentra en ejecución en segundo plano.",
                "running": True
            }

        f_out = open(log_file, "a", encoding="utf-8")
        proc = subprocess.Popen(
            [python_bin, script_path, "--run-now"],
            stdout=f_out,
            stderr=subprocess.STDOUT,
            env=env
        )
        return {
            "status": "success",
            "message": f"Pipeline del Orquestador Maestro iniciado exitosamente en segundo plano (PID: {proc.pid}).",
            "pid": proc.pid,
            "running": True
        }
    except Exception as e:
        logger.error(f"Error ejecutando Orquestador Maestro: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/system/actions/clear-logs")
def api_clear_system_logs():
    """
    Depura todas las bitácoras del sistema: dataSymbol, webhook, microRatio, microCart,
    Sentinel, backend, frontend y archivos rotados antiguos.
    Trunca de forma segura los archivos activos a 0 bytes y elimina históricos rotados.
    """
    try:
        import glob
        base_dir = "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia"
        log_dirs = [
            os.path.join(base_dir, "logs"),
            os.path.join(base_dir, "dataSymbol", "logs"),
            os.path.join(base_dir, "Sentinel", "logs"),
            base_dir
        ]
        
        cleared_files = 0
        freed_bytes = 0
        
        for d in log_dirs:
            if not os.path.exists(d):
                continue
            
            # 1. Truncar logs activos (*.log)
            for f in glob.glob(os.path.join(d, "*.log")):
                try:
                    if os.path.isfile(f):
                        sz = os.path.getsize(f)
                        if sz > 0:
                            freed_bytes += sz
                            with open(f, "w", encoding="utf-8") as fh:
                                fh.truncate(0)
                            cleared_files += 1
                except Exception as ef:
                    logger.warning(f"No se pudo truncar {f}: {ef}")
                    
            # 2. Eliminar logs rotados antiguos (*.log.*, *.log.202*)
            for f in glob.glob(os.path.join(d, "*.log.*")):
                try:
                    if os.path.isfile(f):
                        sz = os.path.getsize(f)
                        freed_bytes += sz
                        os.remove(f)
                        cleared_files += 1
                except Exception as ef:
                    logger.warning(f"No se pudo eliminar {f}: {ef}")

        freed_mb = freed_bytes / (1024 * 1024)
        msg = f"Depuración completada: {cleared_files} archivos procesados, {freed_mb:.1f} MB liberados."
        logger.info(f"🧹 [System Maintenance] {msg}")
        return {
            "status": "success",
            "message": msg,
            "cleared_files": cleared_files,
            "freed_mb": round(freed_mb, 2)
        }
    except Exception as e:
        logger.error(f"Error en depuración de logs: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


class UserRatioBreakevenUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    numerador: str = Field(..., description="Símbolo numerador (Par A)")
    denominador: str = Field(..., description="Símbolo denominador (Par B)")
    salirBreakeven: bool = Field(..., description="Indica si se sale en Break-Even")

@router.post("/user-ratios/update-breakeven")
def update_user_ratio_breakeven(payload: UserRatioBreakevenUpdate, db: Session = Depends(get_db)):
    """
    Permite modificar salirBreakeven en cualquier momento, incluso con posiciones abiertas.
    """
    try:
        query = db.query(UserRatio).filter(
            UserRatio.idUsuario == payload.idUsuario,
            UserRatio.numerador == payload.numerador,
            UserRatio.denominador == payload.denominador
        )
        if payload.idCuenta:
            query = query.filter(UserRatio.idCuenta == payload.idCuenta)
        ratio = query.first()
        if not ratio:
            raise HTTPException(status_code=404, detail="Ratio no encontrado")
        
        ratio.salirBreakeven = bool(payload.salirBreakeven)
        db.commit()
        db.refresh(ratio)
        logger.info(f"Break-Even actualizado para usuario {payload.idUsuario} (cuenta {payload.idCuenta}): {payload.numerador}/{payload.denominador} -> salirBreakeven={ratio.salirBreakeven}")
        return {"status": "success", "message": "Break-Even actualizado correctamente", "salirBreakeven": ratio.salirBreakeven}
    except Exception as e:
        db.rollback()
        logger.error(f"Error al actualizar salirBreakeven: {e}")
        raise HTTPException(status_code=500, detail=str(e))


class UserRatioTslUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    numerador: str = Field(..., description="Símbolo numerador (Par A)")
    denominador: str = Field(..., description="Símbolo denominador (Par B)")
    usarTSL: bool = Field(..., description="Indica si se usa Trailing Stop Loss")

@router.post("/user-ratios/update-tsl")
def updateUserRatioTsl(payload: UserRatioTslUpdate, db: Session = Depends(get_db)):
    """
    Permite modificar usarTSL en user_ratios en cualquier momento, incluso con posiciones abiertas.
    """
    try:
        query = db.query(UserRatio).filter(
            UserRatio.idUsuario == payload.idUsuario,
            UserRatio.numerador == payload.numerador,
            UserRatio.denominador == payload.denominador
        )
        if payload.idCuenta:
            query = query.filter(UserRatio.idCuenta == payload.idCuenta)
        ratio = query.first()
        if not ratio:
            raise HTTPException(status_code=404, detail="Ratio no encontrado")
        
        ratio.usarTSL = bool(payload.usarTSL)
        db.commit()
        db.refresh(ratio)
        logger.info(f"TSL actualizado para usuario {payload.idUsuario} (cuenta {payload.idCuenta}): {payload.numerador}/{payload.denominador} -> usarTSL={ratio.usarTSL}")
        return {"status": "success", "message": "TSL actualizado correctamente", "usarTSL": ratio.usarTSL}
    except Exception as e:
        db.rollback()
        logger.error(f"Error al actualizar TSL en ratio: {e}")
        raise HTTPException(status_code=500, detail=str(e))


class UserRatioVrUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    numerador: str = Field(..., description="Símbolo numerador (Par A)")
    denominador: str = Field(..., description="Símbolo denominador (Par B)")
    tipoCierre: str = Field(..., description="Régimen de salida: Sincrono, Reactivo o Tolerante")
    umbralDiferencia: Optional[float] = Field(0.20, description="Umbral de diferencia normalizada (para Tolerante)")

@router.post("/user-ratios/update-vr")
def update_user_ratio_vr(payload: UserRatioVrUpdate, db: Session = Depends(get_db)):
    """
    Permite modificar tipoCierre y umbralDiferencia (VR) en cualquier momento, incluso con posiciones abiertas.
    """
    try:
        query = db.query(UserRatio).filter(
            UserRatio.idUsuario == payload.idUsuario,
            UserRatio.numerador == payload.numerador,
            UserRatio.denominador == payload.denominador
        )
        if payload.idCuenta:
            query = query.filter(UserRatio.idCuenta == payload.idCuenta)
        ratio = query.first()
        if not ratio:
            raise HTTPException(status_code=404, detail="Ratio no encontrado")
        
        ratio.tipoCierre = payload.tipoCierre
        ratio.cierreDivergencia = bool(payload.tipoCierre in ["Reactivo", "Divergencia"])
        if payload.umbralDiferencia is not None:
            ratio.umbralDiferencia = payload.umbralDiferencia
        db.commit()
        db.refresh(ratio)
        logger.info(f"VR actualizado para usuario {payload.idUsuario} (cuenta {payload.idCuenta}): {numerador}/{denominador} -> tipoCierre={ratio.tipoCierre}, umbralDiferencia={ratio.umbralDiferencia}")
        return {
            "status": "success",
            "message": "Vector de Retorno (VR) actualizado correctamente",
            "tipoCierre": ratio.tipoCierre,
            "umbralDiferencia": float(ratio.umbralDiferencia) if ratio.umbralDiferencia is not None else 0.20
        }
    except Exception as e:
        db.rollback()
        logger.error(f"Error al actualizar VR: {e}")
        raise HTTPException(status_code=500, detail=str(e))


class UserRatioOperarUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    numerador: str = Field(..., description="Símbolo numerador (Par A)")
    denominador: str = Field(..., description="Símbolo denominador (Par B)")
    operar: bool = Field(..., description="Indica si se generan órdenes para este ratio")

@router.post("/user-ratios/update-operar")
def update_user_ratio_operar(payload: UserRatioOperarUpdate, db: Session = Depends(get_db)):
    """
    Modifica ÚNICAMENTE el campo operar (Generar Órdenes) en user_ratios.
    NO modifica ningún otro campo ni altera límites de calibración ni desviación estándar.
    """
    try:
        query = db.query(UserRatio).filter(
            UserRatio.idUsuario == payload.idUsuario,
            UserRatio.numerador == payload.numerador,
            UserRatio.denominador == payload.denominador
        )
        if payload.idCuenta:
            query = query.filter(UserRatio.idCuenta == payload.idCuenta)
        ratio = query.first()
        if not ratio:
            raise HTTPException(status_code=404, detail="Ratio no encontrado")

        ratio.operar = bool(payload.operar)
        if getattr(ratio, "estadoRecomendacion", None) == "NUEVA":
            ratio.estadoRecomendacion = "REVISADA"
        db.commit()
        db.refresh(ratio)
        logger.info(f"Generar Órdenes (operar) actualizado para usuario {payload.idUsuario} (cuenta {payload.idCuenta}): {ratio.numerador}/{ratio.denominador} -> operar={ratio.operar}, estadoRecomendacion={getattr(ratio, 'estadoRecomendacion', 'MANUAL')}")
        return {
            "status": "success",
            "message": "Generar Órdenes actualizado correctamente",
            "operar": ratio.operar,
            "estadoRecomendacion": getattr(ratio, "estadoRecomendacion", "MANUAL")
        }
    except Exception as e:
        db.rollback()
        logger.error(f"Error al actualizar operar: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ==============================================================================
# ENDPOINTS DE ESTRATEGIA CART (Canal Adaptativo de Ruido por Tendencia)
# ==============================================================================

class UserCartCreate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo / Par único a operar en CART")
    Temporalidad: Optional[str] = Field("1h", description="Temporalidad (ej. 1h, 1d)")
    periodo: Optional[Union[int, str]] = Field(180, description="Periodos de calibración")
    dias: Optional[int] = Field(None, description="Alias de periodo")
    EMARapida: Optional[int] = Field(2, description="Periodo RIDE / EMA Rápida")
    EMALenta: Optional[int] = Field(20, description="Ventana CAR / EMA Lenta")
    carWindow: Optional[int] = Field(20, description="Ventana de cálculo de ruido CAR")
    emaSugerida: Optional[int] = Field(None, description="Ventana EMA sugerida por el optimizador sabatino")
    carMultiplier: Optional[float] = Field(1.0, description="Multiplicador sigma del canal CAR")
    operar: Optional[bool] = Field(True, description="Indica si genera órdenes automáticas")
    tipoCierre: Optional[str] = Field("Tolerante", description="Régimen de salida")
    umbralDiferencia: Optional[float] = Field(0.20, description="Umbral de diferencia")
    salirBreakeven: Optional[bool] = Field(False, description="Indica salida en Break-Even")
    tipoEntrada: Optional[str] = Field("Selectiva", description="Tipo de entrada")
    accionCierre: Optional[str] = Field("Continua", description="Acción al cerrar: Continua o Para")
    filtroHorario: Optional[bool] = Field(True, description="Filtro de horario operativo")
    horaInicio: Optional[str] = Field("08:00", description="Hora inicio (ej. 08:00)")
    horaFin: Optional[str] = Field("16:00", description="Hora fin (ej. 16:00)")
    usarTSL: Optional[bool] = Field(True, description="Indica si se usa Trailing Stop Loss")
    esperarCierreVela: Optional[bool] = Field(False, description="Solo evaluar apertura/cierre CAR al cierre de vela de la temporalidad")
    startDate: Optional[str] = Field(None, description="Fecha de inicio opcional")


class UserCartDelete(BaseModel):
    id: Optional[int] = Field(None, description="ID primario del registro en userCART")
    idUsuario: Optional[int] = Field(None, description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: Optional[str] = Field(None, description="Símbolo a borrar de userCART")


class UserCartOperarUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userCART")
    operar: bool = Field(..., description="Indica si se generan órdenes para este par CART")


class UserSniperCreate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo del activo (ej. EUR/USD)")
    Temporalidad: Optional[str] = Field("15min", description="Temporalidad operativa")
    periodo: Optional[int] = Field(180, description="Días de historial")
    minConfidence: Optional[float] = Field(75.0, description="Umbral mínimo de confianza ML (%)")
    minRr: Optional[float] = Field(1.2, description="Risk-Reward mínimo adaptativo")
    maxRr: Optional[float] = Field(1.5, description="Risk-Reward máximo adaptativo")
    operar: Optional[bool] = Field(True, description="Indica si se generan órdenes para este par SNIPER")
    accionCierre: Optional[str] = Field("Continua", description="Acción al cerrar posición (Continua o Para)")
    tipoCierre: Optional[str] = Field("Estructural", description="Tipo de cierre de posición")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven al alcanzar 50% de recorrido")
    usarTSL: Optional[bool] = Field(False, description="Activa Trailing Stop Loss tras BreakEven")
    filtroHorario: Optional[bool] = Field(True, description="Filtra horario operativo")
    horaInicio: Optional[str] = Field("08:00", description="Hora de inicio de operaciones (CST)")
    horaFin: Optional[str] = Field("16:00", description="Hora fin de operaciones (CST)")
    horaInicio2: Optional[str] = Field(None, description="Segunda hora de inicio de operaciones (CST) opcional")
    horaFin2: Optional[str] = Field(None, description="Segunda hora fin de operaciones (CST) opcional")
    multiplicadorRiesgo: Optional[float] = Field(1.0, description="Multiplicador de riesgo financiero por operación")


class UserSniperDelete(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo a borrar de userSNIPER")
    id: Optional[int] = Field(None, description="ID del registro en userSNIPER opcional")


class UserSniperOperarUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userSNIPER")
    operar: bool = Field(..., description="Indica si se generan órdenes para este par SNIPER")


class UserBreakoutCreate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo del activo (ej. EUR/USD)")
    Temporalidad: Optional[str] = Field("5min", description="Temporalidad operativa de velas")
    periodo: Optional[int] = Field(180, description="Días de historial")
    sesion: Optional[str] = Field("NY", description="Sesión operativa: NY o LONDRES")
    horaInicio: Optional[str] = Field("08:30", description="Hora de apertura del rango (HH:MM)")
    duracionRangoMin: Optional[int] = Field(15, description="Duración en minutos de la formación del rango")
    horaFin: Optional[str] = Field("11:00", description="Hora límite después de la cual no se permiten nuevas entradas")
    minRr: Optional[float] = Field(1.0, description="Relación Riesgo:Beneficio mínima")
    maxRr: Optional[float] = Field(2.0, description="Relación Riesgo:Beneficio máxima")
    operar: Optional[bool] = Field(True, description="Indica si opera en automático")
    accionCierre: Optional[str] = Field("Continua", description="Acción al cerrar posición (Continua o Para)")
    tipoCierre: Optional[str] = Field("Estructural", description="Tipo de cierre de posición")
    modoEntrada: Optional[str] = Field("OB_RETEST", description="Modo de entrada: OB_RETEST (Sensei), RANGE_RETEST o DIRECTA")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven al avanzar hacia TP")
    usarTSL: Optional[bool] = Field(False, description="Activa Trailing Stop Loss tras BreakEven")
    usarEma200: Optional[bool] = Field(True, description="Filtro de tendencia macro EMA 200")
    usarImpulseMacd: Optional[bool] = Field(True, description="Filtro de confirmación Impulse MACD")
    cuerpoVelaMin: Optional[float] = Field(0.60, description="Filtro de calidad de vela (cuerpo >= 60%)")
    multiplicadorRiesgo: Optional[float] = Field(1.0, description="Multiplicador de riesgo financiero")


class UserBreakoutDelete(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo a borrar de userBREAKOUT")
    id: Optional[int] = Field(None, description="ID del registro en userBREAKOUT opcional")


class UserBreakoutOperarUpdate(BaseModel):
    id: Optional[int] = Field(None, description="ID del registro en userBREAKOUT opcional")
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userBREAKOUT")
    operar: bool = Field(..., description="Indica si se generan órdenes para este par BREAKOUT")


class UserBreakoutBeTslUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userBREAKOUT")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven")
    usarTSL: Optional[bool] = Field(False, description="Activa Trailing Stop Loss")


class UserSilverBulletCreate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo del activo")
    Temporalidad: Optional[str] = Field("5min", description="Temporalidad operativa (5min)")
    periodo: Optional[int] = Field(60, description="Días de historial")
    ventana: Optional[str] = Field("ALL", description="Ventana ICT: ALL, LONDON_OPEN, NY_OPENING, NY_AM, NY_PM")
    fvgMinPct: Optional[float] = Field(0.0001, description="Tamaño mínimo de FVG (% del precio)")
    minAdx: Optional[float] = Field(15.0, description="ADX mínimo requerido")
    minRr: Optional[float] = Field(1.5, description="Relación Riesgo:Beneficio mínima")
    maxRr: Optional[float] = Field(3.0, description="Relación Riesgo:Beneficio máxima")
    usarFiltroHtf: Optional[bool] = Field(False, description="Filtro tendencial HTF EMA200")
    operar: Optional[bool] = Field(False, description="Indica si opera en automático")
    accionCierre: Optional[str] = Field("Continua", description="Acción al cerrar posición")
    tipoCierre: Optional[str] = Field("Estructural", description="Tipo de cierre")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven al 50% hacia TP")
    usarTSL: Optional[bool] = Field(False, description="Trailing Stop Loss opcional")
    modoEntrada: Optional[str] = Field("SILVER_BULLET", description="SILVER_BULLET, IMBALANCE_SESION o AMBOS")
    multiplicadorRiesgo: Optional[float] = Field(1.0, description="Multiplicador de riesgo")


class UserSilverBulletDelete(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo a borrar de userSILVERBULLET")
    id: Optional[int] = Field(None, description="ID opcional del registro")


class UserSilverBulletOperarUpdate(BaseModel):
    id: Optional[int] = Field(None, description="ID opcional del registro")
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userSILVERBULLET")
    operar: bool = Field(..., description="Activa o pausa operación automática")


class UserSilverBulletBeTslUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userSILVERBULLET")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven")
    usarTSL: Optional[bool] = Field(False, description="Activa Trailing Stop Loss")


class UserQTrendCreate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo del activo")
    Temporalidad: Optional[str] = Field("15min", description="Temporalidad operativa (5min, 15min, 30min, 1h, 4h)")
    periodo: Optional[int] = Field(60, description="Días de historial")
    supertrendPeriod: Optional[int] = Field(10, description="Periodo ATR del canal SuperTrend")
    supertrendMultiplier: Optional[float] = Field(3.0, description="Multiplicador ATR de SuperTrend")
    qtrendFast: Optional[int] = Field(11, description="EMA rápida Q-Trend")
    qtrendSlow: Optional[int] = Field(26, description="EMA lenta Q-Trend")
    minRr: Optional[float] = Field(1.5, description="Relación Riesgo:Beneficio objetivo")
    maxCrossAge: Optional[int] = Field(3, description="Máximo de velas entre cruces de SuperTrend y Q-Trend")
    usarFiltroAtr: Optional[bool] = Field(True, description="Filtro anti-spike y anti-SL sobreextendido ATR")
    operar: Optional[bool] = Field(False, description="Indica si opera en automático")
    accionCierre: Optional[str] = Field("Continua", description="Acción al cerrar posición")
    tipoCierre: Optional[str] = Field("Estructural", description="Tipo de cierre")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven al 50% hacia TP")
    usarTSL: Optional[bool] = Field(False, description="Trailing Stop Loss siguiendo SuperTrend")
    multiplicadorRiesgo: Optional[float] = Field(1.0, description="Multiplicador de riesgo")


class UserQTrendDelete(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo a borrar de userQTREND")
    id: Optional[int] = Field(None, description="ID opcional del registro")


class UserQTrendOperarUpdate(BaseModel):
    id: Optional[int] = Field(None, description="ID opcional del registro")
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userQTREND")
    operar: bool = Field(..., description="Activa o pausa operación automática")


class UserQTrendBeTslUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userQTREND")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven")
    usarTSL: Optional[bool] = Field(False, description="Activa Trailing Stop Loss")


class UserIchimokuCreate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo del activo")
    Temporalidad: Optional[str] = Field("15min", description="Temporalidad operativa")
    periodo: Optional[int] = Field(60, description="Días de historial")
    tenkanPeriod: Optional[int] = Field(9, description="Periodo Tenkan-sen")
    kijunPeriod: Optional[int] = Field(26, description="Periodo Kijun-sen")
    senkouPeriod: Optional[int] = Field(52, description="Periodo Senkou Span B")
    displacement: Optional[int] = Field(26, description="Desplazamiento Kumo")
    minRr: Optional[float] = Field(1.5, description="Relación Riesgo:Beneficio mínima")
    usarFiltroHtf: Optional[bool] = Field(True, description="Filtro Doble Kumo HTF")
    usarFiltroBb: Optional[bool] = Field(False, description="Filtro Expansión Bollinger")
    operar: Optional[bool] = Field(False, description="Indica si opera en automático")
    accionCierre: Optional[str] = Field("Continua", description="Acción al cerrar posición")
    tipoCierre: Optional[str] = Field("Estructural", description="Tipo de cierre")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven al 50% hacia TP")
    usarTSL: Optional[bool] = Field(False, description="Trailing Stop Loss sobre Kijun-sen")
    multiplicadorRiesgo: Optional[float] = Field(1.0, description="Multiplicador de riesgo")


class UserIchimokuDelete(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo a borrar de userICHIMOKU")
    id: Optional[int] = Field(None, description="ID opcional del registro")


class UserIchimokuOperarUpdate(BaseModel):
    id: Optional[int] = Field(None, description="ID opcional del registro")
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userICHIMOKU")
    operar: bool = Field(..., description="Activa o pausa operación automática")


class UserIchimokuBeTslUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo en userICHIMOKU")
    usarBreakEven: Optional[bool] = Field(True, description="Mueve a BreakEven")
    usarTSL: Optional[bool] = Field(False, description="Activa Trailing Stop Loss")


@router.get("/user-cart/buscar")
def findUserCart(
    idUsuario: Optional[int] = None,
    symbol: str = "",
    idCuenta: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Busca la configuración de un par guardado en userCART por cuenta/usuario y symbol.
    """
    symbol = unquote(unquote(str(symbol or ""))).strip()
    query = db.query(UserCart).filter(
        UserCart.symbol == symbol
    )
    if idCuenta:
        query = query.filter(UserCart.idCuenta == idCuenta)
    elif idUsuario:
        query = query.filter(UserCart.idUsuario == idUsuario)

    item = query.order_by(UserCart.id.desc()).first()
    if not item:
        return {"found": False, "hasOpenTrades": False}

    has_open_trades = False
    open_count = 0
    if item.idCuenta:
        cnt = db.execute(text("""
            SELECT COUNT(*) FROM trades
            WHERE idCuenta = :idc
              AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
              AND (symbol = :sym OR setup = :sym)
              AND status = 'OPEN'
        """), {"idc": item.idCuenta, "sym": item.symbol}).scalar()
        if cnt and cnt > 0:
            has_open_trades = True
            open_count = int(cnt)

    return {
        "found": True,
        "id": item.id,
        "idUsuario": item.idUsuario,
        "idCuenta": item.idCuenta,
        "symbol": item.symbol,
        "Temporalidad": item.Temporalidad or "1h",
        "temporalidad": item.Temporalidad or "1h",
        "periodo": item.periodo or 180,
        "dias": item.periodo or 180,
        "EMARapida": item.EMARapida if item.EMARapida is not None else 2,
        "EMALenta": item.EMALenta if item.EMALenta is not None else 20,
        "carWindow": item.carWindow if item.carWindow is not None else 20,
        "emaSugerida": item.emaSugerida if hasattr(item, "emaSugerida") and item.emaSugerida is not None else (item.carWindow if item.carWindow is not None else 20),
        "carMultiplier": float(item.carMultiplier if item.carMultiplier is not None else 1.0),
        "operar": bool(item.operar),
        "tipoCierre": item.tipoCierre or "Tolerante",
        "umbralDiferencia": float(item.umbralDiferencia or 0.2),
        "salirBreakeven": bool(item.salirBreakeven),
        "tipoEntrada": item.tipoEntrada or "Selectiva",
        "accionCierre": item.accionCierre or "Continua",
        "filtroHorario": bool(item.filtroHorario) if hasattr(item, "filtroHorario") and item.filtroHorario is not None else True,
        "horaInicio": str(item.horaInicio or "08:00") if hasattr(item, "horaInicio") and item.horaInicio else "08:00",
        "horaFin": str(item.horaFin or "16:00") if hasattr(item, "horaFin") and item.horaFin else "16:00",
        "usarTSL": bool(item.usarTSL) if hasattr(item, "usarTSL") and item.usarTSL is not None else True,
        "esperarCierreVela": bool(item.esperarCierreVela) if hasattr(item, "esperarCierreVela") and item.esperarCierreVela is not None else False,
        "origen": getattr(item, "origen", "MANUAL") or "MANUAL",
        "estadoRecomendacion": getattr(item, "estadoRecomendacion", "MANUAL") or "MANUAL",
        "fechaRecomendacion": item.fechaRecomendacion.strftime("%Y-%m-%d %H:%M:%S") if getattr(item, "fechaRecomendacion", None) else None,
        "createdAt": item.createdAt,
        "hasOpenTrades": has_open_trades,
        "openTradesCount": open_count
    }


@router.get("/user-cart/{idUsuario}")
def getUserCartList(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Obtiene todos los pares CART guardados en userCART para la cuenta o usuario.
    """
    if idCuenta:
        query = db.query(UserCart).filter(
            UserCart.idCuenta == idCuenta,
            (UserCart.borrado == False) | (UserCart.borrado == None)
        )
    else:
        query = db.query(UserCart).filter(
            UserCart.idUsuario == idUsuario,
            (UserCart.borrado == False) | (UserCart.borrado == None)
        )
    items = query.order_by(UserCart.symbol.asc()).all()

    results = []
    start_week_str = get_current_week_start_str()
    acc_ids = list({int(r.idCuenta or idCuenta) for r in items if (r.idCuenta or idCuenta)})
    stats_map: Dict[tuple, Dict[str, Any]] = {}
    if acc_ids:
        t_rows = db.execute(text(f"""
            SELECT idCuenta, symbol, status, pnl, margin_used
            FROM trades
            WHERE idCuenta IN ({','.join(str(x) for x in acc_ids)})
              AND (UPPER(strategy) LIKE '%RIDER%' OR UPPER(strategy) LIKE '%CART%')
              AND (status = 'OPEN' OR COALESCE(closeTime, openTime, candleTime) >= :ws)
        """), {"ws": start_week_str}).mappings().fetchall()
        for tr in t_rows:
            k = (int(tr["idCuenta"]), str(tr["symbol"] or "").replace("/", "").upper())
            st = stats_map.setdefault(k, {"open": 0, "closed": 0, "wins": 0, "g_win": 0.0, "g_loss": 0.0, "pnl": 0.0, "open_pnl": 0.0, "margin": 0.0})
            p_val = float(tr["pnl"] or 0.0)
            if str(tr["status"] or "").upper() == "OPEN":
                st["open"] += 1
                st["open_pnl"] += p_val
            else:
                st["closed"] += 1
                st["pnl"] += p_val
                if p_val > 0:
                    st["wins"] += 1
                    st["g_win"] += p_val
                elif p_val < 0:
                    st["g_loss"] += abs(p_val)
            st["margin"] += float(tr["margin_used"] or 0.0)

    for r in items:
        target_account = int(r.idCuenta or idCuenta or 0)
        k = (target_account, str(r.symbol or "").replace("/", "").upper())
        st = stats_map.get(k)
        if st and st["open"] > 0:
            # Para pares con posiciones abiertas, calcular PnL flotante en vivo idéntico a la tabla de Hechos
            try:
                m_data = _get_real_trades_movimientos_data(r.symbol, r.symbol, idCuenta=target_account, strategy="RIDER", startDate=start_week_str, weeklyMode=True)
                s_data = m_data.get("summary", {})
                pnl_pct = float(s_data.get("plaPct", 0.0) or 0.0)
                net_profit = float(s_data.get("totalWeekPnl", s_data.get("netProfit", 0.0)) or 0.0)
                total_week_margin = float(s_data.get("totalWeekMargin", 0.0) or 0.0)
                closed_cnt = int(s_data.get("closedTrades", 0) or 0)
                open_cnt = int(s_data.get("openTrades", 0) or 0)
                win_cnt = int(s_data.get("winningTrades", 0) or 0)
                win_rate = float(s_data.get("wrUsd", s_data.get("winRate", 0.0)) or 0.0)
                open_pnl = float(s_data.get("openPnl", 0.0) or 0.0)
                has_open = (open_cnt > 0)
            except Exception:
                closed_cnt = st["closed"]
                open_cnt = st["open"]
                win_cnt = st["wins"]
                net_profit = round(st["pnl"] + st["open_pnl"], 2)
                total_week_margin = round(st["margin"], 2)
                pnl_pct = round((net_profit / total_week_margin * 100.0), 2) if total_week_margin > 0 else 0.0
                _gw, _gl = st.get("g_win", 0.0), st.get("g_loss", 0.0)
                win_rate = round((_gw / (_gw + _gl) * 100.0), 1) if (_gw + _gl) > 0 else 0.0
                open_pnl = round(st["open_pnl"], 2)
                has_open = (open_cnt > 0)
        elif st:
            closed_cnt = st["closed"]
            open_cnt = st["open"]
            win_cnt = st["wins"]
            net_profit = round(st["pnl"] + st["open_pnl"], 2)
            total_week_margin = round(st["margin"], 2)
            pnl_pct = round((net_profit / total_week_margin * 100.0), 2) if total_week_margin > 0 else 0.0
            _gw, _gl = st.get("g_win", 0.0), st.get("g_loss", 0.0)
            win_rate = round((_gw / (_gw + _gl) * 100.0), 1) if (_gw + _gl) > 0 else 0.0
            open_pnl = round(st["open_pnl"], 2)
            has_open = (open_cnt > 0)
        else:
            pnl_pct = 0.0
            net_profit = 0.0
            total_week_margin = 0.0
            closed_cnt = 0
            open_cnt = 0
            win_cnt = 0
            win_rate = 0.0
            open_pnl = 0.0
            has_open = False

        results.append({
            "id": r.id,
            "idUsuario": r.idUsuario,
            "idCuenta": r.idCuenta,
            "symbol": r.symbol,
            "numerador": r.symbol,
            "denominador": "",
            "Temporalidad": r.Temporalidad or "1h",
            "temporalidad": r.Temporalidad or "1h",
            "periodo": r.periodo or 180,
            "dias": r.periodo or 180,
            "EMARapida": r.EMARapida if r.EMARapida is not None else 2,
            "EMALenta": r.EMALenta if r.EMALenta is not None else 20,
            "carWindow": r.carWindow if r.carWindow is not None else 20,
            "emaSugerida": r.emaSugerida if hasattr(r, "emaSugerida") and r.emaSugerida is not None else (r.carWindow if r.carWindow is not None else 20),
            "carMultiplier": float(r.carMultiplier if r.carMultiplier is not None else 1.0),
            "operar": bool(r.operar),
            "tipoCierre": r.tipoCierre or "Tolerante",
            "umbralDiferencia": float(r.umbralDiferencia or 0.2),
            "salirBreakeven": bool(r.salirBreakeven),
            "tipoEntrada": r.tipoEntrada or "Selectiva",
            "accionCierre": r.accionCierre or "Continua",
            "filtroHorario": bool(r.filtroHorario) if hasattr(r, "filtroHorario") and r.filtroHorario is not None else True,
            "horaInicio": str(r.horaInicio or "08:00") if hasattr(r, "horaInicio") and r.horaInicio else "08:00",
            "horaFin": str(r.horaFin or "16:00") if hasattr(r, "horaFin") and r.horaFin else "16:00",
            "usarTSL": bool(r.usarTSL) if hasattr(r, "usarTSL") and r.usarTSL is not None else True,
            "esperarCierreVela": bool(r.esperarCierreVela) if hasattr(r, "esperarCierreVela") and r.esperarCierreVela is not None else False,
            "origen": getattr(r, "origen", "MANUAL") or "MANUAL",
            "estadoRecomendacion": getattr(r, "estadoRecomendacion", "MANUAL") or "MANUAL",
            "fechaRecomendacion": r.fechaRecomendacion.strftime("%Y-%m-%d %H:%M:%S") if hasattr(getattr(r, "fechaRecomendacion", None), "strftime") else (str(r.fechaRecomendacion) if getattr(r, "fechaRecomendacion", None) else None),
            "createdAt": r.createdAt.strftime("%Y-%m-%d %H:%M:%S") if hasattr(getattr(r, "createdAt", None), "strftime") else (str(r.createdAt) if getattr(r, "createdAt", None) else None),
            "fixedMin": float(r.fixedMin) if getattr(r, "fixedMin", None) is not None else None,
            "fixedMax": float(r.fixedMax) if getattr(r, "fixedMax", None) is not None else None,
            "hasOpenTrades": has_open,
            "pnlPct": pnl_pct,
            "plaPct": pnl_pct,
            "totalWeekMargin": total_week_margin,
            "netProfit": net_profit,
            "openPnl": open_pnl,
            "closedTrades": closed_cnt,
            "openTrades": open_cnt,
            "winningTrades": win_cnt,
            "winRate": win_rate
        })
    return annotate_strategy_list_compatibility(db, "RIDER", results)


@router.post("/user-cart/guardar")
def saveUserCart(payload: UserCartCreate, db: Session = Depends(get_db)):
    _invalidate_analysis_cache("CART")
    """
    Guarda o actualiza (UPSERT) en userCART la configuración de un par para la estrategia CART.
    """
    try:
        payload.symbol = unquote(unquote(str(payload.symbol or ""))).strip()
        cuentaId = payload.idCuenta
        if not cuentaId:
            uc = db.query(UsuarioCuenta).filter(
                UsuarioCuenta.idUsuario == payload.idUsuario,
                UsuarioCuenta.activo == True
            ).order_by(UsuarioCuenta.idUsuarioCuenta.asc()).first()
            cuentaId = uc.idCuenta if uc else 1

        cnt = db.execute(text("""
            SELECT COUNT(*) FROM trades
            WHERE idCuenta = :idc
              AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
              AND (symbol = :sym OR setup = :sym)
              AND status = 'OPEN'
        """), {"idc": cuentaId, "sym": payload.symbol}).scalar()
        if cnt and cnt > 0:
            return JSONResponse(
                status_code=400,
                content={
                    "status": "error",
                    "message": f"No se puede modificar {payload.symbol} en CART porque tiene posiciones abiertas en la cuenta."
                }
            )

        # Buscar si ya existe por el par en la cuenta (incluso si estaba marcado como borrado)
        query = db.query(UserCart).filter(
            UserCart.idCuenta == cuentaId,
            UserCart.symbol == payload.symbol
        )
        existing = query.order_by(UserCart.id.desc()).first()

        temporalidad_val = payload.Temporalidad or "1h"
        periodo_val = int(payload.periodo) if isinstance(payload.periodo, int) else (int(payload.dias) if payload.dias else 180)
        ema_rapida = payload.EMARapida if payload.EMARapida is not None else 2
        ema_lenta = payload.EMALenta if payload.EMALenta is not None else 20
        car_win = payload.carWindow if payload.carWindow is not None else 20
        car_mult = float(payload.carMultiplier) if payload.carMultiplier is not None else 1.0
        operar_val = bool(payload.operar) if payload.operar is not None else False
        tipo_cierre = str(payload.tipoCierre or "Tolerante").strip()
        umbral_dif = float(payload.umbralDiferencia) if payload.umbralDiferencia is not None else 0.2
        salir_be = bool(payload.salirBreakeven) if payload.salirBreakeven is not None else False
        tipo_entrada = str(payload.tipoEntrada or "Selectiva")
        accion_cierre = str(payload.accionCierre or "Continua")
        filtro_horario = bool(payload.filtroHorario) if payload.filtroHorario is not None else True
        hora_inicio = str(payload.horaInicio or "08:00")
        hora_fin = str(payload.horaFin or "16:00")
        usar_tsl = bool(payload.usarTSL) if payload.usarTSL is not None else True
        esperar_cierre_vela = bool(payload.esperarCierreVela) if payload.esperarCierreVela is not None else False
        ema_sugerida = int(payload.emaSugerida) if payload.emaSugerida is not None else None

        if existing:
            existing.idUsuario = payload.idUsuario
            existing.Temporalidad = temporalidad_val
            existing.periodo = periodo_val
            existing.EMARapida = ema_rapida
            existing.EMALenta = ema_lenta
            existing.carWindow = car_win
            if ema_sugerida is not None:
                existing.emaSugerida = ema_sugerida
            existing.carMultiplier = car_mult
            existing.operar = operar_val
            existing.tipoCierre = tipo_cierre
            existing.umbralDiferencia = umbral_dif
            existing.salirBreakeven = salir_be
            existing.tipoEntrada = tipo_entrada
            existing.accionCierre = accion_cierre
            existing.filtroHorario = filtro_horario
            existing.horaInicio = hora_inicio
            existing.horaFin = hora_fin
            existing.usarTSL = usar_tsl
            existing.esperarCierreVela = esperar_cierre_vela
            existing.borrado = False
            db.commit()
            db.refresh(existing)
            return {"status": "success", "message": "Configuración CART actualizada exitosamente", "id": existing.id, "idCuenta": cuentaId, "action": "updated"}
        else:
            nuevo = UserCart(
                idUsuario=payload.idUsuario,
                idCuenta=cuentaId,
                symbol=payload.symbol,
                Temporalidad=temporalidad_val,
                periodo=periodo_val,
                EMARapida=ema_rapida,
                EMALenta=ema_lenta,
                carWindow=car_win,
                emaSugerida=ema_sugerida if ema_sugerida is not None else car_win,
                carMultiplier=car_mult,
                operar=operar_val,
                tipoCierre=tipo_cierre,
                umbralDiferencia=umbral_dif,
                salirBreakeven=salir_be,
                tipoEntrada=tipo_entrada,
                accionCierre=accion_cierre,
                filtroHorario=filtro_horario,
                horaInicio=hora_inicio,
                horaFin=hora_fin,
                usarTSL=usar_tsl,
                esperarCierreVela=esperar_cierre_vela,
                borrado=False,
                createdAt=datetime.now().replace(microsecond=0)
            )
            db.add(nuevo)
            db.commit()
            db.refresh(nuevo)
            return {"status": "success", "message": "Configuración CART guardada exitosamente", "id": nuevo.id, "idCuenta": cuentaId, "action": "created"}
    except Exception as e:
        db.rollback()
        logger.error(f"Error al guardar userCART: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-cart/borrar")
def deleteUserCart(payload: UserCartDelete, db: Session = Depends(get_db)):
    """
    Elimina lógica o físicamente un par de userCART.
    """
    try:
        item = None
        if payload.id:
            item = db.query(UserCart).filter(UserCart.id == payload.id).first()

        if not item and payload.symbol:
            sym = unquote(payload.symbol).strip()
            query = db.query(UserCart).filter(
                (UserCart.symbol == sym) | (UserCart.symbol == payload.symbol)
            )
            if payload.idCuenta:
                query = query.filter(UserCart.idCuenta == payload.idCuenta)
            elif payload.idUsuario:
                query = query.filter(UserCart.idUsuario == payload.idUsuario)
            item = query.first()

        if not item:
            raise HTTPException(status_code=404, detail="No se encontró el par en userCART.")

        targetAccount = item.idCuenta or payload.idCuenta
        if targetAccount:
            open_cnt = db.execute(text("""
                SELECT COUNT(*) FROM trades
                WHERE idCuenta = :idc
                  AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
                  AND (symbol = :sym OR setup = :sym)
                  AND status = 'OPEN'
            """), {"idc": targetAccount, "sym": payload.symbol}).scalar()
            if open_cnt and open_cnt > 0:
                raise HTTPException(status_code=400, detail=f"No se puede borrar {payload.symbol} porque tiene {open_cnt} posición(es) abierta(s).")

            total_trades = db.execute(text("""
                SELECT COUNT(*) FROM trades
                WHERE idCuenta = :idc
                  AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
                  AND (symbol = :sym OR setup = :sym)
            """), {"idc": targetAccount, "sym": payload.symbol}).scalar() or 0
        else:
            total_trades = 0

        if total_trades > 0:
            item.borrado = True
            item.operar = False
            db.commit()
            return {"status": "success", "action": "logical_delete", "message": f"Par CART {payload.symbol} archivado lógicamente."}
        else:
            db.delete(item)
            db.commit()
            return {"status": "success", "action": "physical_delete", "message": f"Par CART {payload.symbol} eliminado de la base de datos."}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-cart/update-operar")
def updateUserCartOperar(payload: UserCartOperarUpdate, db: Session = Depends(get_db)):
    """
    Actualiza el campo operar en userCART.
    """
    try:
        query = db.query(UserCart).filter(
            UserCart.idUsuario == payload.idUsuario,
            UserCart.symbol == payload.symbol
        )
        if payload.idCuenta:
            query = query.filter(UserCart.idCuenta == payload.idCuenta)
        item = query.first()
        if not item:
            raise HTTPException(status_code=404, detail="Par CART no encontrado")
        item.operar = bool(payload.operar)
        if getattr(item, "estadoRecomendacion", None) == "NUEVA":
            item.estadoRecomendacion = "REVISADA"
        db.commit()
        db.refresh(item)
        return {
            "status": "success",
            "message": "Generar Órdenes CART actualizado",
            "operar": item.operar,
            "estadoRecomendacion": getattr(item, "estadoRecomendacion", "MANUAL")
        }
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


class UserCartBeTslUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo del par CART")
    salirBreakeven: Optional[bool] = Field(None, description="Indica si sale en Break-Even")
    usarTSL: Optional[bool] = Field(None, description="Indica si usa Trailing Stop Loss")
    esperarCierreVela: Optional[bool] = Field(None, description="Solo evaluar apertura/cierre CAR al cierre de vela")

@router.post("/user-cart/update-be-tsl")
def updateUserCartBeTsl(payload: UserCartBeTslUpdate, db: Session = Depends(get_db)):
    """
    Permite modificar salirBreakeven y/o usarTSL en userCART en cualquier momento, incluso con posiciones abiertas.
    """
    try:
        query = db.query(UserCart).filter(
            UserCart.idUsuario == payload.idUsuario,
            UserCart.symbol == payload.symbol
        )
        if payload.idCuenta:
            query = query.filter(UserCart.idCuenta == payload.idCuenta)
        item = query.first()
        if not item:
            raise HTTPException(status_code=404, detail="Par CART no encontrado")
        
        if payload.salirBreakeven is not None:
            item.salirBreakeven = bool(payload.salirBreakeven)
        if payload.usarTSL is not None:
            item.usarTSL = bool(payload.usarTSL)
        if payload.esperarCierreVela is not None:
            item.esperarCierreVela = bool(payload.esperarCierreVela)
            
        db.commit()
        db.refresh(item)
        logger.info(f"BE/TSL CART actualizado para usuario {payload.idUsuario} (cuenta {payload.idCuenta}): {payload.symbol} -> salirBreakeven={item.salirBreakeven}, usarTSL={item.usarTSL}")
        return {
            "status": "success",
            "message": "BE/TSL CART actualizado correctamente",
            "salirBreakeven": bool(item.salirBreakeven),
            "usarTSL": bool(item.usarTSL),
            "esperarCierreVela": bool(getattr(item, "esperarCierreVela", False) or False)
        }
    except Exception as e:
        db.rollback()
        logger.error(f"Error al actualizar BE/TSL CART: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/trades/active-summary-cart/{idCuenta}")
def getActiveCartTradesSummary(idCuenta: int, db: Session = Depends(get_db)):
    """
    Obtiene las posiciones activas en trades para la estrategia RIDER en la cuenta.
    """
    sql = text("""
        SELECT idTrade, idCuenta, strategy, setup, symbol, direction,
               openTime, size, entryPrice, margin_used, pnl, intervalo, candleTime, status, ticketId
        FROM trades
        WHERE idCuenta = :idc
          AND status = 'OPEN'
          AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
        ORDER BY symbol, openTime ASC, idTrade ASC
    """)
    rows = db.execute(sql, {"idc": idCuenta}).fetchall()
    if not rows:
        return []

    excent_positions = get_excent_positions_map(idCuenta, db)

    by_symbol = {}
    for r in rows:
        sym = r.symbol or r.setup or "CART"
        by_symbol.setdefault(sym, []).append(r)

    results = []
    for sym, t_list in by_symbol.items():
        clean = sym.replace("/", "").upper()
        live_price = get_broker_live_price(sym, idCuenta=idCuenta, db=db)
        row_s = db.execute(text("SELECT quote_currency, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
        pip_size = float(row_s[1]) if row_s and row_s[1] is not None and float(row_s[1]) > 0 else (0.01 if "JPY" in sym else 0.0001)
        if live_price is None:
            row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
            cur_px = float(row_c[0]) if row_c and row_c[0] else float(t_list[-1].entryPrice or 1.0)
        else:
            cur_px = float(live_price)

        tot_margin = 0.0
        tot_pnl = 0.0
        tot_size = 0.0
        w_entry = 0.0
        open_dates = []
        dir_str = ""
        trade_items = []
        last_px = None
        for t in t_list:
            sz = float(t.size or 0.0)
            ep = float(t.entryPrice or 0.0)
            mg = float(t.margin_used or 0.0)
            d_str = str(t.direction or "LARGO").upper()
            dir_str = d_str

            ticket = str(getattr(t, "ticketId", "") or "").strip()
            ex_pos = excent_positions.get(ticket) if (excent_positions and ticket) else None

            if ex_pos:
                cur_px = float(ex_pos["currentPrice"]) if ex_pos.get("currentPrice") else float(ep or 1.0)
                item_pnl = round(float(ex_pos.get("netProfit", 0.0)), 2)
                if ex_pos.get("marginRequired") is not None and ex_pos["marginRequired"] > 0:
                    mg = float(ex_pos["marginRequired"])
            else:
                live_px_dir = get_broker_live_price(sym, idCuenta=idCuenta, db=db, direction=d_str)
                if live_px_dir is not None:
                    cur_px = float(live_px_dir)
                else:
                    row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
                    cur_px = float(row_c[0]) if row_c and row_c[0] else float(ep or 1.0)

                item_pnl, pips, _, _ = calculate_unrealized_pnl(
                    symbol=sym,
                    direction=d_str,
                    entry_price=ep,
                    current_price=cur_px,
                    size=sz,
                    pip_size=pip_size
                )
            tot_pnl += item_pnl
            dt_val = t.openTime or t.candleTime
            if dt_val:
                open_dates.append(dt_val.strftime("%Y-%m-%d %H:%M"))
            trade_items.append({
                "idTrade": t.idTrade,
                "symbol": sym,
                "direction": d_str,
                "size": sz,
                "entryPrice": ep,
                "currentPrice": cur_px,
                "margin": mg,
                "pnl": round(item_pnl, 2),
                "openTime": dt_val.strftime("%Y-%m-%d %H:%M") if dt_val else "",
                "status": str(t.status or "OPEN")
            })

        avg_entry = (w_entry / tot_size) if tot_size > 0 else (last_px or 1.0)
        notional_val = avg_entry * tot_size
        ret_pct = (tot_pnl / notional_val * 100.0) if notional_val > 0 else 0.0
        cur_px = last_px or 1.0
        results.append({
            "setup": sym,
            "pairA": sym,
            "pairB": "",
            "totalOpenTrades": len(t_list),
            "totalPnl": round(tot_pnl, 2),
            "totalMargin": round(tot_margin, 2),
            "returnPct": round(ret_pct, 2),
            "avgEntryPriceA": round(avg_entry, 5),
            "currentPriceA": round(cur_px, 5),
            "sizeA": round(tot_size, 2),
            "marginA": round(tot_margin, 2),
            "pnlA": round(tot_pnl, 2),
            "dirA": dir_str,
            "firstEntryDate": open_dates[0] if open_dates else "",
            "lastEntryDate": open_dates[-1] if open_dates else "",
            "trades": trade_items
        })
    return results


@router.post("/trades/close-cart/{idCuenta}")
async def manual_close_cart(
    idCuenta: int,
    raw_req: Request,
    db: Session = Depends(get_db)
):
    """
    Cierra manualmente una posición RIDER desde la interfaz gráfica.
    Envía orden de cierre al Webhook hacia FOREX.com y actualiza trades y userCART.
    """
    body = {}
    try:
        body = await raw_req.json()
    except Exception:
        pass
    symbol = body.get("symbol")
    targetOperar = int(body.get("operar", 0))

    if not symbol:
        raise HTTPException(status_code=400, detail="Symbol is required")

    from backend.services.microCart import sendCartWebhookOrder, calculate_unrealized_pnl

    openTrades = db.execute(text("""
        SELECT idTrade, symbol, direction, size, entryPrice, margin_used, ticketId
        FROM trades
        WHERE idCuenta = :idc
          AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()

    if not openTrades:
        raise HTTPException(status_code=404, detail="No active trades found for this symbol")

    cleanSym = symbol.replace("/", "").upper()
    rowSym = db.execute(text("SELECT pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
    pipSz = float(rowSym[0]) if rowSym and rowSym[0] else (0.01 if "JPY" in symbol else 0.0001)

    px = None
    rowPx = db.execute(text("SELECT closePrice FROM stockprices WHERE symbol = :sym ORDER BY priceDate DESC LIMIT 1"), {"sym": symbol}).fetchone()
    if rowPx and rowPx[0]:
        px = float(rowPx[0])

    db.commit()  # Liberar cualquier lock en MySQL antes de llamadas al Webhook

    for idxTr, tr in enumerate(openTrades):
        if idxTr > 0:
            time.sleep(2.0)  # Pausa anti-429 entre cierres consecutivos
        tId = str(tr["ticketId"] or "") if "ticketId" in tr and tr["ticketId"] else ""
        idt = int(tr["idTrade"])
        epx = float(tr["entryPrice"] or (px or 1.0))
        curPx = px or epx
        closeReason = f"Cierre manual RIDER desde Dashboard ({symbol})"

        whRes = sendCartWebhookOrder(
            dbSession=db,
            idCuenta=idCuenta,
            symbol=symbol,
            action="close",
            size=float(tr["size"] or 1000.0),
            price=curPx,
            ticketId=tId,
            idTrade=idt,
            comment=closeReason
        )
        fillPx = float(whRes.get("fill_price") or curPx) if whRes.get("success") else curPx
        pnlVal, _, _, _ = calculate_unrealized_pnl(
            symbol=symbol,
            direction=str(tr["direction"] or "CORTO").upper(),
            entry_price=epx,
            current_price=fillPx,
            size=float(tr["size"] or 1000.0),
            pip_size=pipSz
        )
        db.execute(text("""
            UPDATE trades
            SET status = 'CLOSED',
                exitPrice = :epx,
                pnl = :pnl,
                closeTime = NOW()
            WHERE idTrade = :idt
        """), {"epx": fillPx, "pnl": round(pnlVal, 2), "idt": idt})

        db.execute(text("""
            UPDATE cuenta
            SET Capital = Capital + :pnl
            WHERE idCuenta = :idc
        """), {"pnl": round(pnlVal, 2), "idc": idCuenta})
        db.commit()  # Commit inmediato tras cada trade

    db.execute(text("UPDATE userCART SET operar = :op WHERE idCuenta = :idc AND (symbol = :sym)"), {"op": targetOperar, "idc": idCuenta, "sym": symbol})
    db.commit()
    return {"status": "success", "message": f"Posiciones RIDER para {symbol} cerradas exitosamente"}


def compute_optimal_cart_hours(symbol: str, trades: List[Dict[str, Any]], df: Optional[pd.DataFrame] = None) -> Dict[str, Any]:
    """
    Delega al algoritmo canónico en backend.services.microCart.computeOptimalCartHours
    (soporta ventanas nocturnas que cruzan medianoche y excluye filas subtotal).
    """
    from backend.services.microCart import computeOptimalCartHours
    return computeOptimalCartHours(symbol, trades, df)


@router.get("/cart/analysis/{symbol:path}")
async def getCartAnalysis(
    symbol: str,
    timeframe: str = "1h",
    days: int = 180,
    smaPeriod: int = 2,
    carWindow: int = 20,
    carMultiplier: float = 1.0,
    start_date: str = "",
    end_date: str = "",
    idCuenta: Optional[int] = None,
    initialCapital: float = 1000.0,
    allocationPct: float = 1.0,
    usarTSL: bool = True,
    salirBreakeven: bool = False,
    filtroHorario: bool = False,
    horaInicio: str = "",
    horaFin: str = "",
    esperarCierreVela: bool = False,
    live_only: bool = False,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """
    Obtiene el historial de precios reales (sin normalización) para un único par en CART,
    junto con su Canal Adaptativo de Ruido (CAR: EMA 20 ± 1.5σ) y su BackTest de 4 meses.
    Usa caché en memoria (60s) para el backtest pesado e inyecta siempre el tick en vivo de MT5.
    """
    try:
        from backend.services.microCart import runCartBacktest, evaluateCartSignals, fetchCartPriceHistory
        import pymysql

        symbol = unquote(unquote(str(symbol or ""))).strip()
        tf_lower = str(timeframe or "1h").lower().strip()
        is_intraday = tf_lower in ["1min", "1m", "5min", "5m", "15min", "15m", "30min", "30m", "1h", "4h", "1d", "d"]

        h_ini_clean = unquote(unquote(str(horaInicio or ""))).strip()
        h_fin_clean = unquote(unquote(str(horaFin or ""))).strip()
        cache_key = (
            "CART", symbol.upper(), tf_lower, int(days or 180),
            int(smaPeriod or 2), int(carWindow or 20), round(float(carMultiplier or 1.0), 3),
            str(start_date or ""), str(end_date or ""), idCuenta, bool(usarTSL), bool(salirBreakeven),
            bool(filtroHorario), h_ini_clean, h_fin_clean, bool(esperarCierreVela)
        )
        now_ts = time.time()
        cached_entry = _analysis_cache.get(cache_key)
        if cached_entry and (now_ts - cached_entry[0] < 60.0):
            base = cached_entry[1]
            live_hist = list(base["calibHistory"])
            _patch_last_candle_with_live_tick(live_hist, symbol)
            return {
                "status": "success",
                "symbol": symbol,
                "timeframe": timeframe,
                "days": days,
                "smaPeriod": smaPeriod,
                "carWindow": carWindow,
                "carMultiplier": carMultiplier,
                "initialCapital": base["initialCapital"],
                "allocationPct": base["allocationPct"],
                "minMarginIndicator": base["minMarginIndicator"],
                "calibHistory": live_hist,
                "backtest": None if live_only else base["backtest"],
                "optimalStartHour": base["optimalStartHour"],
                "optimalEndHour": base["optimalEndHour"],
                "optimalHoursLabel": base["optimalHoursLabel"],
                "optimalWinRate": base["optimalWinRate"],
                "optimalReturnPct": base["optimalReturnPct"]
            }

        account_capital = float(initialCapital or 1000.0)
        allocation_pct = float(allocationPct or 1.0)
        min_margin_ind = 200.0
        if idCuenta:
            row_acc = db.execute(
                text("SELECT Capital, riesgoPorOperacion, ganancia, COALESCE(indicadorMargen, 200.0) FROM cuenta WHERE idCuenta = :idc"),
                {"idc": idCuenta}
            ).fetchone()
            if row_acc:
                if row_acc[0] is not None and float(row_acc[0]) > 0:
                    account_capital = _get_strategy_allocated_capital(db, idCuenta, "RIDER", float(row_acc[0]))
                if row_acc[1] is not None and float(row_acc[1]) > 0:
                    allocation_pct = float(row_acc[1])
                elif row_acc[2] is not None and float(row_acc[2]) > 0:
                    allocation_pct = float(row_acc[2])
                if row_acc[3] is not None and float(row_acc[3]) > 0:
                    min_margin_ind = float(row_acc[3])

        clean_sym = symbol.replace("/", "").upper()
        row_sym = db.execute(
            text("SELECT min_lots, margen, pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"),
            {"s": clean_sym}
        ).fetchone()
        min_lots = float(row_sym[0]) if row_sym and row_sym[0] else 1000.0
        margen_pct = float(row_sym[1]) if row_sym and row_sym[1] else 0.5
        pip_size = float(row_sym[2]) if row_sym and row_sym[2] else (0.01 if "JPY" in symbol else 0.0001)

        if is_intraday:
            df_tf = await asyncio.to_thread(fetchCartPriceHistory, symbol, tf_lower, max(300, int(days or 180)))
            if df_tf.empty:
                df_tf = await getStockPricesFromDb(symbol=symbol, limit=5000)
        else:
            df_raw = await getStockPricesFromDb(symbol=symbol, limit=5000)
            if df_raw.empty:
                raise HTTPException(status_code=404, detail=f"Sin precios para {symbol}")
            if tf_lower == "1month":
                df_tf = df_raw.resample("ME").agg({"closePrice": "last"}).dropna()
            elif tf_lower == "1week":
                df_tf = df_raw.resample("W").agg({"closePrice": "last"}).dropna()
            else:
                df_tf = df_raw.resample("D").agg({"closePrice": "last"}).dropna()

        # Backtest en hilo separado para no bloquear el event loop de Uvicorn
        btResult = await asyncio.to_thread(
            runCartBacktest,
            df=df_tf,
            symbol=symbol,
            smaPeriod=smaPeriod,
            carWindow=carWindow,
            carMultiplier=carMultiplier,
            initialCapital=account_capital,
            allocationPct=allocation_pct,
            minLots=min_lots,
            margenPct=margen_pct,
            pipSize=pip_size,
            minMarginIndicator=min_margin_ind,
            timeframe=timeframe,
            usarTSL=usarTSL,
            salirBreakeven=salirBreakeven,
            filtroHorario=bool(filtroHorario),
            horaInicio=h_ini_clean or "08:00",
            horaFin=h_fin_clean or "16:00",
            esperarCierreVela=bool(esperarCierreVela)
        )

        # Recorte para la gráfica principal de calibración CART a partir de la serie ya calentada
        full_hist = btResult.get("history", [])
        calib_hist = full_hist[-max(30, int(days or 180)):] if full_hist else []
        if start_date or end_date:
            s_str = str(start_date).strip() if start_date else ""
            e_str = str(end_date).strip() if end_date else ""
            if len(e_str) == 10:
                e_str = e_str + " 23:59:59"
            calib_hist = [
                h for h in full_hist
                if (not s_str or str(h.get("datetime", "")) >= s_str)
                and (not e_str or str(h.get("datetime", "")) <= e_str)
            ]

        optimal_info = await asyncio.to_thread(compute_optimal_cart_hours, symbol, btResult.get("trades", []), df_tf)
        btResult.update(optimal_info)

        if "history" in btResult and len(btResult["history"]) > 1500:
            btResult["history"] = btResult["history"][-1500:]
        btResult["signals"] = []
        if "equityCurve" in btResult and isinstance(btResult["equityCurve"], list):
            btResult["equityCurve"] = downsample_equity_curve(btResult["equityCurve"], max_points=350)
        if "trades" in btResult and len(btResult["trades"]) > 300:
            btResult["trades"] = btResult["trades"][-300:]

        cache_payload = {
            "initialCapital": account_capital,
            "allocationPct": allocation_pct,
            "minMarginIndicator": min_margin_ind,
            "calibHistory": calib_hist,
            "backtest": btResult,
            "optimalStartHour": optimal_info.get("optimalStartHour", "08:00"),
            "optimalEndHour": optimal_info.get("optimalEndHour", "16:00"),
            "optimalHoursLabel": optimal_info.get("optimalHoursLabel", "08:00 - 16:00 CST"),
            "optimalWinRate": optimal_info.get("optimalWinRate", 66.7),
            "optimalReturnPct": optimal_info.get("optimalReturnPct", 12.5)
        }
        _store_analysis_cache(cache_key, cache_payload)

        return {
            "status": "success",
            "symbol": symbol,
            "timeframe": timeframe,
            "days": days,
            "smaPeriod": smaPeriod,
            "carWindow": carWindow,
            "carMultiplier": carMultiplier,
            "initialCapital": account_capital,
            "allocationPct": allocation_pct,
            "minMarginIndicator": min_margin_ind,
            "calibHistory": calib_hist,
            "backtest": None if live_only else btResult,
            "optimalStartHour": cache_payload["optimalStartHour"],
            "optimalEndHour": cache_payload["optimalEndHour"],
            "optimalHoursLabel": cache_payload["optimalHoursLabel"],
            "optimalWinRate": cache_payload["optimalWinRate"],
            "optimalReturnPct": cache_payload["optimalReturnPct"]
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en getCartAnalysis para {symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# =========================================================================
# RUTAS ESTRATEGIA 3: SNIPER (Smart Order Block, Momentum & ML Precision)
# =========================================================================

@router.get("/user-sniper/buscar")
def findUserSniper(
    idUsuario: Optional[int] = None,
    symbol: str = "",
    idCuenta: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Busca la configuración de un par guardado en userSNIPER por cuenta/usuario y symbol.
    Si no existe en userSNIPER, consulta la jerarquía adaptativa (symbolstrategyconfig -> strategyconfig)
    para proveer valores por defecto inteligentes.
    """
    from backend.services.microSniper import getAdaptiveConfigForSymbol

    symbol = unquote(unquote(str(symbol or ""))).strip()
    query = db.query(UserSniper).filter(
        UserSniper.symbol == symbol
    )
    if idCuenta:
        query = query.filter(UserSniper.idCuenta == idCuenta)
    elif idUsuario:
        query = query.filter(UserSniper.idUsuario == idUsuario)

    item = query.order_by(UserSniper.id.desc()).first()

    has_open_trades = False
    open_count = 0
    target_account = idCuenta or (item.idCuenta if item else None)
    if target_account:
        cnt = db.execute(text("""
            SELECT COUNT(*) FROM trades
            WHERE idCuenta = :idc
              AND strategy = 'SNIPER'
              AND (symbol = :sym OR setup = :sym)
              AND status = 'OPEN'
        """), {"idc": target_account, "sym": symbol}).scalar()
        if cnt and cnt > 0:
            has_open_trades = True
            open_count = int(cnt)

    if not item:
        # Devolver parámetros adaptativos inteligentes por defecto
        adaptiveCfg = getAdaptiveConfigForSymbol(db, symbol)
        return {
            "found": False,
            "symbol": symbol,
            "Temporalidad": "15min",
            "periodo": 180,
            "minConfidence": float(adaptiveCfg.get("minConfidence", 75.0)),
            "minRr": float(adaptiveCfg.get("minRr", 1.2)),
            "maxRr": float(adaptiveCfg.get("maxRr", 1.5)),
            "operar": False,
            "accionCierre": "Continua",
            "tipoCierre": "Estructural",
            "usarBreakEven": True,
            "usarTSL": False,
            "filtroHorario": True,
            "horaInicio": "08:00",
            "horaFin": "16:00",
            "horaInicio2": None,
            "horaFin2": None,
            "multiplicadorRiesgo": 1.0,
            "hasOpenTrades": has_open_trades,
            "openTradesCount": open_count
        }

    return {
        "found": True,
        "id": item.id,
        "idUsuario": item.idUsuario,
        "idCuenta": item.idCuenta,
        "symbol": item.symbol,
        "Temporalidad": item.Temporalidad or "15min",
        "temporalidad": item.Temporalidad or "15min",
        "periodo": item.periodo or 180,
        "dias": item.periodo or 180,
        "minConfidence": float(item.minConfidence if item.minConfidence is not None else 75.0),
        "minRr": float(item.minRr if item.minRr is not None else 1.2),
        "maxRr": float(item.maxRr if item.maxRr is not None else 1.5),
        "operar": bool(item.operar),
        "accionCierre": item.accionCierre or "Continua",
        "tipoCierre": item.tipoCierre or "Estructural",
        "usarBreakEven": bool(item.usarBreakEven if item.usarBreakEven is not None else True),
        "usarTSL": bool(item.usarTSL if item.usarTSL is not None else False),
        "filtroHorario": bool(item.filtroHorario if item.filtroHorario is not None else True),
        "horaInicio": str(item.horaInicio or "08:00"),
        "horaFin": str(item.horaFin or "16:00"),
        "horaInicio2": str(item.horaInicio2).strip() if getattr(item, "horaInicio2", None) and str(item.horaInicio2).strip().lower() not in ["null", "none", "", "nan"] and ":" in str(item.horaInicio2) else None,
        "horaFin2": str(item.horaFin2).strip() if getattr(item, "horaFin2", None) and str(item.horaFin2).strip().lower() not in ["null", "none", "", "nan"] and ":" in str(item.horaFin2) else None,
        "multiplicadorRiesgo": float(getattr(item, "multiplicadorRiesgo", 1.0) if getattr(item, "multiplicadorRiesgo", None) is not None else 1.0),
        "origen": getattr(item, "origen", "MANUAL") or "MANUAL",
        "estadoRecomendacion": getattr(item, "estadoRecomendacion", "MANUAL") or "MANUAL",
        "fechaRecomendacion": item.fechaRecomendacion.strftime("%Y-%m-%d %H:%M:%S") if getattr(item, "fechaRecomendacion", None) else None,
        "createdAt": item.createdAt,
        "hasOpenTrades": has_open_trades,
        "openTradesCount": open_count
    }


@router.get("/user-sniper/{idUsuario}")
def getUserSniperList(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Obtiene todos los pares SNIPER guardados en userSNIPER para la cuenta o usuario.
    """
    if idCuenta:
        query = db.query(UserSniper).filter(
            UserSniper.idCuenta == idCuenta,
            (UserSniper.borrado == False) | (UserSniper.borrado == None)
        )
    else:
        query = db.query(UserSniper).filter(
            UserSniper.idUsuario == idUsuario,
            (UserSniper.borrado == False) | (UserSniper.borrado == None)
        )
    items = query.order_by(UserSniper.symbol.asc()).all()

    results = []
    start_week_str = get_current_week_start_str()
    for r in items:
        target_account = r.idCuenta or idCuenta
        try:
            m_data = _get_real_trades_movimientos_data(r.symbol, r.symbol, idCuenta=target_account, strategy="SNIPER", startDate=start_week_str, weeklyMode=True)
            s_data = m_data.get("summary", {})
            pnl_pct = float(s_data.get("plaPct", 0.0) or 0.0)
            net_profit = float(s_data.get("totalWeekPnl", 0.0) or 0.0)
            total_week_margin = float(s_data.get("totalWeekMargin", 0.0) or 0.0)
            closed_cnt = int(s_data.get("closedTrades", 0) or 0)
            open_cnt = int(s_data.get("openTrades", 0) or 0)
            win_cnt = int(s_data.get("winningTrades", 0) or 0)
            win_rate = float(s_data.get("wrUsd", s_data.get("winRate", 0.0)) or 0.0)
            open_pnl = round(sum(t.get("netPnl", 0.0) for t in m_data.get("trades", []) if t.get("status") == "OPEN"), 2)
            has_open = (open_cnt > 0)
        except Exception as e:
            logger.warning(f"Error calculando hechos SNIPER para {r.symbol}: {e}")
            pnl_pct = 0.0
            net_profit = 0.0
            total_week_margin = 0.0
            closed_cnt = 0
            open_cnt = 0
            win_cnt = 0
            win_rate = 0.0
            open_pnl = 0.0
            has_open = False

        results.append({
            "id": r.id,
            "idUsuario": r.idUsuario,
            "idCuenta": r.idCuenta,
            "symbol": r.symbol,
            "numerador": r.symbol,
            "denominador": "",
            "Temporalidad": r.Temporalidad or "15min",
            "temporalidad": r.Temporalidad or "15min",
            "periodo": r.periodo or 180,
            "dias": r.periodo or 180,
            "minConfidence": float(r.minConfidence if r.minConfidence is not None else 75.0),
            "minRr": float(r.minRr if r.minRr is not None else 1.2),
            "maxRr": float(r.maxRr if r.maxRr is not None else 1.5),
            "operar": bool(r.operar),
            "accionCierre": r.accionCierre or "Continua",
            "tipoCierre": r.tipoCierre or "Estructural",
            "modoEntrada": (getattr(r, "modoEntrada", None) or "OB_RETEST").upper(),
            "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
            "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
            "filtroHorario": bool(r.filtroHorario if r.filtroHorario is not None else True),
            "horaInicio": str(r.horaInicio or "08:00"),
            "horaFin": str(r.horaFin or "16:00"),
            "horaInicio2": str(r.horaInicio2).strip() if getattr(r, "horaInicio2", None) and str(r.horaInicio2).strip().lower() not in ["null", "none", "", "nan"] and ":" in str(r.horaInicio2) else None,
            "horaFin2": str(r.horaFin2).strip() if getattr(r, "horaFin2", None) and str(r.horaFin2).strip().lower() not in ["null", "none", "", "nan"] and ":" in str(r.horaFin2) else None,
            "multiplicadorRiesgo": float(getattr(r, "multiplicadorRiesgo", 1.0) if getattr(r, "multiplicadorRiesgo", None) is not None else 1.0),
            "origen": getattr(r, "origen", "MANUAL") or "MANUAL",
            "estadoRecomendacion": getattr(r, "estadoRecomendacion", "MANUAL") or "MANUAL",
            "fechaRecomendacion": r.fechaRecomendacion.strftime("%Y-%m-%d %H:%M:%S") if hasattr(getattr(r, "fechaRecomendacion", None), "strftime") else (str(r.fechaRecomendacion) if getattr(r, "fechaRecomendacion", None) else None),
            "createdAt": r.createdAt.strftime("%Y-%m-%d %H:%M:%S") if hasattr(getattr(r, "createdAt", None), "strftime") else (str(r.createdAt) if getattr(r, "createdAt", None) else None),
            "hasOpenTrades": has_open,
            "pnlPct": pnl_pct,
            "plaPct": pnl_pct,
            "totalWeekMargin": total_week_margin,
            "netProfit": net_profit,
            "openPnl": open_pnl,
            "closedTrades": closed_cnt,
            "openTrades": open_cnt,
            "winningTrades": win_cnt,
            "winRate": win_rate
        })
    return annotate_strategy_list_compatibility(db, "SNIPER", results)


@router.post("/user-sniper/guardar")
def saveUserSniper(payload: UserSniperCreate, db: Session = Depends(get_db)):
    _invalidate_analysis_cache("SNIPER")
    """
    Guarda o actualiza (UPSERT) en userSNIPER la configuración de un par para la estrategia SNIPER.
    """
    try:
        payload.symbol = unquote(unquote(str(payload.symbol or ""))).strip()
        cuentaId = payload.idCuenta
        if not cuentaId:
            uc = db.query(UsuarioCuenta).filter(
                UsuarioCuenta.idUsuario == payload.idUsuario,
                UsuarioCuenta.activo == True
            ).order_by(UsuarioCuenta.idUsuarioCuenta.asc()).first()
            cuentaId = uc.idCuenta if uc else 1

        # Buscar si ya existe por el par en la cuenta (incluso si estaba marcado como borrado)
        query = db.query(UserSniper).filter(
            UserSniper.idCuenta == cuentaId,
            UserSniper.symbol == payload.symbol
        )
        existing = query.order_by(UserSniper.id.desc()).first()

        temporalidad_val = payload.Temporalidad or "15min"
        periodo_val = int(payload.periodo or 180)
        min_conf = float(payload.minConfidence if payload.minConfidence is not None else 75.0)
        min_rr = float(payload.minRr if payload.minRr is not None else 1.2)
        max_rr = float(payload.maxRr if payload.maxRr is not None else 1.5)
        operar_val = bool(payload.operar) if payload.operar is not None else False
        accion_cierre = str(payload.accionCierre or "Continua").strip()
        tipo_cierre = str(payload.tipoCierre or "Estructural").strip()
        usar_be = bool(payload.usarBreakEven) if payload.usarBreakEven is not None else True
        usar_tsl = bool(payload.usarTSL) if payload.usarTSL is not None else False
        def clean_hhmm(val: Any) -> Optional[str]:
            if val is None:
                return None
            s = str(val).strip().lower()
            if s in ["", "null", "none", "nan", "undefined"] or ":" not in s:
                return None
            return str(val).strip()

        filtro_horario = bool(payload.filtroHorario) if payload.filtroHorario is not None else True
        hora_inicio = str(payload.horaInicio or "08:00")
        hora_fin = str(payload.horaFin or "16:00")
        hora_inicio2 = clean_hhmm(payload.horaInicio2)
        hora_fin2 = clean_hhmm(payload.horaFin2)
        mult_riesgo = float(payload.multiplicadorRiesgo if payload.multiplicadorRiesgo is not None else 1.0)

        if existing:
            existing.idUsuario = payload.idUsuario
            existing.Temporalidad = temporalidad_val
            existing.periodo = periodo_val
            existing.minConfidence = min_conf
            existing.minRr = min_rr
            existing.maxRr = max_rr
            existing.operar = operar_val
            existing.accionCierre = accion_cierre
            existing.tipoCierre = tipo_cierre
            existing.usarBreakEven = usar_be
            existing.usarTSL = usar_tsl
            existing.filtroHorario = filtro_horario
            existing.horaInicio = hora_inicio
            existing.horaFin = hora_fin
            existing.horaInicio2 = hora_inicio2
            existing.horaFin2 = hora_fin2
            existing.multiplicadorRiesgo = mult_riesgo
            existing.borrado = False
            db.commit()
            db.refresh(existing)
            return {"status": "success", "message": "Configuración SNIPER actualizada exitosamente", "id": existing.id, "idCuenta": cuentaId, "action": "updated"}
        else:
            nuevo = UserSniper(
                idUsuario=payload.idUsuario,
                idCuenta=cuentaId,
                symbol=payload.symbol,
                Temporalidad=temporalidad_val,
                periodo=periodo_val,
                minConfidence=min_conf,
                minRr=min_rr,
                maxRr=max_rr,
                operar=operar_val,
                accionCierre=accion_cierre,
                tipoCierre=tipo_cierre,
                usarBreakEven=usar_be,
                usarTSL=usar_tsl,
                filtroHorario=filtro_horario,
                horaInicio=hora_inicio,
                horaFin=hora_fin,
                horaInicio2=hora_inicio2,
                horaFin2=hora_fin2,
                multiplicadorRiesgo=mult_riesgo,
                borrado=False,
                createdAt=datetime.now().replace(microsecond=0)
            )
            db.add(nuevo)
            db.commit()
            db.refresh(nuevo)
            return {"status": "success", "message": "Configuración SNIPER guardada exitosamente", "id": nuevo.id, "idCuenta": cuentaId, "action": "created"}
    except Exception as e:
        db.rollback()
        logger.error(f"Error al guardar userSNIPER: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-sniper/borrar")
def deleteUserSniper(payload: UserSniperDelete, db: Session = Depends(get_db)):
    """
    Elimina lógica o físicamente un par de userSNIPER.
    """
    try:
        item = None
        if payload.id:
            item = db.query(UserSniper).filter(UserSniper.id == payload.id).first()

        if not item:
            query = db.query(UserSniper).filter(
                (UserSniper.symbol == payload.symbol) | (UserSniper.symbol == unquote(payload.symbol))
            )
            if payload.idCuenta:
                query = query.filter(UserSniper.idCuenta == payload.idCuenta)
            elif payload.idUsuario:
                query = query.filter(UserSniper.idUsuario == payload.idUsuario)
            item = query.first()

        if not item:
            raise HTTPException(status_code=404, detail="No se encontró el par en userSNIPER.")

        targetAccount = item.idCuenta or payload.idCuenta
        if targetAccount:
            open_cnt = db.execute(text("""
                SELECT COUNT(*) FROM trades
                WHERE idCuenta = :idc
                  AND strategy = 'SNIPER'
                  AND (symbol = :sym OR setup = :sym)
                  AND status = 'OPEN'
            """), {"idc": targetAccount, "sym": payload.symbol}).scalar()
            if open_cnt and open_cnt > 0:
                raise HTTPException(status_code=400, detail=f"No se puede borrar {payload.symbol} porque tiene {open_cnt} posición(es) abierta(s) en SNIPER.")

            total_trades = db.execute(text("""
                SELECT COUNT(*) FROM trades
                WHERE idCuenta = :idc
                  AND strategy = 'SNIPER'
                  AND (symbol = :sym OR setup = :sym)
            """), {"idc": targetAccount, "sym": payload.symbol}).scalar() or 0
        else:
            total_trades = 0

        if total_trades > 0:
            item.borrado = True
            item.operar = False
            db.commit()
            return {"status": "success", "action": "logical_delete", "message": f"Par SNIPER {payload.symbol} archivado lógicamente."}
        else:
            db.delete(item)
            db.commit()
            return {"status": "success", "action": "physical_delete", "message": f"Par SNIPER {payload.symbol} eliminado de la base de datos."}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-sniper/update-operar")
def updateUserSniperOperar(payload: UserSniperOperarUpdate, db: Session = Depends(get_db)):
    """
    Actualiza el campo operar en userSNIPER.
    """
    try:
        query = db.query(UserSniper).filter(
            UserSniper.idUsuario == payload.idUsuario,
            UserSniper.symbol == payload.symbol
        )
        if payload.idCuenta:
            query = query.filter(UserSniper.idCuenta == payload.idCuenta)
        item = query.first()
        if not item:
            raise HTTPException(status_code=404, detail="Par SNIPER no encontrado")
        item.operar = bool(payload.operar)
        if getattr(item, "estadoRecomendacion", None) == "NUEVA":
            item.estadoRecomendacion = "REVISADA"
        db.commit()
        db.refresh(item)
        return {
            "status": "success",
            "message": "Generar Órdenes SNIPER actualizado",
            "operar": item.operar,
            "estadoRecomendacion": getattr(item, "estadoRecomendacion", "MANUAL")
        }
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


class UserSniperBeTslUpdate(BaseModel):
    idUsuario: int = Field(..., description="ID del usuario")
    idCuenta: Optional[int] = Field(None, description="ID de la cuenta asociada")
    symbol: str = Field(..., description="Símbolo del par SNIPER")
    usarBreakEven: Optional[bool] = Field(None, description="Indica si usa Break-Even")
    usarTSL: Optional[bool] = Field(None, description="Indica si usa Trailing Stop Loss")

@router.post("/user-sniper/update-be-tsl")
def updateUserSniperBeTsl(payload: UserSniperBeTslUpdate, db: Session = Depends(get_db)):
    """
    Permite modificar usarBreakEven y/o usarTSL en userSNIPER en cualquier momento, incluso con posiciones abiertas.
    """
    try:
        query = db.query(UserSniper).filter(
            UserSniper.idUsuario == payload.idUsuario,
            UserSniper.symbol == payload.symbol
        )
        if payload.idCuenta:
            query = query.filter(UserSniper.idCuenta == payload.idCuenta)
        item = query.first()
        if not item:
            raise HTTPException(status_code=404, detail="Par SNIPER no encontrado")
        
        if payload.usarBreakEven is not None:
            item.usarBreakEven = bool(payload.usarBreakEven)
        if payload.usarTSL is not None:
            item.usarTSL = bool(payload.usarTSL)
            
        db.commit()
        db.refresh(item)
        logger.info(f"BE/TSL SNIPER actualizado para usuario {payload.idUsuario} (cuenta {payload.idCuenta}): {payload.symbol} -> usarBreakEven={item.usarBreakEven}, usarTSL={item.usarTSL}")
        return {
            "status": "success",
            "message": "BE/TSL SNIPER actualizado correctamente",
            "usarBreakEven": bool(item.usarBreakEven),
            "usarTSL": bool(item.usarTSL)
        }
    except Exception as e:
        db.rollback()
        logger.error(f"Error al actualizar BE/TSL SNIPER: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/trades/active-summary-sniper/{idCuenta}")
def getActiveSniperTradesSummary(idCuenta: int, db: Session = Depends(get_db)):
    """
    Obtiene las posiciones activas en trades para la estrategia SNIPER en la cuenta.
    """
    sql = text("""
        SELECT idTrade, idCuenta, strategy, setup, symbol, direction,
               openTime, size, entryPrice, stopLoss, takeProfit, isBreakEven,
               margin_used, pnl, intervalo, candleTime, status, ticketId
        FROM trades
        WHERE idCuenta = :idc
          AND status = 'OPEN'
          AND strategy = 'SNIPER'
        ORDER BY symbol, openTime ASC, idTrade ASC
    """)
    rows = db.execute(sql, {"idc": idCuenta}).mappings().fetchall()
    if not rows:
        return []

    excent_positions = get_excent_positions_map(idCuenta, db)

    by_symbol = {}
    for r in rows:
        sym = r["symbol"] or r["setup"] or "SNIPER"
        by_symbol.setdefault(sym, []).append(r)

    results = []
    for sym, t_list in by_symbol.items():
        clean = sym.replace("/", "").upper()
        row_s = db.execute(text("SELECT quote_currency, pip, priceOffset FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
        pip_size = float(row_s[1]) if row_s and row_s[1] is not None and float(row_s[1]) > 0 else (0.01 if "JPY" in sym else 0.0001)
        p_offset = float(row_s[2]) if row_s and len(row_s) > 2 and row_s[2] is not None else 0.0

        tot_margin = 0.0
        tot_pnl = 0.0
        tot_size = 0.0
        w_entry = 0.0
        open_dates = []
        dir_str = ""
        trade_items = []
        last_px = None

        for t in t_list:
            sz = float(t["size"] or 0.0)
            ep = float(t["entryPrice"] or 0.0)
            mg = float(t["margin_used"] or 0.0)
            d_str = str(t["direction"] or "LARGO").upper()
            dir_str = d_str

            ticket = str(t.get("ticketId") or "").strip()
            ex_pos = excent_positions.get(ticket) if (excent_positions and ticket) else None

            if ex_pos:
                cur_px = float(ex_pos["currentPrice"]) if ex_pos.get("currentPrice") else float(ep or 1.0)
                item_pnl = round(float(ex_pos.get("netProfit", 0.0)), 2)
                if ex_pos.get("marginRequired") is not None and ex_pos["marginRequired"] > 0:
                    mg = float(ex_pos["marginRequired"])
            else:
                fx_px = get_forex_live_price(sym, idCuenta=idCuenta, db=db)
                if fx_px is not None and float(fx_px) > 0:
                    cur_px = float(fx_px)
                else:
                    live_px = get_live_price_from_mt5(sym, direction=d_str)
                    if live_px is not None:
                        cur_px = float(live_px)
                    else:
                        row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
                        cur_px = float(row_c[0]) if row_c and row_c[0] else float(ep or 1.0)
                    if p_offset != 0.0:
                        cur_px = cur_px + p_offset

                item_pnl, _, _, _ = calculate_unrealized_pnl(
                    symbol=sym,
                    direction=d_str,
                    entry_price=ep,
                    current_price=cur_px,
                    size=sz,
                    pip_size=pip_size
                )

            last_px = cur_px
            tot_margin += mg
            tot_size += sz
            w_entry += ep * sz
            tot_pnl += item_pnl
            dt_val = t["openTime"] or t["candleTime"]
            if dt_val:
                open_dates.append(dt_val.strftime("%Y-%m-%d %H:%M") if hasattr(dt_val, "strftime") else str(dt_val))

            trade_items.append({
                "idTrade": t["idTrade"],
                "symbol": sym,
                "direction": d_str,
                "size": sz,
                "entryPrice": ep,
                "stopLoss": float(t["stopLoss"]) if t.get("stopLoss") is not None else None,
                "takeProfit": float(t["takeProfit"]) if t.get("takeProfit") is not None else None,
                "isBreakEven": bool(t.get("isBreakEven", 0)),
                "currentPrice": cur_px,
                "margin": mg,
                "pnl": round(item_pnl, 2),
                "openTime": dt_val.strftime("%Y-%m-%d %H:%M") if hasattr(dt_val, "strftime") else str(dt_val or ""),
                "status": str(t["status"] or "OPEN"),
                "ticketId": str(t.get("ticketId") or "")
            })

        avg_entry = (w_entry / tot_size) if tot_size > 0 else (last_px or 1.0)
        notional_val = avg_entry * tot_size
        ret_pct = (tot_pnl / notional_val * 100.0) if notional_val > 0 else 0.0
        cur_px = last_px or 1.0
        results.append({
            "setup": sym,
            "pairA": sym,
            "pairB": "",
            "totalOpenTrades": len(t_list),
            "totalPnl": round(tot_pnl, 2),
            "totalMargin": round(tot_margin, 2),
            "returnPct": round(ret_pct, 2),
            "avgEntryPriceA": round(avg_entry, 5),
            "currentPriceA": round(cur_px, 5),
            "sizeA": round(tot_size, 2),
            "marginA": round(tot_margin, 2),
            "pnlA": round(tot_pnl, 2),
            "dirA": dir_str,
            "firstEntryDate": open_dates[0] if open_dates else "",
            "lastEntryDate": open_dates[-1] if open_dates else "",
            "trades": trade_items
        })
    return results


@router.post("/trades/close-sniper/{idCuenta}")
async def manual_close_sniper(
    idCuenta: int,
    raw_req: Request,
    db: Session = Depends(get_db)
):
    """
    Cierra manualmente una posición SNIPER desde la interfaz gráfica.
    Envía orden de cierre al Webhook y actualiza trades y userSNIPER.
    """
    body = {}
    try:
        body = await raw_req.json()
    except Exception:
        pass
    symbol = body.get("symbol")
    targetOperar = int(body.get("operar", 0))

    if not symbol:
        raise HTTPException(status_code=400, detail="Symbol is required")

    from backend.services.microSniper import sendSniperWebhookOrder

    openTrades = db.execute(text("""
        SELECT idTrade, symbol, direction, size, entryPrice, margin_used, ticketId
        FROM trades
        WHERE idCuenta = :idc
          AND strategy = 'SNIPER'
          AND (symbol = :sym OR setup = :sym)
          AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()

    if not openTrades:
        raise HTTPException(status_code=404, detail="No active trades found for this symbol in SNIPER")

    cleanSym = symbol.replace("/", "").upper()
    rowSym = db.execute(text("SELECT pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
    pipSz = float(rowSym[0]) if rowSym and rowSym[0] else (0.01 if "JPY" in symbol else 0.0001)

    px = None
    rowPx = db.execute(text("SELECT closePrice FROM stockprices WHERE symbol = :sym ORDER BY priceDate DESC LIMIT 1"), {"sym": symbol}).fetchone()
    if rowPx and rowPx[0]:
        px = float(rowPx[0])

    db.commit()

    for idxTr, tr in enumerate(openTrades):
        if idxTr > 0:
            time.sleep(2.0)
        idt = int(tr["idTrade"])
        epx = float(tr["entryPrice"] or (px or 1.0))
        curPx = px or epx
        closeReason = f"Cierre manual SNIPER desde Dashboard ({symbol})"

        whRes = sendSniperWebhookOrder(
            dbSession=db,
            idCuenta=idCuenta,
            symbol=symbol,
            action="close",
            size=float(tr["size"] or 1000.0),
            price=curPx,
            comment=closeReason
        )
        fillPx = float(whRes.get("fill_price") or curPx) if whRes.get("success") else curPx
        pnlVal, _, _, _ = calculate_unrealized_pnl(
            symbol=symbol,
            direction=str(tr["direction"] or "CORTO").upper(),
            entry_price=epx,
            current_price=fillPx,
            size=float(tr["size"] or 1000.0),
            pip_size=pipSz
        )
        db.execute(text("""
            UPDATE trades
            SET status = 'CLOSED',
                exitPrice = :epx,
                pnl = :pnl,
                closeTime = NOW()
            WHERE idTrade = :idt
        """), {"epx": fillPx, "pnl": round(pnlVal, 2), "idt": idt})

        db.execute(text("""
            UPDATE cuenta
            SET Capital = Capital + :pnl
            WHERE idCuenta = :idc
        """), {"pnl": round(pnlVal, 2), "idc": idCuenta})
        db.commit()

    db.execute(text("UPDATE userSNIPER SET operar = :op WHERE idCuenta = :idc AND symbol = :sym"), {"op": targetOperar, "idc": idCuenta, "sym": symbol})
    db.commit()
    return {"status": "success", "message": f"Posiciones SNIPER para {symbol} cerradas exitosamente"}


@router.get("/sniper/analysis/{symbol:path}")
async def getSniperAnalysis(
    symbol: str,
    timeframe: str = "15min",
    days: int = 90,
    idCuenta: Optional[int] = None,
    multiplicadorRiesgo: Optional[float] = None,
    minConfidence: Optional[float] = None,
    minRr: Optional[float] = None,
    maxRr: Optional[float] = None,
    usarBreakEven: Optional[bool] = None,
    usarTSL: Optional[bool] = None,
    filtroHorario: Optional[bool] = None,
    horaInicio: Optional[str] = None,
    horaFin: Optional[str] = None,
    horaInicio2: Optional[str] = None,
    horaFin2: Optional[str] = None,
    live_only: bool = False,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """
    Obtiene el historial de velas (15min) y niveles estructurales (Swing High/Low, High Zone, Low Zone)
    para un par en SNIPER, además de los datos del trade activo con sus niveles de TP, SL, BE y TSL.
    Usa caché en memoria (60s) para el backtest pesado; los trades activos y el precio vivo siempre son frescos.
    """
    try:
        from backend.services.microSniper import fetchSniperCandlesHistory, getAdaptiveConfigForSymbol, runSniperBacktest
        from Sentinel.analysis.technical import get_structural_levels

        symbol = unquote(unquote(str(symbol or ""))).strip()
        tf_lower = str(timeframe or "15min").lower().strip()
        hi_q = unquote(unquote(str(horaInicio))).strip() if horaInicio is not None else None
        hf_q = unquote(unquote(str(horaFin))).strip() if horaFin is not None else None
        hi2_q = unquote(unquote(str(horaInicio2))).strip() if horaInicio2 is not None else None
        hf2_q = unquote(unquote(str(horaFin2))).strip() if horaFin2 is not None else None

        cache_key = (
            "SNIPER", symbol.upper(), tf_lower, int(days or 90),
            idCuenta,
            round(float(multiplicadorRiesgo), 3) if multiplicadorRiesgo is not None else None,
            round(float(minConfidence), 2) if minConfidence is not None else None,
            round(float(minRr), 2) if minRr is not None else None,
            round(float(maxRr), 2) if maxRr is not None else None,
            usarBreakEven, usarTSL, filtroHorario, hi_q, hf_q, hi2_q, hf2_q
        )
        now_ts = time.time()
        cached_entry = _analysis_cache.get(cache_key)

        if cached_entry and (now_ts - cached_entry[0] < 60.0):
            base = cached_entry[1]
            df = base["df"]
            adaptiveCfg = base["adaptiveCfg"]
            pipSz = base["pipSz"]
            accountCap = base["accountCap"]
            allocPct = base["allocPct"]
            multRiesgoVal = base["multRiesgoVal"]
            btResult = base["btResult"]
            structLevels = base["structLevels"]
            historyList = list(base["historyList"])
            patched_px = _patch_last_candle_with_live_tick(historyList, symbol)
            currentPx = float(patched_px) if (patched_px and patched_px > 0) else float(df["close"].iloc[-1])
        else:
            # 1. Obtener velas para Backtest y Calibración según días seleccionados
            candlesPerDay = 24 if "h" in tf_lower else (96 if "15" in tf_lower else (288 if "5" in tf_lower else (1440 if "1m" in tf_lower else 24)))
            limitCandles = max(300, min(5000, int(days or 90) * candlesPerDay))
            df_bt = await asyncio.to_thread(fetchSniperCandlesHistory, symbol, tf_lower, max(15, int(days or 90)), limitCandles)
            if df_bt.empty or len(df_bt) < 10:
                raise HTTPException(status_code=404, detail=f"Sin velas suficientes para {symbol} en temporalidad {timeframe}")

            df = df_bt

            # 2. Configuración adaptativa jerárquica
            adaptiveCfg = getAdaptiveConfigForSymbol(db, symbol)

            cleanSym = symbol.replace("/", "").upper()
            rowSym = db.execute(text("SELECT pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": cleanSym}).fetchone()
            pipSz = float(rowSym[0]) if rowSym and rowSym[0] else (0.01 if "JPY" in symbol else 0.0001)

            # 3. Capital y parámetros de cuenta / userSNIPER
            accountCap = 1000.0
            allocPct = 1.0
            minConfVal = float(adaptiveCfg.get("minConfidence", 65.0))
            minRrVal = float(adaptiveCfg.get("minRr", 1.5))
            maxRrVal = float(adaptiveCfg.get("maxRr", 2.5))
            usarBeVal = True
            usarTslVal = False

            multRiesgoVal = 1.0
            filtroHorarioVal = False
            horaInicioVal = "08:00"
            horaFinVal = "16:00"
            horaInicio2Val = None
            horaFin2Val = None
            if idCuenta:
                accRow = db.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc LIMIT 1"), {"idc": idCuenta}).fetchone()
                baseRiesgo = 1.0
                if accRow:
                    if accRow[0]:
                        accountCap = _get_strategy_allocated_capital(db, idCuenta, "SNIPER", float(accRow[0]))
                    if accRow[1] is not None and float(accRow[1]) > 0:
                        baseRiesgo = float(accRow[1])

                userCfgRow = db.execute(text("""
                    SELECT minConfidence, minRr, maxRr, usarBreakEven, usarTSL, multiplicadorRiesgo,
                           filtroHorario, horaInicio, horaFin, horaInicio2, horaFin2
                    FROM userSNIPER
                    WHERE idCuenta = :idc AND (symbol = :sym OR REPLACE(symbol, '/', '') = REPLACE(:sym, '/', ''))
                    LIMIT 1
                """), {"idc": idCuenta, "sym": symbol}).mappings().fetchone()

                if userCfgRow:
                    if userCfgRow.get("minConfidence") is not None: minConfVal = float(userCfgRow["minConfidence"])
                    if userCfgRow.get("minRr") is not None: minRrVal = float(userCfgRow["minRr"])
                    if userCfgRow.get("maxRr") is not None: maxRrVal = float(userCfgRow["maxRr"])
                    if userCfgRow.get("usarBreakEven") is not None: usarBeVal = bool(userCfgRow["usarBreakEven"])
                    if userCfgRow.get("usarTSL") is not None: usarTslVal = bool(userCfgRow["usarTSL"])
                    if userCfgRow.get("multiplicadorRiesgo") is not None: multRiesgoVal = float(userCfgRow["multiplicadorRiesgo"])
                    if userCfgRow.get("filtroHorario") is not None: filtroHorarioVal = bool(userCfgRow["filtroHorario"])
                    if userCfgRow.get("horaInicio"): horaInicioVal = str(userCfgRow["horaInicio"])
                    if userCfgRow.get("horaFin"): horaFinVal = str(userCfgRow["horaFin"])
                    hi2_raw = userCfgRow.get("horaInicio2")
                    hf2_raw = userCfgRow.get("horaFin2")
                    horaInicio2Val = str(hi2_raw).strip() if hi2_raw and str(hi2_raw).strip().lower() not in ["null", "none", "", "nan"] and ":" in str(hi2_raw) else None
                    horaFin2Val = str(hf2_raw).strip() if hf2_raw and str(hf2_raw).strip().lower() not in ["null", "none", "", "nan"] and ":" in str(hf2_raw) else None

                if multiplicadorRiesgo is not None:
                    try:
                        multRiesgoVal = max(0.1, float(multiplicadorRiesgo))
                    except Exception:
                        pass

                allocPct = round(baseRiesgo * multRiesgoVal, 2)

            # Overrides explícitos desde UI de calibración SNIPER (para que el BackTest refleje cambios sin guardar)
            if minConfidence is not None:
                minConfVal = float(minConfidence)
            if minRr is not None:
                minRrVal = float(minRr)
            if maxRr is not None:
                maxRrVal = float(maxRr)
            if usarBreakEven is not None:
                usarBeVal = bool(usarBreakEven)
            if usarTSL is not None:
                usarTslVal = bool(usarTSL)
            if filtroHorario is not None:
                filtroHorarioVal = bool(filtroHorario)
            if hi_q:
                horaInicioVal = hi_q
            if hf_q:
                horaFinVal = hf_q
            if hi2_q is not None:
                horaInicio2Val = hi2_q if (hi2_q and ":" in hi2_q) else None
            if hf2_q is not None:
                horaFin2Val = hf2_q if (hf2_q and ":" in hf2_q) else None

            # 4. Ejecutar BackTest de SNIPER
            btResult = await asyncio.to_thread(
                runSniperBacktest,
                df=df_bt,
                symbol=symbol,
                minConfidence=minConfVal,
                minRr=minRrVal,
                maxRr=maxRrVal,
                initialCapital=accountCap,
                allocationPct=allocPct,
                usarBreakEven=usarBeVal,
                usarTSL=usarTslVal,
                pipSize=pipSz,
                timeframe=timeframe,
                adaptiveCfg=adaptiveCfg,
                filtroHorario=filtroHorarioVal,
                horaInicio=horaInicioVal,
                horaFin=horaFinVal,
                horaInicio2=horaInicio2Val,
                horaFin2=horaFin2Val
            )

            # 5. Niveles estructurales
            structLevels = await asyncio.to_thread(get_structural_levels, df, 40, 120)

            # 6. Formatear velas para la gráfica principal de calibración (últimas 250 velas)
            from backend.core.market_hours import is_market_open_at
            df_live = df.tail(250)
            historyList = []
            for idx, row in df_live.iterrows():
                ts_str = str(idx)
                if hasattr(idx, "strftime"):
                    ts_str = idx.strftime("%Y-%m-%d %H:%M")
                historyList.append({
                    "datetime": ts_str,
                    "open": round(float(row["open"]), 5),
                    "high": round(float(row["high"]), 5),
                    "low": round(float(row["low"]), 5),
                    "close": round(float(row["close"]), 5),
                    "volume": float(row.get("volume", 0.0) or 0.0),
                    "marketOpen": bool(is_market_open_at(symbol, ts_str))
                })
            currentPx = float(df["close"].iloc[-1])

            _store_analysis_cache(cache_key, {
                "df": df.tail(300),
                "adaptiveCfg": adaptiveCfg,
                "pipSz": pipSz,
                "accountCap": accountCap,
                "allocPct": allocPct,
                "multRiesgoVal": multRiesgoVal,
                "btResult": btResult,
                "structLevels": structLevels,
                "historyList": historyList
            })

        # 7. Consultar trades activos en trades para esta cuenta y símbolo (SIEMPRE FRESCO)
        activeTrade = None
        activeTradesList = []
        openTradeRows = []
        if idCuenta:
            openTradeRows = db.execute(text("""
                SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven,
                       margin_used, pnl, openTime, candleTime, status, ticketId
                FROM trades
                WHERE idCuenta = :idc
                  AND strategy = 'SNIPER'
                  AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                  AND status = 'OPEN'
                ORDER BY idTrade ASC
            """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()
        else:
            openTradeRows = []

        if openTradeRows:
            tradeAccId = openTradeRows[0].get("idCuenta") or idCuenta
            pos_map = get_excent_positions_map(tradeAccId, db) if tradeAccId else {}
            uRow = None
            if tradeAccId:
                uRow = db.execute(text("""
                    SELECT usarBreakEven, usarTSL FROM userSNIPER
                    WHERE idCuenta = :idc AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR symbol = :sym) AND borrado = 0
                    LIMIT 1
                """), {"idc": tradeAccId, "sym": symbol}).mappings().fetchone()
            if not uRow:
                uRow = db.execute(text("""
                    SELECT usarBreakEven, usarTSL FROM userSNIPER
                    WHERE (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR symbol = :sym) AND borrado = 0
                    ORDER BY id DESC LIMIT 1
                """), {"sym": symbol}).mappings().fetchone()

            hasBeCfg = bool(uRow["usarBreakEven"]) if (uRow and uRow.get("usarBreakEven") is not None) else False
            hasTslCfg = bool(uRow["usarTSL"]) if (uRow and uRow.get("usarTSL") is not None) else False

            totalSize = 0.0
            totalMargin = 0.0
            totalPnl = 0.0
            weightedEntrySum = 0.0
            ticketIds = []

            for row in openTradeRows:
                rDir = str(row["direction"] or "LARGO").upper()
                rIsLong = "LARG" in rDir or "BUY" in rDir
                rEntryPx = float(row["entryPrice"] or currentPx)
                rSl = float(row["stopLoss"]) if row.get("stopLoss") is not None else None
                rTp = float(row["takeProfit"]) if row.get("takeProfit") is not None else None
                rIsBe = bool(row.get("isBreakEven", 0))
                rSize = float(row["size"] or 0.0)
                rMargin = float(row["margin_used"] or 0.0)

                tkt_str = str(row.get("ticketId") or "").strip()
                if tkt_str:
                    ticketIds.append(tkt_str)

                ex_pos = pos_map.get(tkt_str) if (pos_map and tkt_str) else None
                if ex_pos:
                    if ex_pos.get("currentPrice"):
                        currentPx = float(ex_pos["currentPrice"])
                    rPnl = round(float(ex_pos.get("netProfit", 0.0)), 2)
                    if ex_pos.get("marginRequired") is not None and ex_pos["marginRequired"] > 0:
                        rMargin = float(ex_pos["marginRequired"])
                    mov = round(currentPx - rEntryPx, 6) if rIsLong else round(rEntryPx - currentPx, 6)
                    rPips = round(mov / pipSz, 1) if pipSz > 0 else 0.0
                else:
                    fx_px_bo = get_forex_live_price(symbol, idCuenta=idCuenta, db=db)
                    eval_px_bo = float(fx_px_bo) if (fx_px_bo is not None and float(fx_px_bo) > 0) else currentPx
                    rPnl, rPips, _, _ = calculate_unrealized_pnl(
                        symbol=symbol,
                        direction=rDir,
                        entry_price=rEntryPx,
                        current_price=eval_px_bo,
                        size=rSize,
                        pip_size=pipSz
                    )

                rHasBe = hasBeCfg or rIsBe
                rBeTrigger = None
                if rHasBe and rTp and rEntryPx:
                    rBeTrigger = rEntryPx + (rTp - rEntryPx) * 0.50 if rIsLong else rEntryPx - (rEntryPx - rTp) * 0.50
                rBePrice = (rEntryPx if rIsBe else rBeTrigger) if rHasBe else None

                rHasTsl = hasTslCfg
                rTslVal = None
                if rHasTsl:
                    atrVal = float((df["high"].tail(14) - df["low"].tail(14)).mean()) if len(df) >= 14 else (rEntryPx * 0.005)
                    slDist = atrVal * float(adaptiveCfg.get("slAtrMult", 1.5) if adaptiveCfg else 1.5)

                    # Anclar TSL al extremo más favorable alcanzado desde la apertura: solo avanza hacia el TP y nunca retrocede
                    dt_val_open = row["openTime"] or row["candleTime"]
                    df_trade = None
                    if dt_val_open is not None and hasattr(df.index, "__ge__"):
                        try:
                            ts_open = pd.to_datetime(dt_val_open)
                            df_idx = df.index.tz_localize(None) if (hasattr(df.index, "tz") and df.index.tz is not None) else df.index
                            df_trade = df[df_idx >= ts_open]
                        except Exception:
                            df_trade = None

                    if df_trade is None or len(df_trade) == 0:
                        df_trade = df.tail(1)

                    if rIsLong:
                        bestHigh = max(float(df_trade["high"].max()), currentPx) if len(df_trade) > 0 else currentPx
                        candidateTsl = round(bestHigh - slDist, 5)
                        if rTp is not None:
                            candidateTsl = min(candidateTsl, rTp)
                        # Solo avanza hacia el TP (hacia arriba) y nunca retrocede por debajo del SL
                        rTslVal = max(rSl, candidateTsl) if rSl is not None else candidateTsl
                    else:
                        bestLow = min(float(df_trade["low"].min()), currentPx) if len(df_trade) > 0 else currentPx
                        candidateTsl = round(bestLow + slDist, 5)
                        if rTp is not None:
                            candidateTsl = max(candidateTsl, rTp)
                        # Solo avanza hacia el TP (hacia abajo) y nunca retrocede por encima del SL
                        rTslVal = min(rSl, candidateTsl) if rSl is not None else candidateTsl

                dt_val = row["openTime"] or row["candleTime"]

                itemTrade = {
                    "idTrade": row["idTrade"],
                    "symbol": symbol,
                    "direction": rDir,
                    "isLong": rIsLong,
                    "entryPrice": rEntryPx,
                    "currentPrice": currentPx,
                    "stopLoss": rSl,
                    "takeProfit": rTp,
                    "isBreakEven": rIsBe,
                    "hasBe": rHasBe,
                    "bePrice": rBePrice,
                    "beTrigger": rBeTrigger,
                    "hasTsl": rHasTsl,
                    "tslPrice": rTslVal,
                    "tpPnlUsd": _calc_target_pnl_usd(symbol, rDir, rEntryPx, rTp, rSize, pipSz),
                    "slPnlUsd": _calc_target_pnl_usd(symbol, rDir, rEntryPx, rSl, rSize, pipSz),
                    "tslPnlUsd": _calc_target_pnl_usd(symbol, rDir, rEntryPx, rTslVal, rSize, pipSz),
                    "size": rSize,
                    "margin": rMargin,
                    "pnl": round(rPnl, 2),
                    "pips": round(rPips, 1),
                    "openTime": dt_val.strftime("%Y-%m-%d %H:%M") if hasattr(dt_val, "strftime") else str(dt_val or ""),
                    "ticketId": tkt_str
                }
                activeTradesList.append(itemTrade)

                totalSize += rSize
                totalMargin += rMargin
                totalPnl += rPnl
                weightedEntrySum += (rEntryPx * rSize)

            # Trade consolidado resumen (activeTrade)
            leadTrade = activeTradesList[0]
            avgEntryPx = round(weightedEntrySum / totalSize, 5) if totalSize > 0 else leadTrade["entryPrice"]
            activeTrade = dict(leadTrade)
            activeTrade["size"] = totalSize
            activeTrade["margin"] = round(totalMargin, 2)
            activeTrade["pnl"] = round(totalPnl, 2)
            activeTrade["entryPrice"] = avgEntryPx
            activeTrade["ticketId"] = ", ".join(ticketIds)
            activeTrade["subOrdersCount"] = len(activeTradesList)

        return {
            "status": "success",
            "symbol": symbol,
            "timeframe": timeframe,
            "currentPrice": currentPx,
            "initialCapital": accountCap,
            "allocationPct": allocPct,
            "multiplicadorRiesgo": multRiesgoVal,
            "history": historyList,
            "backtest": None if live_only else btResult,
            "structuralLevels": structLevels,
            "adaptiveConfig": adaptiveCfg,
            "activeTrade": activeTrade,
            "activeTrades": activeTradesList
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en getSniperAnalysis para {symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/sniper/optimize/{symbol:path}")
async def optimizeSniperSymbolEndpoint(
    symbol: str,
    idCuenta: Optional[int] = None,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """
    Ejecuta el proceso autónomo de optimización y parametrización adaptativa
    para la emisora especificada (evalúa 5min, 15min, 30min, 1h, confianza, R:R, BE, TSL y mejor horario).
    Persiste la combinación óptima directamente en la base de datos (userSNIPER y symbolstrategyconfig).
    """
    try:
        from urllib.parse import unquote
        from backend.services.microSniperOptimizer import optimizeSingleSniperSymbol

        symbol = unquote(unquote(str(symbol or ""))).strip()
        if not symbol:
            raise HTTPException(status_code=400, detail="Símbolo no proporcionado")

        result = await asyncio.to_thread(
            optimizeSingleSniperSymbol,
            dbSession=db,
            symbol=symbol,
            idCuenta=idCuenta,
            applyToDb=True
        )
        return result
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en optimizeSniperSymbolEndpoint para {symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/sniper/optimize-all")
async def optimizeAllSniperSymbolsEndpoint() -> Dict[str, Any]:
    """
    Ejecuta la calibración global de todas las emisoras activas en SNIPER en segundo plano.
    """
    try:
        from backend.services.microSniperOptimizer import optimizeAllSniperSymbols
        result = await asyncio.to_thread(optimizeAllSniperSymbols)
        return result
    except Exception as e:
        logger.error(f"Error en optimizeAllSniperSymbolsEndpoint: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/sniper/optimal-config/{symbol:path}")
def getSniperOptimalConfigEndpoint(
    symbol: str,
    idCuenta: Optional[int] = None,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """
    Devuelve la configuración óptima almacenada en base de datos para una emisora en SNIPER.
    """
    try:
        from urllib.parse import unquote
        from backend.services.microSniper import getAdaptiveConfigForSymbol

        symbol = unquote(unquote(str(symbol or ""))).strip()
        adaptive = getAdaptiveConfigForSymbol(db, symbol)

        userCfg = {}
        if idCuenta:
            row = db.execute(text("""
                SELECT Temporalidad, minConfidence, minRr, maxRr, usarBreakEven, usarTSL,
                       filtroHorario, horaInicio, horaFin, horaInicio2, horaFin2, multiplicadorRiesgo
                FROM userSNIPER
                WHERE idCuenta = :idc AND symbol = :sym
                LIMIT 1
            """), {"idc": idCuenta, "sym": symbol}).mappings().fetchone()
            if row:
                userCfg = dict(row)

        return {
            "status": "success",
            "symbol": symbol,
            "adaptiveConfig": adaptive,
            "userConfig": userCfg
        }
    except Exception as e:
        logger.error(f"Error en getSniperOptimalConfigEndpoint para {symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


class MarcarRevisadaPayload(BaseModel):
    strategy: str  # 'RATIO', 'CART' / 'RIDER', 'SNIPER'
    id: int


@router.post("/recommendations/marcar-revisada")
def marcar_recomendacion_revisada(payload: MarcarRevisadaPayload, db: Session = Depends(get_db)):
    """
    Transiciona una recomendación del optimizador de 'NUEVA' a 'REVISADA' al ser inspeccionada
    o configurada por el trader.
    """
    try:
        strat = payload.strategy.upper().strip()
        if "RATIO" in strat:
            item = db.query(UserRatio).filter(UserRatio.id == payload.id).first()
        elif "CART" in strat or "RIDER" in strat:
            item = db.query(UserCart).filter(UserCart.id == payload.id).first()
        elif "SNIPER" in strat:
            item = db.query(UserSniper).filter(UserSniper.id == payload.id).first()
        else:
            raise HTTPException(status_code=400, detail=f"Estrategia '{payload.strategy}' no soportada")

        if not item:
            raise HTTPException(status_code=404, detail="Registro de recomendación no encontrado")

        if getattr(item, "estadoRecomendacion", None) == "NUEVA":
            item.estadoRecomendacion = "REVISADA"
            db.commit()
            db.refresh(item)
            logger.info(f"Recomendación #{payload.id} en {strat} marcada como REVISADA")

        return {
            "status": "success",
            "id": item.id,
            "strategy": strat,
            "estadoRecomendacion": getattr(item, "estadoRecomendacion", "REVISADA")
        }
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        logger.error(f"Error al marcar recomendación revisada: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# =========================================================================
# COPIAR PARAMETRIZACIONES DE ESTRATEGIAS ENTRE CUENTAS
# =========================================================================

@router.get("/estrategias/usuarios-origen")
def getUsuariosOrigen(db: Session = Depends(get_db)):
    """
    Obtiene la lista de usuarios activos para el combo de usuario en la modal de copia,
    ordenados alfabéticamente por su nombre.
    """
    try:
        users = db.query(Usuario).filter(Usuario.status == 1).order_by(Usuario.nombre.asc()).all()
        return [
            {
                "idUsuario": u.idUsuario,
                "nombre": f"{u.nombre} {u.apellidoPaterno or ''}".strip(),
                "username": u.username
            }
            for u in users
        ]
    except Exception as e:
        logger.error(f"Error al obtener usuarios origen: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/estrategias/cuentas-usuario/{idUsuario}")
def getCuentasUsuario(idUsuario: int, excludeAccountId: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Obtiene las cuentas activas asociadas al usuario especificado,
    ordenadas alfabéticamente por el nombre de la cuenta.
    Permite opcionalmente excluir la cuenta destino activa.
    """
    try:
        if excludeAccountId:
            query = text("""
                SELECT c.idCuenta, c.Nombre as nombreCuenta
                FROM usuarioCuenta uc
                JOIN cuenta c ON uc.idCuenta = c.idCuenta
                WHERE uc.idUsuario = :idUsuario AND uc.activo = 1 AND c.Activo = 1
                  AND c.idCuenta != :excludeId
                ORDER BY c.Nombre ASC
            """)
            rows = db.execute(query, {"idUsuario": idUsuario, "excludeId": excludeAccountId}).fetchall()
        else:
            query = text("""
                SELECT c.idCuenta, c.Nombre as nombreCuenta
                FROM usuarioCuenta uc
                JOIN cuenta c ON uc.idCuenta = c.idCuenta
                WHERE uc.idUsuario = :idUsuario AND uc.activo = 1 AND c.Activo = 1
                ORDER BY c.Nombre ASC
            """)
            rows = db.execute(query, {"idUsuario": idUsuario}).fetchall()

        return [
            {
                "idCuenta": r[0],
                "nombreCuenta": str(r[1] or "").strip(),
                "label": str(r[1] or "").strip()
            }
            for r in rows
        ]
    except Exception as e:
        logger.error(f"Error al obtener cuentas del usuario {idUsuario}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/estrategias/cuentas-origen/{idUsuario}")
def getCuentasOrigen(idUsuario: int, db: Session = Depends(get_db)):
    """
    Obtiene las cuentas activas que no pertenecen al usuario especificado,
    ordenadas alfabéticamente por el nombre de la cuenta.
    """
    try:
        userAccountRows = db.execute(
            text("SELECT idCuenta FROM usuarioCuenta WHERE idUsuario = :idUsuario AND activo = 1"),
            {"idUsuario": idUsuario}
        ).fetchall()
        userAccountIds = [r[0] for r in userAccountRows]

        if userAccountIds:
            query = text("""
                SELECT c.idCuenta, c.Nombre as nombreCuenta, COALESCE(u.nombre, '') as nombreUsuario
                FROM cuenta c
                LEFT JOIN usuarioCuenta uc ON c.idCuenta = uc.idCuenta AND uc.activo = 1
                LEFT JOIN usuario u ON uc.idUsuario = u.idUsuario
                WHERE c.Activo = 1 AND c.idCuenta NOT IN :excludeIds
                ORDER BY c.Nombre ASC
            """)
            rows = db.execute(query, {"excludeIds": tuple(userAccountIds)}).fetchall()
        else:
            query = text("""
                SELECT c.idCuenta, c.Nombre as nombreCuenta, COALESCE(u.nombre, '') as nombreUsuario
                FROM cuenta c
                LEFT JOIN usuarioCuenta uc ON c.idCuenta = uc.idCuenta AND uc.activo = 1
                LEFT JOIN usuario u ON uc.idUsuario = u.idUsuario
                WHERE c.Activo = 1
                ORDER BY c.Nombre ASC
            """)
            rows = db.execute(query).fetchall()
        for r in rows:
            nombreCuenta = str(r[1] or "").strip()
            nombreUsuario = str(r[2] or "").strip()
            label = f"{nombreCuenta} ({nombreUsuario})" if nombreUsuario else nombreCuenta
            result.append({
                "idCuenta": r[0],
                "nombreCuenta": nombreCuenta,
                "nombreUsuario": nombreUsuario,
                "label": label
            })
        return result
    except Exception as e:
        logger.error(f"Error al obtener cuentas origen: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/estrategias/items-cuenta/{estrategia}/{idCuenta}")
def getItemsCuentaEstrategia(estrategia: str, idCuenta: int, db: Session = Depends(get_db)):
    """
    Obtiene los items/pares configurados en la cuenta origen para la estrategia indicada.
    """
    try:
        strat = (estrategia or "").strip().upper()
        items = []
        if strat in ["RATIOS", "RATIO"]:
            rows = db.query(UserRatio).filter(
                UserRatio.idCuenta == idCuenta,
                (UserRatio.borrado == False) | (UserRatio.borrado == None)
            ).order_by(UserRatio.numerador.asc(), UserRatio.denominador.asc()).all()
            for r in rows:
                itemStr = f"{r.numerador} / {r.denominador}"
                if itemStr not in items:
                    items.append(itemStr)
        elif strat in ["CART", "RIDER"]:
            rows = db.query(UserCart).filter(
                UserCart.idCuenta == idCuenta,
                (UserCart.borrado == False) | (UserCart.borrado == None)
            ).order_by(UserCart.symbol.asc()).all()
            for r in rows:
                sym = str(r.symbol or "").strip()
                if sym and sym not in items:
                    items.append(sym)
        elif strat == "SNIPER":
            rows = db.query(UserSniper).filter(
                UserSniper.idCuenta == idCuenta,
                (UserSniper.borrado == False) | (UserSniper.borrado == None)
            ).order_by(UserSniper.symbol.asc()).all()
            for r in rows:
                sym = str(r.symbol or "").strip()
                if sym and sym not in items:
                    items.append(sym)
        elif strat in ["BREAKOUT", "BREAKOUTNY"]:
            rows = db.query(UserBreakout).filter(
                UserBreakout.idCuenta == idCuenta,
                (UserBreakout.borrado == False) | (UserBreakout.borrado == None)
            ).order_by(UserBreakout.symbol.asc()).all()
            for r in rows:
                sym = str(r.symbol or "").strip()
                if sym and sym not in items:
                    items.append(sym)
        elif strat in ["SILVERBULLET", "SILVER_BULLET"]:
            rows = db.query(UserSilverBullet).filter(
                UserSilverBullet.idCuenta == idCuenta,
                (UserSilverBullet.borrado == False) | (UserSilverBullet.borrado == None)
            ).order_by(UserSilverBullet.symbol.asc()).all()
            for r in rows:
                sym = str(r.symbol or "").strip()
                if sym and sym not in items:
                    items.append(sym)
        elif strat == "QTREND":
            rows = db.query(UserQTrend).filter(
                UserQTrend.idCuenta == idCuenta,
                (UserQTrend.borrado == False) | (UserQTrend.borrado == None)
            ).order_by(UserQTrend.symbol.asc()).all()
            for r in rows:
                sym = str(r.symbol or "").strip()
                if sym and sym not in items:
                    items.append(sym)
        elif strat == "ICHIMOKU":
            rows = db.query(UserIchimoku).filter(
                UserIchimoku.idCuenta == idCuenta,
                (UserIchimoku.borrado == False) | (UserIchimoku.borrado == None)
            ).order_by(UserIchimoku.symbol.asc()).all()
            for r in rows:
                sym = str(r.symbol or "").strip()
                if sym and sym not in items:
                    items.append(sym)
        elif strat in ("VWAP", "PATRON4H", "SPEEDBOT", "SWING4H", "PENDULUM", "SWEEP", "FIBONACCI"):
            tbl_map = {"VWAP": "userVWAP", "PATRON4H": "userPATRON4H", "SPEEDBOT": "userSPEEDBOT", "SWING4H": "userSWING4H", "PENDULUM": "userPENDULUM", "SWEEP": "userSWEEP", "FIBONACCI": "userFIBONACCI"}
            tbl_q = tbl_map[strat]
            rows = db.execute(text(f"""
                SELECT DISTINCT symbol FROM `{tbl_q}`
                WHERE idCuenta = :idc AND (borrado = 0 OR borrado IS NULL)
                ORDER BY symbol ASC
            """), {"idc": idCuenta}).fetchall()
            for r in rows:
                sym = str(r[0] or "").strip()
                if sym and sym not in items:
                    items.append(sym)
        else:
            raise HTTPException(status_code=400, detail=f"Estrategia '{estrategia}' no soportada")

        return items
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al obtener items de cuenta para estrategia: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


class CopiarParametrizacionesRequest(BaseModel):
    idCuentaOrigen: int = Field(..., description="ID de la cuenta origen")
    idCuentaDestino: int = Field(..., description="ID de la cuenta destino")
    idUsuarioDestino: int = Field(..., description="ID del usuario destino")
    estrategia: str = Field(..., description="Estrategia: RATIOS, CART, SNIPER")
    items: List[str] = Field(..., description="Lista de items a copiar")


@router.post("/estrategias/copiar-parametrizaciones")
def copiarParametrizacionesEstrategia(payload: CopiarParametrizacionesRequest, db: Session = Depends(get_db)):
    """
    Copia las parametrizaciones de los items seleccionados desde la cuenta origen a la cuenta destino:
    - Si el destino tiene posiciones abiertas (status = 'OPEN') en trades para ese item, NO se copia/sobreescribe.
    - Si el item no existe en la cuenta destino, se inserta con el siguiente ID autonumérico.
    - Si ya existe en la cuenta destino, se sobreescriben sus parametrizaciones conservando el ID existente.
    - Solo se copian las parametrizaciones.
    """
    try:
        strat = (payload.estrategia or "").strip().upper()
        copiedCount = 0
        updatedCount = 0
        insertedCount = 0
        omittedItems = []

        if strat in ["RATIOS", "RATIO"]:
            for itemStr in payload.items:
                if " / " in itemStr:
                    parts = itemStr.split(" / ")
                elif " - " in itemStr:
                    parts = itemStr.split(" - ")
                elif "/" in itemStr:
                    parts = itemStr.split("/")
                else:
                    continue
                if len(parts) != 2:
                    continue
                num = parts[0].strip()
                den = parts[1].strip()

                # Validar si el destino tiene posiciones abiertas en trades
                s1 = f"{num} - {den}"
                s2 = f"{den} - {num}"
                s3 = f"{num.replace('/', '')} - {den.replace('/', '')}"
                s4 = f"{den.replace('/', '')} - {num.replace('/', '')}"
                s5 = f"{num}/{den}"
                s6 = f"{den}/{num}"

                openTradesCount = db.execute(text("""
                    SELECT COUNT(*) FROM trades
                    WHERE idCuenta = :idc
                      AND TRIM(REPLACE(setup, ' Cobertura', '')) IN (:s1, :s2, :s3, :s4, :s5, :s6)
                      AND status = 'OPEN'
                """), {
                    "idc": payload.idCuentaDestino,
                    "s1": s1, "s2": s2, "s3": s3, "s4": s4, "s5": s5, "s6": s6
                }).scalar() or 0

                if openTradesCount > 0:
                    logger.warning(
                        f"Omitiendo copia de ratio {itemStr} a cuenta #{payload.idCuentaDestino}: "
                        f"tiene {openTradesCount} posición(es) abierta(s)."
                    )
                    omittedItems.append(itemStr)
                    continue

                sourceRow = db.query(UserRatio).filter(
                    UserRatio.idCuenta == payload.idCuentaOrigen,
                    UserRatio.numerador == num,
                    UserRatio.denominador == den
                ).first()
                if not sourceRow:
                    continue

                destRow = db.query(UserRatio).filter(
                    UserRatio.idCuenta == payload.idCuentaDestino,
                    UserRatio.numerador == num,
                    UserRatio.denominador == den
                ).first()

                if destRow:
                    destRow.Temporalidad = sourceRow.Temporalidad
                    destRow.periodo = sourceRow.periodo
                    destRow.EMARapida = sourceRow.EMARapida
                    destRow.EMALenta = sourceRow.EMALenta
                    destRow.operar = sourceRow.operar
                    destRow.cierreDivergencia = sourceRow.cierreDivergencia
                    destRow.tipoCierre = sourceRow.tipoCierre
                    destRow.umbralDiferencia = sourceRow.umbralDiferencia
                    destRow.salirBreakeven = sourceRow.salirBreakeven
                    destRow.tipoEntrada = sourceRow.tipoEntrada
                    destRow.accionCierre = sourceRow.accionCierre
                    destRow.fixedMinA = sourceRow.fixedMinA
                    destRow.fixedMaxA = sourceRow.fixedMaxA
                    destRow.fixedMinB = sourceRow.fixedMinB
                    destRow.fixedMaxB = sourceRow.fixedMaxB
                    destRow.createdAt = sourceRow.createdAt
                    destRow.origen = sourceRow.origen
                    destRow.estadoRecomendacion = sourceRow.estadoRecomendacion
                    destRow.fechaRecomendacion = sourceRow.fechaRecomendacion
                    destRow.borrado = False
                    updatedCount += 1
                else:
                    newRow = UserRatio(
                        idUsuario=payload.idUsuarioDestino,
                        idCuenta=payload.idCuentaDestino,
                        numerador=num,
                        denominador=den,
                        Temporalidad=sourceRow.Temporalidad,
                        periodo=sourceRow.periodo,
                        EMARapida=sourceRow.EMARapida,
                        EMALenta=sourceRow.EMALenta,
                        operar=sourceRow.operar,
                        cierreDivergencia=sourceRow.cierreDivergencia,
                        tipoCierre=sourceRow.tipoCierre,
                        umbralDiferencia=sourceRow.umbralDiferencia,
                        salirBreakeven=sourceRow.salirBreakeven,
                        tipoEntrada=sourceRow.tipoEntrada,
                        accionCierre=sourceRow.accionCierre,
                        fixedMinA=sourceRow.fixedMinA,
                        fixedMaxA=sourceRow.fixedMaxA,
                        fixedMinB=sourceRow.fixedMinB,
                        fixedMaxB=sourceRow.fixedMaxB,
                        createdAt=sourceRow.createdAt,
                        origen=sourceRow.origen,
                        estadoRecomendacion=sourceRow.estadoRecomendacion,
                        fechaRecomendacion=sourceRow.fechaRecomendacion,
                        borrado=False
                    )
                    db.add(newRow)
                    insertedCount += 1
                copiedCount += 1

        elif strat in ["CART", "RIDER"]:
            for itemStr in payload.items:
                sym = itemStr.strip()
                if not sym:
                    continue

                # Validar si el destino tiene posiciones abiertas en trades
                openTradesCount = db.execute(text("""
                    SELECT COUNT(*) FROM trades
                    WHERE idCuenta = :idc
                      AND (strategy = 'RIDER' OR strategy LIKE '%CART%')
                      AND (symbol = :sym OR setup = :sym)
                      AND status = 'OPEN'
                """), {"idc": payload.idCuentaDestino, "sym": sym}).scalar() or 0

                if openTradesCount > 0:
                    logger.warning(
                        f"Omitiendo copia de CART {sym} a cuenta #{payload.idCuentaDestino}: "
                        f"tiene {openTradesCount} posición(es) abierta(s)."
                    )
                    omittedItems.append(sym)
                    continue

                sourceRow = db.query(UserCart).filter(
                    UserCart.idCuenta == payload.idCuentaOrigen,
                    UserCart.symbol == sym
                ).first()
                if not sourceRow:
                    continue

                destRow = db.query(UserCart).filter(
                    UserCart.idCuenta == payload.idCuentaDestino,
                    UserCart.symbol == sym
                ).first()

                if destRow:
                    destRow.Temporalidad = sourceRow.Temporalidad
                    destRow.periodo = sourceRow.periodo
                    destRow.EMARapida = sourceRow.EMARapida
                    destRow.EMALenta = sourceRow.EMALenta
                    destRow.carWindow = sourceRow.carWindow
                    destRow.emaSugerida = sourceRow.emaSugerida
                    destRow.carMultiplier = sourceRow.carMultiplier
                    destRow.tipoCierre = sourceRow.tipoCierre
                    destRow.umbralDiferencia = sourceRow.umbralDiferencia
                    destRow.salirBreakeven = sourceRow.salirBreakeven
                    destRow.tipoEntrada = sourceRow.tipoEntrada
                    destRow.accionCierre = sourceRow.accionCierre
                    destRow.filtroHorario = sourceRow.filtroHorario
                    destRow.horaInicio = sourceRow.horaInicio
                    destRow.horaFin = sourceRow.horaFin
                    destRow.usarTSL = sourceRow.usarTSL
                    destRow.fixedMin = sourceRow.fixedMin
                    destRow.fixedMax = sourceRow.fixedMax
                    destRow.createdAt = sourceRow.createdAt
                    destRow.operar = sourceRow.operar
                    destRow.origen = sourceRow.origen
                    destRow.borrado = False
                    updatedCount += 1
                else:
                    newRow = UserCart(
                        idUsuario=payload.idUsuarioDestino,
                        idCuenta=payload.idCuentaDestino,
                        symbol=sym,
                        Temporalidad=sourceRow.Temporalidad,
                        periodo=sourceRow.periodo,
                        EMARapida=sourceRow.EMARapida,
                        EMALenta=sourceRow.EMALenta,
                        carWindow=sourceRow.carWindow,
                        emaSugerida=sourceRow.emaSugerida,
                        carMultiplier=sourceRow.carMultiplier,
                        operar=sourceRow.operar,
                        tipoCierre=sourceRow.tipoCierre,
                        umbralDiferencia=sourceRow.umbralDiferencia,
                        salirBreakeven=sourceRow.salirBreakeven,
                        tipoEntrada=sourceRow.tipoEntrada,
                        accionCierre=sourceRow.accionCierre,
                        filtroHorario=sourceRow.filtroHorario,
                        horaInicio=sourceRow.horaInicio,
                        horaFin=sourceRow.horaFin,
                        usarTSL=sourceRow.usarTSL,
                        fixedMin=sourceRow.fixedMin,
                        fixedMax=sourceRow.fixedMax,
                        createdAt=sourceRow.createdAt,
                        origen=sourceRow.origen,
                        borrado=False
                    )
                    db.add(newRow)
                    insertedCount += 1
                copiedCount += 1

        elif strat == "SNIPER":
            for itemStr in payload.items:
                sym = itemStr.strip()
                if not sym:
                    continue

                # Validar si el destino tiene posiciones abiertas en trades
                openTradesCount = db.execute(text("""
                    SELECT COUNT(*) FROM trades
                    WHERE idCuenta = :idc
                      AND strategy = 'SNIPER'
                      AND (symbol = :sym OR setup = :sym)
                      AND status = 'OPEN'
                """), {"idc": payload.idCuentaDestino, "sym": sym}).scalar() or 0

                if openTradesCount > 0:
                    logger.warning(
                        f"Omitiendo copia de SNIPER {sym} a cuenta #{payload.idCuentaDestino}: "
                        f"tiene {openTradesCount} posición(es) abierta(s)."
                    )
                    omittedItems.append(sym)
                    continue

                sourceRow = db.query(UserSniper).filter(
                    UserSniper.idCuenta == payload.idCuentaOrigen,
                    UserSniper.symbol == sym
                ).first()
                if not sourceRow:
                    continue

                destRow = db.query(UserSniper).filter(
                    UserSniper.idCuenta == payload.idCuentaDestino,
                    UserSniper.symbol == sym
                ).first()

                if destRow:
                    destRow.Temporalidad = sourceRow.Temporalidad
                    destRow.periodo = sourceRow.periodo
                    destRow.minConfidence = sourceRow.minConfidence
                    destRow.minRr = sourceRow.minRr
                    destRow.maxRr = sourceRow.maxRr
                    destRow.accionCierre = sourceRow.accionCierre
                    destRow.tipoCierre = sourceRow.tipoCierre
                    destRow.usarBreakEven = sourceRow.usarBreakEven
                    destRow.usarTSL = sourceRow.usarTSL
                    destRow.filtroHorario = sourceRow.filtroHorario
                    destRow.horaInicio = sourceRow.horaInicio
                    destRow.horaFin = sourceRow.horaFin
                    destRow.horaInicio2 = sourceRow.horaInicio2
                    destRow.horaFin2 = sourceRow.horaFin2
                    destRow.multiplicadorRiesgo = sourceRow.multiplicadorRiesgo
                    destRow.createdAt = sourceRow.createdAt
                    destRow.operar = sourceRow.operar
                    destRow.estadoRecomendacion = sourceRow.estadoRecomendacion
                    destRow.fechaRecomendacion = sourceRow.fechaRecomendacion
                    destRow.origen = sourceRow.origen
                    destRow.borrado = False
                    updatedCount += 1
                else:
                    newRow = UserSniper(
                        idUsuario=payload.idUsuarioDestino,
                        idCuenta=payload.idCuentaDestino,
                        symbol=sym,
                        Temporalidad=sourceRow.Temporalidad,
                        periodo=sourceRow.periodo,
                        minConfidence=sourceRow.minConfidence,
                        minRr=sourceRow.minRr,
                        maxRr=sourceRow.maxRr,
                        operar=sourceRow.operar,
                        accionCierre=sourceRow.accionCierre,
                        tipoCierre=sourceRow.tipoCierre,
                        usarBreakEven=sourceRow.usarBreakEven,
                        usarTSL=sourceRow.usarTSL,
                        filtroHorario=sourceRow.filtroHorario,
                        horaInicio=sourceRow.horaInicio,
                        horaFin=sourceRow.horaFin,
                        horaInicio2=sourceRow.horaInicio2,
                        horaFin2=sourceRow.horaFin2,
                        multiplicadorRiesgo=sourceRow.multiplicadorRiesgo,
                        createdAt=sourceRow.createdAt,
                        estadoRecomendacion=sourceRow.estadoRecomendacion,
                        fechaRecomendacion=sourceRow.fechaRecomendacion,
                        origen=sourceRow.origen,
                        borrado=False
                    )
                    db.add(newRow)
                    insertedCount += 1
                copiedCount += 1
        elif strat in ["BREAKOUT", "BREAKOUTNY"]:
            for itemStr in payload.items:
                sym = itemStr.strip()
                if not sym:
                    continue

                # Validar si el destino tiene posiciones abiertas en trades
                openTradesCount = db.execute(text("""
                    SELECT COUNT(*) FROM trades
                    WHERE idCuenta = :idc
                      AND (strategy = 'BREAKOUT' OR strategy = 'BREAKOUTNY')
                      AND (symbol = :sym OR setup = :sym)
                      AND status = 'OPEN'
                """), {"idc": payload.idCuentaDestino, "sym": sym}).scalar() or 0

                if openTradesCount > 0:
                    logger.warning(
                        f"Omitiendo copia de BREAKOUT {sym} a cuenta #{payload.idCuentaDestino}: "
                        f"tiene {openTradesCount} posición(es) abierta(s)."
                    )
                    omittedItems.append(sym)
                    continue

                sourceRow = db.query(UserBreakout).filter(
                    UserBreakout.idCuenta == payload.idCuentaOrigen,
                    UserBreakout.symbol == sym
                ).first()
                if not sourceRow:
                    continue

                destRow = db.query(UserBreakout).filter(
                    UserBreakout.idCuenta == payload.idCuentaDestino,
                    UserBreakout.symbol == sym
                ).first()

                if destRow:
                    destRow.Temporalidad = sourceRow.Temporalidad
                    destRow.periodo = sourceRow.periodo
                    destRow.sesion = sourceRow.sesion
                    destRow.horaInicio = sourceRow.horaInicio
                    destRow.duracionRangoMin = sourceRow.duracionRangoMin
                    destRow.horaFin = sourceRow.horaFin
                    destRow.minRr = sourceRow.minRr
                    destRow.maxRr = sourceRow.maxRr
                    destRow.accionCierre = sourceRow.accionCierre
                    destRow.tipoCierre = sourceRow.tipoCierre
                    destRow.usarBreakEven = sourceRow.usarBreakEven
                    destRow.usarTSL = sourceRow.usarTSL
                    destRow.usarEma200 = sourceRow.usarEma200
                    destRow.usarImpulseMacd = sourceRow.usarImpulseMacd
                    destRow.cuerpoVelaMin = sourceRow.cuerpoVelaMin
                    destRow.multiplicadorRiesgo = sourceRow.multiplicadorRiesgo
                    destRow.createdAt = sourceRow.createdAt
                    destRow.operar = sourceRow.operar
                    destRow.estadoRecomendacion = sourceRow.estadoRecomendacion
                    destRow.fechaRecomendacion = sourceRow.fechaRecomendacion
                    destRow.origen = sourceRow.origen
                    destRow.borrado = False
                    updatedCount += 1
                else:
                    newRow = UserBreakout(
                        idUsuario=payload.idUsuarioDestino,
                        idCuenta=payload.idCuentaDestino,
                        symbol=sym,
                        Temporalidad=sourceRow.Temporalidad,
                        periodo=sourceRow.periodo,
                        sesion=sourceRow.sesion,
                        horaInicio=sourceRow.horaInicio,
                        duracionRangoMin=sourceRow.duracionRangoMin,
                        horaFin=sourceRow.horaFin,
                        minRr=sourceRow.minRr,
                        maxRr=sourceRow.maxRr,
                        operar=sourceRow.operar,
                        accionCierre=sourceRow.accionCierre,
                        tipoCierre=sourceRow.tipoCierre,
                        usarBreakEven=sourceRow.usarBreakEven,
                        usarTSL=sourceRow.usarTSL,
                        usarEma200=sourceRow.usarEma200,
                        usarImpulseMacd=sourceRow.usarImpulseMacd,
                        cuerpoVelaMin=sourceRow.cuerpoVelaMin,
                        multiplicadorRiesgo=sourceRow.multiplicadorRiesgo,
                        createdAt=sourceRow.createdAt,
                        estadoRecomendacion=sourceRow.estadoRecomendacion,
                        fechaRecomendacion=sourceRow.fechaRecomendacion,
                        origen=sourceRow.origen,
                        borrado=False
                    )
                    db.add(newRow)
                    insertedCount += 1
                copiedCount += 1
        elif strat in ("SILVERBULLET", "SILVER_BULLET"):
            for item in payload.items:
                sym = str(item.get("symbol") if isinstance(item, dict) else (item or "")).strip()
                if not sym:
                    continue
                sourceRow = db.query(UserSilverBullet).filter(
                    UserSilverBullet.idCuenta == payload.idCuentaOrigen,
                    UserSilverBullet.symbol == sym,
                    (UserSilverBullet.borrado == False) | (UserSilverBullet.borrado == None)
                ).first()
                if not sourceRow:
                    continue

                openCheck = db.execute(text("""
                    SELECT 1 FROM trades
                    WHERE idCuenta = :idc AND status = 'OPEN'
                      AND UPPER(strategy) LIKE '%SILVER%'
                      AND (symbol = :sym OR setup = :sym)
                    LIMIT 1
                """), {"idc": payload.idCuentaDestino, "sym": sym}).fetchone()
                if openCheck:
                    omittedItems.append(sym)
                    continue

                destRow = db.query(UserSilverBullet).filter(
                    UserSilverBullet.idCuenta == payload.idCuentaDestino,
                    UserSilverBullet.symbol == sym
                ).first()

                if destRow:
                    destRow.Temporalidad = sourceRow.Temporalidad
                    destRow.periodo = sourceRow.periodo
                    destRow.ventana = sourceRow.ventana
                    destRow.fvgMinPct = sourceRow.fvgMinPct
                    destRow.minAdx = sourceRow.minAdx
                    destRow.minRr = sourceRow.minRr
                    destRow.maxRr = sourceRow.maxRr
                    destRow.usarFiltroHtf = sourceRow.usarFiltroHtf
                    destRow.accionCierre = sourceRow.accionCierre
                    destRow.tipoCierre = sourceRow.tipoCierre
                    destRow.usarBreakEven = sourceRow.usarBreakEven
                    destRow.usarTSL = sourceRow.usarTSL
                    destRow.multiplicadorRiesgo = sourceRow.multiplicadorRiesgo
                    destRow.operar = sourceRow.operar
                    destRow.origen = sourceRow.origen
                    destRow.estadoRecomendacion = sourceRow.estadoRecomendacion
                    destRow.fechaRecomendacion = sourceRow.fechaRecomendacion
                    destRow.borrado = False
                    updatedCount += 1
                else:
                    newRow = UserSilverBullet(
                        idUsuario=payload.idUsuarioDestino,
                        idCuenta=payload.idCuentaDestino,
                        symbol=sym,
                        Temporalidad=sourceRow.Temporalidad,
                        periodo=sourceRow.periodo,
                        ventana=sourceRow.ventana,
                        fvgMinPct=sourceRow.fvgMinPct,
                        minAdx=sourceRow.minAdx,
                        minRr=sourceRow.minRr,
                        maxRr=sourceRow.maxRr,
                        usarFiltroHtf=sourceRow.usarFiltroHtf,
                        operar=sourceRow.operar,
                        accionCierre=sourceRow.accionCierre,
                        tipoCierre=sourceRow.tipoCierre,
                        usarBreakEven=sourceRow.usarBreakEven,
                        usarTSL=sourceRow.usarTSL,
                        multiplicadorRiesgo=sourceRow.multiplicadorRiesgo,
                        origen=sourceRow.origen,
                        estadoRecomendacion=sourceRow.estadoRecomendacion,
                        fechaRecomendacion=sourceRow.fechaRecomendacion,
                        borrado=False
                    )
                    db.add(newRow)
                    insertedCount += 1
                copiedCount += 1
        elif strat == "QTREND":
            for item in payload.items:
                sym = str(item.get("symbol") if isinstance(item, dict) else (item or "")).strip()
                if not sym:
                    continue
                sourceRow = db.query(UserQTrend).filter(
                    UserQTrend.idCuenta == payload.idCuentaOrigen,
                    UserQTrend.symbol == sym,
                    (UserQTrend.borrado == False) | (UserQTrend.borrado == None)
                ).first()
                if not sourceRow:
                    continue
                openCheck = db.execute(text("""
                    SELECT 1 FROM trades
                    WHERE idCuenta = :idc AND status = 'OPEN'
                      AND UPPER(strategy) LIKE '%QTREND%'
                      AND (symbol = :sym OR setup = :sym)
                    LIMIT 1
                """), {"idc": payload.idCuentaDestino, "sym": sym}).fetchone()
                if openCheck:
                    omittedItems.append(sym)
                    continue
                destRow = db.query(UserQTrend).filter(
                    UserQTrend.idCuenta == payload.idCuentaDestino,
                    UserQTrend.symbol == sym
                ).first()
                if destRow:
                    destRow.Temporalidad = sourceRow.Temporalidad
                    destRow.periodo = sourceRow.periodo
                    destRow.supertrendPeriod = sourceRow.supertrendPeriod
                    destRow.supertrendMultiplier = sourceRow.supertrendMultiplier
                    destRow.qtrendFast = sourceRow.qtrendFast
                    destRow.qtrendSlow = sourceRow.qtrendSlow
                    destRow.minRr = sourceRow.minRr
                    destRow.maxCrossAge = sourceRow.maxCrossAge
                    destRow.usarFiltroAtr = sourceRow.usarFiltroAtr
                    destRow.usarTSL = sourceRow.usarTSL
                    destRow.multiplicadorRiesgo = sourceRow.multiplicadorRiesgo
                    destRow.operar = sourceRow.operar
                    destRow.origen = sourceRow.origen
                    destRow.estadoRecomendacion = sourceRow.estadoRecomendacion
                    destRow.fechaRecomendacion = sourceRow.fechaRecomendacion
                    destRow.borrado = False
                    updatedCount += 1
                else:
                    db.add(UserQTrend(
                        idUsuario=payload.idUsuarioDestino,
                        idCuenta=payload.idCuentaDestino,
                        symbol=sym,
                        Temporalidad=sourceRow.Temporalidad,
                        periodo=sourceRow.periodo,
                        supertrendPeriod=sourceRow.supertrendPeriod,
                        supertrendMultiplier=sourceRow.supertrendMultiplier,
                        qtrendFast=sourceRow.qtrendFast,
                        qtrendSlow=sourceRow.qtrendSlow,
                        minRr=sourceRow.minRr,
                        maxCrossAge=sourceRow.maxCrossAge,
                        usarFiltroAtr=sourceRow.usarFiltroAtr,
                        operar=sourceRow.operar,
                        accionCierre=sourceRow.accionCierre,
                        tipoCierre=sourceRow.tipoCierre,
                        usarBreakEven=sourceRow.usarBreakEven,
                        usarTSL=sourceRow.usarTSL,
                        multiplicadorRiesgo=sourceRow.multiplicadorRiesgo,
                        origen=sourceRow.origen,
                        estadoRecomendacion=sourceRow.estadoRecomendacion,
                        fechaRecomendacion=sourceRow.fechaRecomendacion,
                        borrado=False
                    ))
                    insertedCount += 1
                copiedCount += 1
        elif strat == "ICHIMOKU":
            for item in payload.items:
                sym = str(item.get("symbol") if isinstance(item, dict) else (item or "")).strip()
                if not sym:
                    continue
                sourceRow = db.query(UserIchimoku).filter(
                    UserIchimoku.idCuenta == payload.idCuentaOrigen,
                    UserIchimoku.symbol == sym,
                    (UserIchimoku.borrado == False) | (UserIchimoku.borrado == None)
                ).first()
                if not sourceRow:
                    continue
                openCheck = db.execute(text("""
                    SELECT 1 FROM trades
                    WHERE idCuenta = :idc AND status = 'OPEN'
                      AND UPPER(strategy) LIKE '%ICHIMOKU%'
                      AND (symbol = :sym OR setup = :sym)
                    LIMIT 1
                """), {"idc": payload.idCuentaDestino, "sym": sym}).fetchone()
                if openCheck:
                    omittedItems.append(sym)
                    continue
                destRow = db.query(UserIchimoku).filter(
                    UserIchimoku.idCuenta == payload.idCuentaDestino,
                    UserIchimoku.symbol == sym
                ).first()
                if destRow:
                    destRow.Temporalidad = sourceRow.Temporalidad
                    destRow.periodo = sourceRow.periodo
                    destRow.tenkanPeriod = sourceRow.tenkanPeriod
                    destRow.kijunPeriod = sourceRow.kijunPeriod
                    destRow.senkouPeriod = sourceRow.senkouPeriod
                    destRow.displacement = sourceRow.displacement
                    destRow.minRr = sourceRow.minRr
                    destRow.usarFiltroHtf = sourceRow.usarFiltroHtf
                    destRow.usarFiltroBb = sourceRow.usarFiltroBb
                    destRow.accionCierre = sourceRow.accionCierre
                    destRow.tipoCierre = sourceRow.tipoCierre
                    destRow.usarBreakEven = sourceRow.usarBreakEven
                    destRow.usarTSL = sourceRow.usarTSL
                    destRow.multiplicadorRiesgo = sourceRow.multiplicadorRiesgo
                    destRow.operar = sourceRow.operar
                    destRow.origen = sourceRow.origen
                    destRow.estadoRecomendacion = sourceRow.estadoRecomendacion
                    destRow.fechaRecomendacion = sourceRow.fechaRecomendacion
                    destRow.borrado = False
                    updatedCount += 1
                else:
                    db.add(UserIchimoku(
                        idUsuario=payload.idUsuarioDestino,
                        idCuenta=payload.idCuentaDestino,
                        symbol=sym,
                        Temporalidad=sourceRow.Temporalidad,
                        periodo=sourceRow.periodo,
                        tenkanPeriod=sourceRow.tenkanPeriod,
                        kijunPeriod=sourceRow.kijunPeriod,
                        senkouPeriod=sourceRow.senkouPeriod,
                        displacement=sourceRow.displacement,
                        minRr=sourceRow.minRr,
                        usarFiltroHtf=sourceRow.usarFiltroHtf,
                        usarFiltroBb=sourceRow.usarFiltroBb,
                        operar=sourceRow.operar,
                        accionCierre=sourceRow.accionCierre,
                        tipoCierre=sourceRow.tipoCierre,
                        usarBreakEven=sourceRow.usarBreakEven,
                        usarTSL=sourceRow.usarTSL,
                        multiplicadorRiesgo=sourceRow.multiplicadorRiesgo,
                        origen=sourceRow.origen,
                        estadoRecomendacion=sourceRow.estadoRecomendacion,
                        fechaRecomendacion=sourceRow.fechaRecomendacion,
                        borrado=False
                    ))
                    insertedCount += 1
                copiedCount += 1
        elif strat in ("VWAP", "PATRON4H", "SPEEDBOT", "SWING4H", "PENDULUM", "SWEEP", "FIBONACCI"):
            tbl_cols = {
                "VWAP": ("userVWAP", ["Temporalidad", "periodo", "emaFast", "emaSlow", "adxPeriod", "minAdx", "minRr", "maxCrossAge", "operar", "accionCierre", "tipoCierre", "usarBreakEven", "usarTSL", "multiplicadorRiesgo", "origen", "estadoRecomendacion", "fechaRecomendacion"]),
                "PATRON4H": ("userPATRON4H", ["Temporalidad", "periodo", "fvgMinPct", "displacementPct", "atrMult", "minRr", "operar", "accionCierre", "tipoCierre", "usarBreakEven", "usarTSL", "multiplicadorRiesgo", "origen", "estadoRecomendacion", "fechaRecomendacion"]),
                "SPEEDBOT": ("userSPEEDBOT", ["Temporalidad", "periodo", "atrMult", "bodyRatio", "confirmRatio", "minRr", "operar", "accionCierre", "tipoCierre", "usarBreakEven", "usarTSL", "multiplicadorRiesgo", "origen", "estadoRecomendacion", "fechaRecomendacion"]),
                "SWING4H": ("userSWING4H", ["Temporalidad", "periodo", "donchianPeriod", "emaPeriod", "minAdx", "slAtrMult", "trailAtrMult", "minRr", "operar", "accionCierre", "tipoCierre", "usarBreakEven", "usarTSL", "multiplicadorRiesgo", "origen", "estadoRecomendacion", "fechaRecomendacion"]),
                "PENDULUM": ("userPENDULUM", ["Temporalidad", "periodo", "maxAdx", "bbStd", "rsiLow", "slAtrMult", "minRr", "operar", "accionCierre", "tipoCierre", "usarBreakEven", "usarTSL", "multiplicadorRiesgo", "origen", "estadoRecomendacion", "fechaRecomendacion"]),
                "SWEEP": ("userSWEEP", ["Temporalidad", "periodo", "lookback", "minWickRatio", "slAtrBuffer", "minRr", "operar", "accionCierre", "tipoCierre", "usarBreakEven", "usarTSL", "multiplicadorRiesgo", "origen", "estadoRecomendacion", "fechaRecomendacion"]),
                "FIBONACCI": ("userFIBONACCI", ["Temporalidad", "periodo", "pivotLen", "minImpAtr", "minAdx", "tpMode", "minRr", "operar", "accionCierre", "tipoCierre", "usarBreakEven", "usarTSL", "multiplicadorRiesgo", "origen", "estadoRecomendacion", "fechaRecomendacion"]),
            }
            tbl_name, cols = tbl_cols[strat]
            col_sql = ", ".join(f"`{c}`" for c in cols)
            for item in payload.items:
                sym = str(item.get("symbol") if isinstance(item, dict) else (item or "")).strip()
                if not sym:
                    continue
                src_row = db.execute(text(f"""
                    SELECT {col_sql} FROM `{tbl_name}`
                    WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)
                    LIMIT 1
                """), {"idc": payload.idCuentaOrigen, "sym": sym}).mappings().first()
                if not src_row:
                    continue
                has_open_dst = db.execute(text("""
                    SELECT 1 FROM trades
                    WHERE idCuenta = :idc AND UPPER(strategy) LIKE :pat
                      AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                      AND status = 'OPEN'
                    LIMIT 1
                """), {"idc": payload.idCuentaDestino, "pat": f"%{strat}%", "sym": sym}).first()
                if has_open_dst:
                    omittedItems.append(sym)
                    continue
                dst_row = db.execute(text(f"""
                    SELECT id FROM `{tbl_name}`
                    WHERE idCuenta = :idc AND symbol = :sym
                    LIMIT 1
                """), {"idc": payload.idCuentaDestino, "sym": sym}).first()
                params = {c: src_row[c] for c in cols}
                params["idc"] = payload.idCuentaDestino
                params["uid"] = payload.idUsuarioDestino
                params["sym"] = sym
                if dst_row:
                    set_sql = ", ".join(f"`{c}` = :{c}" for c in cols)
                    params["rid"] = int(dst_row[0])
                    db.execute(text(f"UPDATE `{tbl_name}` SET {set_sql}, borrado = 0 WHERE id = :rid"), params)
                    updatedCount += 1
                else:
                    val_sql = ", ".join(f":{c}" for c in cols)
                    db.execute(text(f"INSERT INTO `{tbl_name}` (idUsuario, idCuenta, symbol, {col_sql}, borrado) VALUES (:uid, :idc, :sym, {val_sql}, 0)"), params)
                    insertedCount += 1
                copiedCount += 1
        else:
            raise HTTPException(status_code=400, detail=f"Estrategia '{payload.estrategia}' no soportada")

        db.commit()
        logger.info(
            f"✅ Copia de parametrizaciones {strat}: origen #{payload.idCuentaOrigen} -> destino #{payload.idCuentaDestino}. "
            f"Total: {copiedCount} ({insertedCount} nuevos, {updatedCount} actualizados, {len(omittedItems)} omitidos por posición abierta)"
        )
        return {
            "status": "success",
            "message": f"Se procesaron {copiedCount} item(s): {insertedCount} insertado(s), {updatedCount} actualizado(s), {len(omittedItems)} omitido(s) por posición abierta.",
            "copiedCount": copiedCount,
            "insertedCount": insertedCount,
            "updatedCount": updatedCount,
            "omittedCount": len(omittedItems),
            "omittedItems": omittedItems
        }
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        logger.error(f"Error al copiar parametrizaciones de estrategia: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# ==============================================================================
# ENDPOINTS ESTRATEGIA: BREAKOUT (Ruptura de Rango Apertura NY / Londres)
# ==============================================================================

@router.get("/user-breakout/buscar")
def findUserBreakout(
    idUsuario: Optional[int] = None,
    symbol: str = "",
    idCuenta: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    Busca la configuración de un par guardado en userBREAKOUT por cuenta/usuario y symbol.
    """
    symbol = unquote(unquote(str(symbol or ""))).strip()
    query = db.query(UserBreakout).filter(
        (UserBreakout.borrado == False) | (UserBreakout.borrado == None)
    )
    if idCuenta:
        query = query.filter(UserBreakout.idCuenta == idCuenta)
    elif idUsuario:
        query = query.filter(UserBreakout.idUsuario == idUsuario)

    if symbol:
        clean = symbol.replace("/", "").upper()
        items = query.all()
        matched = [r for r in items if r.symbol.replace("/", "").upper() == clean]
        if matched:
            r = matched[0]
            return {
                "id": r.id,
                "idUsuario": r.idUsuario,
                "idCuenta": r.idCuenta,
                "symbol": r.symbol,
                "Temporalidad": r.Temporalidad or "5min",
                "periodo": r.periodo or 180,
                "sesion": r.sesion or "NY",
                "horaInicio": r.horaInicio or "08:30",
                "duracionRangoMin": r.duracionRangoMin or 15,
                "horaFin": r.horaFin or "11:00",
                "minRr": float(r.minRr or 1.0),
                "maxRr": float(r.maxRr or 2.0),
                "operar": bool(r.operar),
                "accionCierre": r.accionCierre or "Continua",
                "tipoCierre": r.tipoCierre or "Estructural",
                "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
                "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
                "usarEma200": bool(r.usarEma200 if r.usarEma200 is not None else True),
                "usarImpulseMacd": bool(r.usarImpulseMacd if r.usarImpulseMacd is not None else True),
                "cuerpoVelaMin": float(r.cuerpoVelaMin or 0.60),
                "multiplicadorRiesgo": float(r.multiplicadorRiesgo or 1.0),
                "origen": r.origen or "MANUAL",
                "estadoRecomendacion": r.estadoRecomendacion or "MANUAL"
            }
    return None


@router.get("/user-breakout/{idUsuario}")
def getUserBreakoutList(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    """
    Obtiene todos los pares BREAKOUT guardados en userBREAKOUT para la cuenta o usuario.
    """
    if idCuenta:
        query = db.query(UserBreakout).filter(
            UserBreakout.idCuenta == idCuenta,
            (UserBreakout.borrado == False) | (UserBreakout.borrado == None)
        )
    else:
        query = db.query(UserBreakout).filter(
            UserBreakout.idUsuario == idUsuario,
            (UserBreakout.borrado == False) | (UserBreakout.borrado == None)
        )
    items = query.order_by(UserBreakout.symbol.asc()).all()

    results = []
    start_week_str = get_current_week_start_str()
    for r in items:
        target_account = r.idCuenta or idCuenta
        try:
            m_data = _get_real_trades_movimientos_data(r.symbol, r.symbol, idCuenta=target_account, strategy="BREAKOUT", startDate=start_week_str, weeklyMode=True)
            s_data = m_data.get("summary", {})
            pnl_pct = float(s_data.get("plaPct", 0.0) or 0.0)
            net_profit = float(s_data.get("totalWeekPnl", 0.0) or 0.0)
            total_week_margin = float(s_data.get("totalWeekMargin", 0.0) or 0.0)
            closed_cnt = int(s_data.get("closedTrades", 0) or 0)
            open_cnt = int(s_data.get("openTrades", 0) or 0)
            win_cnt = int(s_data.get("winningTrades", 0) or 0)
            win_rate = float(s_data.get("wrUsd", s_data.get("winRate", 0.0)) or 0.0)
            open_pnl = round(sum(t.get("netPnl", 0.0) for t in m_data.get("trades", []) if t.get("status") == "OPEN"), 2)
            has_open = (open_cnt > 0)
        except Exception as e:
            logger.warning(f"Error calculando hechos BREAKOUT para {r.symbol}: {e}")
            pnl_pct = 0.0
            net_profit = 0.0
            total_week_margin = 0.0
            closed_cnt = 0
            open_cnt = 0
            win_cnt = 0
            win_rate = 0.0
            open_pnl = 0.0
            has_open = False

        results.append({
            "id": r.id,
            "idUsuario": r.idUsuario,
            "idCuenta": r.idCuenta,
            "symbol": r.symbol,
            "numerador": r.symbol,
            "denominador": "",
            "Temporalidad": r.Temporalidad or "5min",
            "temporalidad": r.Temporalidad or "5min",
            "periodo": r.periodo or 180,
            "dias": r.periodo or 180,
            "sesion": r.sesion or "NY",
            "horaInicio": r.horaInicio or "08:30",
            "duracionRangoMin": r.duracionRangoMin or 15,
            "horaFin": r.horaFin or "11:00",
            "minRr": float(r.minRr if r.minRr is not None else 1.0),
            "maxRr": float(r.maxRr if r.maxRr is not None else 2.0),
            "operar": bool(r.operar),
            "accionCierre": r.accionCierre or "Continua",
            "tipoCierre": r.tipoCierre or "Estructural",
            "modoEntrada": (getattr(r, "modoEntrada", None) or "OB_RETEST").upper(),
            "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
            "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
            "usarEma200": bool(r.usarEma200 if r.usarEma200 is not None else True),
            "usarImpulseMacd": bool(r.usarImpulseMacd if r.usarImpulseMacd is not None else True),
            "cuerpoVelaMin": float(r.cuerpoVelaMin if r.cuerpoVelaMin is not None else 0.60),
            "multiplicadorRiesgo": float(r.multiplicadorRiesgo if r.multiplicadorRiesgo is not None else 1.0),
            "origen": r.origen or "MANUAL",
            "estadoRecomendacion": r.estadoRecomendacion or "MANUAL",
            "fechaRecomendacion": r.fechaRecomendacion.strftime("%Y-%m-%d %H:%M:%S") if hasattr(r.fechaRecomendacion, "strftime") else (str(r.fechaRecomendacion) if r.fechaRecomendacion else None),
            "createdAt": r.createdAt.strftime("%Y-%m-%d %H:%M:%S") if hasattr(r.createdAt, "strftime") else (str(r.createdAt) if r.createdAt else None),
            "hasOpenTrades": has_open,
            "pnlPct": pnl_pct,
            "plaPct": pnl_pct,
            "totalWeekMargin": total_week_margin,
            "netProfit": net_profit,
            "openPnl": open_pnl,
            "closedTrades": closed_cnt,
            "openTrades": open_cnt,
            "winningTrades": win_cnt,
            "winRate": win_rate
        })
    return annotate_strategy_list_compatibility(db, "BREAKOUT", results)


@router.post("/user-breakout/guardar")
def saveUserBreakout(payload: UserBreakoutCreate, db: Session = Depends(get_db)):
    _invalidate_analysis_cache("BREAKOUT")
    """
    Guarda o actualiza (UPSERT) en userBREAKOUT la configuración de un par para la estrategia BREAKOUT.
    """
    try:
        payload.symbol = unquote(unquote(str(payload.symbol or ""))).strip()
        cuentaId = payload.idCuenta
        if not cuentaId:
            uc = db.query(UsuarioCuenta).filter(
                UsuarioCuenta.idUsuario == payload.idUsuario,
                UsuarioCuenta.activo == True
            ).order_by(UsuarioCuenta.idUsuarioCuenta.asc()).first()
            cuentaId = uc.idCuenta if uc else 1

        query = db.query(UserBreakout).filter(
            UserBreakout.idCuenta == cuentaId,
            UserBreakout.symbol == payload.symbol
        )
        existing = query.order_by(UserBreakout.id.desc()).first()

        temporalidad_val = payload.Temporalidad or "5min"
        periodo_val = int(payload.periodo or 180)
        sesion_val = str(payload.sesion or "NY").strip().upper()
        hora_inicio = str(payload.horaInicio or "08:30").strip()
        dur_rango = int(payload.duracionRangoMin or 15)
        hora_fin = str(payload.horaFin or "11:00").strip()
        min_rr = float(payload.minRr if payload.minRr is not None else 1.0)
        max_rr = float(payload.maxRr if payload.maxRr is not None else 2.0)
        operar_val = bool(payload.operar) if payload.operar is not None else True
        accion_cierre = str(payload.accionCierre or "Continua").strip()
        tipo_cierre = str(payload.tipoCierre or "Estructural").strip()
        modo_entrada = str(payload.modoEntrada or "OB_RETEST").strip().upper()
        if modo_entrada not in ("OB_RETEST", "RANGE_RETEST", "DIRECTA"):
            modo_entrada = "OB_RETEST"
        usar_be = bool(payload.usarBreakEven) if payload.usarBreakEven is not None else True
        usar_tsl = bool(payload.usarTSL) if payload.usarTSL is not None else False
        usar_ema = bool(payload.usarEma200) if payload.usarEma200 is not None else True
        usar_macd = bool(payload.usarImpulseMacd) if payload.usarImpulseMacd is not None else True
        cuerpo_min = float(payload.cuerpoVelaMin if payload.cuerpoVelaMin is not None else 0.60)
        mult_riesgo = float(payload.multiplicadorRiesgo if payload.multiplicadorRiesgo is not None else 1.0)

        if existing:
            existing.idUsuario = payload.idUsuario
            existing.Temporalidad = temporalidad_val
            existing.periodo = periodo_val
            existing.sesion = sesion_val
            existing.horaInicio = hora_inicio
            existing.duracionRangoMin = dur_rango
            existing.horaFin = hora_fin
            existing.minRr = min_rr
            existing.maxRr = max_rr
            existing.operar = operar_val
            existing.accionCierre = accion_cierre
            existing.tipoCierre = tipo_cierre
            existing.modoEntrada = modo_entrada
            existing.usarBreakEven = usar_be
            existing.usarTSL = usar_tsl
            existing.usarEma200 = usar_ema
            existing.usarImpulseMacd = usar_macd
            existing.cuerpoVelaMin = cuerpo_min
            existing.multiplicadorRiesgo = mult_riesgo
            existing.borrado = False
            db.commit()
            db.refresh(existing)
            return {"status": "success", "message": f"Configuración de {payload.symbol} actualizada", "id": existing.id}
        else:
            new_item = UserBreakout(
                idUsuario=payload.idUsuario,
                idCuenta=cuentaId,
                symbol=payload.symbol,
                Temporalidad=temporalidad_val,
                periodo=periodo_val,
                sesion=sesion_val,
                horaInicio=hora_inicio,
                duracionRangoMin=dur_rango,
                horaFin=hora_fin,
                minRr=min_rr,
                maxRr=max_rr,
                operar=operar_val,
                accionCierre=accion_cierre,
                tipoCierre=tipo_cierre,
                modoEntrada=modo_entrada,
                usarBreakEven=usar_be,
                usarTSL=usar_tsl,
                usarEma200=usar_ema,
                usarImpulseMacd=usar_macd,
                cuerpoVelaMin=cuerpo_min,
                multiplicadorRiesgo=mult_riesgo,
                origen="MANUAL",
                estadoRecomendacion="MANUAL",
                borrado=False
            )
            db.add(new_item)
            db.commit()
            db.refresh(new_item)
            return {"status": "success", "message": f"Par {payload.symbol} guardado en userBREAKOUT", "id": new_item.id}
    except Exception as e:
        db.rollback()
        logger.error(f"Error al guardar par BREAKOUT {payload.symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-breakout/borrar")
def deleteUserBreakout(payload: UserBreakoutDelete, db: Session = Depends(get_db)):
    """
    Elimina (borrado lógico) un par de userBREAKOUT.
    """
    try:
        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserBreakout).filter(
            (UserBreakout.borrado == False) | (UserBreakout.borrado == None)
        )
        if payload.id:
            query = query.filter(UserBreakout.id == payload.id)
        elif payload.idCuenta:
            query = query.filter(UserBreakout.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserBreakout.idUsuario == payload.idUsuario)

        items = query.all()
        matched = [r for r in items if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            return {"status": "not_found", "message": f"No se encontró {payload.symbol} para borrar"}

        for r in matched:
            r.borrado = True
        db.commit()
        return {"status": "success", "message": f"Par {payload.symbol} eliminado de userBREAKOUT"}
    except Exception as e:
        db.rollback()
        logger.error(f"Error al borrar {payload.symbol} de userBREAKOUT: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-breakout/update-operar")
def updateUserBreakoutOperar(payload: UserBreakoutOperarUpdate, db: Session = Depends(get_db)):
    """
    Actualiza la bandera 'operar' en userBREAKOUT.
    """
    try:
        if payload.id:
            target = db.query(UserBreakout).filter(UserBreakout.id == payload.id).first()
            if target:
                target.operar = bool(payload.operar)
                if getattr(target, "estadoRecomendacion", None) == "NUEVA":
                    target.estadoRecomendacion = "REVISADA"
                db.commit()
                return {"status": "success", "message": f"Estado de operación actualizado para {target.symbol}", "estadoRecomendacion": getattr(target, "estadoRecomendacion", "MANUAL")}

        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserBreakout).filter(
            (UserBreakout.borrado == False) | (UserBreakout.borrado == None)
        )
        if payload.idCuenta:
            query = query.filter(UserBreakout.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserBreakout.idUsuario == payload.idUsuario)

        items = query.all()
        matched = [r for r in items if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            raise HTTPException(status_code=404, detail=f"No se encontró {payload.symbol}")

        for r in matched:
            r.operar = bool(payload.operar)
            if getattr(r, "estadoRecomendacion", None) == "NUEVA":
                r.estadoRecomendacion = "REVISADA"
        db.commit()
        return {"status": "success", "message": f"Estado de operación actualizado para {payload.symbol}", "estadoRecomendacion": getattr(matched[0], "estadoRecomendacion", "MANUAL")}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        logger.error(f"Error actualizando operar para {payload.symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-breakout/update-be-tsl")
def updateUserBreakoutBeTsl(payload: UserBreakoutBeTslUpdate, db: Session = Depends(get_db)):
    """
    Actualiza las opciones de BreakEven y TSL en userBREAKOUT.
    """
    try:
        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserBreakout).filter(
            (UserBreakout.borrado == False) | (UserBreakout.borrado == None)
        )
        if payload.idCuenta:
            query = query.filter(UserBreakout.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserBreakout.idUsuario == payload.idUsuario)

        items = query.all()
        matched = [r for r in items if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            raise HTTPException(status_code=404, detail=f"No se encontró {payload.symbol}")

        for r in matched:
            if payload.usarBreakEven is not None:
                r.usarBreakEven = bool(payload.usarBreakEven)
            if payload.usarTSL is not None:
                r.usarTSL = bool(payload.usarTSL)
        db.commit()
        return {"status": "success", "message": f"Opciones de BE y TSL actualizadas para {payload.symbol}"}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        logger.error(f"Error actualizando BE/TSL para {payload.symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


def _enrich_single_strategy_open_trades(db: Session, idCuenta: int, rows, fallback_px: Optional[float] = None) -> List[Dict[str, Any]]:
    """Calcula precio actual en vivo, PnL flotante, pips y avance % hacia TP/SL para trades OPEN."""
    if not rows:
        return []
    excent_positions = get_excent_positions_map(idCuenta, db)
    sym_meta_cache: Dict[str, tuple] = {}
    out: List[Dict[str, Any]] = []
    for r in rows:
        sym = str(r.get("symbol") or r.get("setup") or "").strip()
        clean = sym.replace("/", "").upper()
        if clean not in sym_meta_cache:
            row_s = db.execute(text("SELECT pip, priceOffset FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
            pip_sz = float(row_s[0]) if row_s and row_s[0] is not None and float(row_s[0]) > 0 else (0.01 if "JPY" in sym else 0.0001)
            p_off = float(row_s[1]) if row_s and len(row_s) > 1 and row_s[1] is not None else 0.0
            sym_meta_cache[clean] = (pip_sz, p_off)
        pip_size, p_offset = sym_meta_cache[clean]

        d_str = str(r.get("direction") or "LARGO").upper()
        is_long = ("LARG" in d_str or "BUY" in d_str)
        ep = float(r.get("entryPrice") or fallback_px or 0.0)
        sl = float(r["stopLoss"]) if r.get("stopLoss") is not None else None
        tp = float(r["takeProfit"]) if r.get("takeProfit") is not None else None
        sz = float(r.get("size") or 0.0)
        mg = float(r.get("margin_used") or 0.0)
        ticket = str(r.get("ticketId") or "").strip()

        ex_pos = excent_positions.get(ticket) if (excent_positions and ticket) else None
        if ex_pos:
            cur_px = float(ex_pos["currentPrice"]) if ex_pos.get("currentPrice") else float(fallback_px or ep or 1.0)
            live_pnl = round(float(ex_pos.get("netProfit", 0.0)), 2)
            live_pips = round(((cur_px - ep) if is_long else (ep - cur_px)) / pip_size, 1) if pip_size > 0 else 0.0
            if ex_pos.get("marginRequired") is not None and ex_pos["marginRequired"] > 0:
                mg = float(ex_pos["marginRequired"])
        else:
            fx_px = get_forex_live_price(sym, idCuenta=idCuenta, db=db)
            if fx_px is not None and float(fx_px) > 0:
                cur_px = float(fx_px)
            else:
                mt5_px = get_live_price_from_mt5(sym, direction=d_str)
                if mt5_px is not None and float(mt5_px) > 0:
                    cur_px = float(mt5_px) + p_offset
                elif fallback_px is not None and float(fallback_px) > 0:
                    cur_px = float(fallback_px)
                else:
                    row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
                    cur_px = (float(row_c[0]) + p_offset) if (row_c and row_c[0]) else float(ep or 1.0)
            live_pnl, live_pips, _, _ = calculate_unrealized_pnl(
                symbol=sym, direction=d_str, entry_price=ep, current_price=cur_px, size=sz, pip_size=pip_size
            )
            live_pnl = round(float(live_pnl or 0.0), 2)
            live_pips = round(float(live_pips or 0.0), 1)

        progress_pct = 0.0
        if ep > 0:
            diff_px = (cur_px - ep) if is_long else (ep - cur_px)
            if diff_px >= 0 and tp is not None and abs(tp - ep) > 1e-9:
                progress_pct = round(min(150.0, (diff_px / abs(tp - ep)) * 100.0), 1)
            elif diff_px < 0 and sl is not None and abs(ep - sl) > 1e-9:
                progress_pct = round(max(-150.0, (diff_px / abs(ep - sl)) * 100.0), 1)

        dt_v = r.get("openTime") or r.get("candleTime")
        out.append({
            "idTrade": r["idTrade"],
            "symbol": sym,
            "direction": d_str,
            "isLong": is_long,
            "size": sz,
            "entryPrice": ep,
            "currentPrice": round(cur_px, 5),
            "stopLoss": sl,
            "takeProfit": tp,
            "isBreakEven": bool(r.get("isBreakEven", 0)),
            "margin": round(mg, 2),
            "pnl": live_pnl,
            "pips": live_pips,
            "tpPnlUsd": _calc_target_pnl_usd(sym, d_str, ep, tp, sz, pip_size),
            "slPnlUsd": _calc_target_pnl_usd(sym, d_str, ep, sl, sz, pip_size),
            "progressPct": progress_pct,
            "ticketId": ticket,
            "openTime": dt_v.strftime("%Y-%m-%d %H:%M") if hasattr(dt_v, "strftime") else str(dt_v or "")
        })
    return out


async def _execute_manual_strategy_close(
    db: Session, idCuenta: int, strategy_name: str, where_strategy_sql: str, payload: Dict[str, Any]
) -> Dict[str, Any]:
    from backend.services.trade_executor import execute_single_asset_close
    symbol = unquote(unquote(str((payload or {}).get("symbol") or ""))).strip()
    idTrade = (payload or {}).get("idTrade")
    if idTrade:
        rows = db.execute(text("""
            SELECT * FROM trades
            WHERE idCuenta = :idc AND idTrade = :idt AND status = 'OPEN'
        """), {"idc": idCuenta, "idt": int(idTrade)}).mappings().fetchall()
    elif symbol:
        rows = db.execute(text(f"""
            SELECT * FROM trades
            WHERE idCuenta = :idc AND status = 'OPEN' AND ({where_strategy_sql})
              AND (UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', '')) OR setup = :sym)
            ORDER BY idTrade ASC
        """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()
    else:
        rows = db.execute(text(f"""
            SELECT * FROM trades
            WHERE idCuenta = :idc AND status = 'OPEN' AND ({where_strategy_sql})
            ORDER BY idTrade ASC
        """), {"idc": idCuenta}).mappings().fetchall()

    if not rows:
        return {"status": "ok", "closed": 0, "message": f"No hay posiciones abiertas de {strategy_name} para {symbol or 'esta cuenta'}"}

    closed_count = 0
    errors = []
    for r in rows:
        t_sym = str(r.get("symbol") or symbol)
        d = str(r.get("direction") or "LARGO").upper()
        px = get_live_price_from_mt5(t_sym, direction=d)
        if not px or float(px) <= 0:
            clean = t_sym.replace("/", "").upper()
            row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
            px = float(row_c[0]) if row_c and row_c[0] else float(r.get("entryPrice") or 0.0)
        res = await asyncio.to_thread(
            execute_single_asset_close,
            dbSession=db,
            idCuenta=idCuenta,
            tradeRow=dict(r),
            strategy=strategy_name,
            exitPrice=float(px),
            closeReason=f"Cierre Manual de Emergencia {strategy_name}"
        )
        if isinstance(res, dict) and res.get("success"):
            closed_count += 1
        else:
            errors.append(str(res.get("error") if isinstance(res, dict) else res))

    _invalidate_analysis_cache(strategy_name)
    if closed_count == 0 and errors:
        return {"status": "error", "closed": 0, "message": f"No se pudo cerrar {strategy_name}: {'; '.join(errors)}"}
    return {
        "status": "success",
        "closed": closed_count,
        "message": f"Cierre {strategy_name} ejecutado: {closed_count} posición(es) cerradas" + (f" (Avisos: {'; '.join(errors)})" if errors else "")
    }


@router.get("/trades/active-summary-breakout/{idCuenta}")
def getActiveBreakoutTradesSummary(idCuenta: int, db: Session = Depends(get_db)):
    """Obtiene las posiciones activas en trades para la estrategia BREAKOUT en la cuenta con PnL en vivo."""
    rows = db.execute(text("""
        SELECT idTrade, idCuenta, strategy, setup, symbol, direction,
               openTime, size, entryPrice, stopLoss, takeProfit, isBreakEven,
               margin_used, pnl, intervalo, candleTime, status, ticketId
        FROM trades
        WHERE idCuenta = :idc
          AND status = 'OPEN'
          AND strategy IN ('BREAKOUT', 'BreakoutNY')
        ORDER BY symbol, openTime ASC, idTrade ASC
    """), {"idc": idCuenta}).mappings().fetchall()
    return _enrich_single_strategy_open_trades(db, idCuenta, rows)


@router.post("/trades/close-breakout/{idCuenta}")
async def manual_close_breakout(
    idCuenta: int,
    payload: Dict[str, Any] = {},
    db: Session = Depends(get_db)
):
    """Cierre manual de emergencia para posiciones de la estrategia BREAKOUT."""
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "BREAKOUT", "strategy IN ('BREAKOUT', 'BreakoutNY')", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error cerrando posición BREAKOUT cuenta #{idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))



def _get_strategy_allocated_capital(
    db: Optional[Session],
    idCuenta: Optional[int],
    strategy_name: str,
    fallback_capital: float = 1000.0,
) -> float:
    """
    Calcula el capital efectivo asignado a una estrategia en una cuenta respetando:
      - pctBlindaje (capital reservado, default 30%): operable = Capital * (1 - pctBlindaje/100)
      - Rubro de riesgo de la estrategia (pctConservador / pctModerado / pctAgresivo):
        capital_estrategia = operable * (pctRubro / 100)
    Misma fórmula exacta que trade_executor.check_bucket_margin_budget en vivo.
    """
    base_fb = float(fallback_capital) if (fallback_capital and float(fallback_capital) > 0) else 1000.0
    if db is None or not idCuenta:
        return base_fb
    try:
        from backend.services.trade_executor import get_strategy_risk_bucket
        row = db.execute(text("""
            SELECT COALESCE(Capital, 0) AS cap,
                   COALESCE(pctConservador, 40.0) AS pctC,
                   COALESCE(pctModerado, 30.0) AS pctM,
                   COALESCE(pctAgresivo, 30.0) AS pctA,
                   COALESCE(pctBlindaje, 30.0) AS pctB
            FROM cuenta
            WHERE idCuenta = :idc
            LIMIT 1
        """), {"idc": int(idCuenta)}).mappings().fetchone()
        if not row:
            return base_fb
        full_cap = float(row["cap"] or 0.0)
        if full_cap <= 0.0:
            return base_fb
        bucket = get_strategy_risk_bucket(strategy_name)
        pct_c = float(row["pctC"] if row["pctC"] is not None else 40.0)
        pct_m = float(row["pctM"] if row["pctM"] is not None else 30.0)
        pct_a = float(row["pctA"] if row["pctA"] is not None else 30.0)
        pct_b = max(0.0, min(95.0, float(row["pctB"] if row["pctB"] is not None else 30.0)))
        bucket_pct = pct_c if bucket == "CONSERVADOR" else (pct_a if bucket == "AGRESIVO" else pct_m)
        bucket_pct = max(0.0, min(100.0, bucket_pct))
        operable_cap = full_cap * (1.0 - pct_b / 100.0)
        alloc_cap = round(operable_cap * (bucket_pct / 100.0), 2)
        return alloc_cap
    except Exception:
        return base_fb


def _enrich_backtest_metrics(
    metrics: Optional[Dict[str, Any]],
    trades: Optional[List[Dict[str, Any]]],
    initial_capital: float,
    db: Optional[Session] = None,
    idCuenta: Optional[int] = None,
    symbol: Optional[str] = None,
    alloc_pct: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Homologa las métricas y trades de BackTesting en todas las estrategias usando exactamente
    el Capital real de la cuenta, su riesgoPorOperacion y el cálculo real de margen/lote
    (symbols.min_lots, symbols.margen y trade_executor.calculate_margin).
    """
    from backend.services.trade_executor import calculate_margin

    m = dict(metrics or {})
    tr_list = list(trades or [])
    base_cap = float(initial_capital) if (initial_capital is not None and float(initial_capital) >= 0) else float(m.get("initialCapital") or 1000.0)
    if base_cap < 0:
        base_cap = 0.0

    # 1. % de riesgo/asignación e indicador de margen real de la cuenta
    eff_alloc_pct = float(alloc_pct) if (alloc_pct is not None and float(alloc_pct) > 0) else None
    ind_margen_req = 200.0
    if db is not None and idCuenta:
        try:
            r_acc = db.execute(
                text("SELECT riesgoPorOperacion, indicadorMargen FROM cuenta WHERE idCuenta = :idc LIMIT 1"),
                {"idc": int(idCuenta)},
            ).fetchone()
            if r_acc:
                if eff_alloc_pct is None and r_acc[0] is not None and float(r_acc[0]) > 0:
                    eff_alloc_pct = float(r_acc[0])
                if r_acc[1] is not None and float(r_acc[1]) > 0:
                    ind_margen_req = float(r_acc[1])
        except Exception:
            pass
    if eff_alloc_pct is None or eff_alloc_pct <= 0:
        eff_alloc_pct = 2.0

    # 2. Especificaciones reales del instrumento en tabla symbols (min_lots, margen)
    sym_name = str(symbol or (tr_list[0].get("symbol") if tr_list else "") or "").strip()
    min_lots = 1.0
    margen_pct = 3.33
    if db is not None and sym_name:
        try:
            clean_sym = sym_name.replace("/", "").replace("_", "").upper()
            row_sym = db.execute(
                text("SELECT min_lots, margen FROM symbols WHERE UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :s LIMIT 1"),
                {"s": clean_sym},
            ).fetchone()
            if row_sym:
                if row_sym[0] is not None and float(row_sym[0]) > 0:
                    min_lots = float(row_sym[0])
                if row_sym[1] is not None and float(row_sym[1]) > 0:
                    margen_pct = float(row_sym[1])
        except Exception:
            pass

    eq = base_cap
    peak = base_cap
    min_eq = base_cap
    max_dd_usd = 0.0
    max_dd_pct = 0.0
    sum_pnl = 0.0
    gross_win = 0.0
    gross_loss = 0.0
    win_cnt = 0
    loss_cnt = 0
    op_dates = set()
    kept_trades = []
    skipped_for_capital = 0
    last_min_cap_req = 0.0

    for t in tr_list:
        p = float(
            t.get("pnl") if t.get("pnl") is not None else (
                t.get("pnlUsd") if t.get("pnlUsd") is not None else (
                    t.get("netPnl") if t.get("netPnl") is not None else 0.0
                )
            )
        )
        eq_before = eq
        epx = float(t.get("entryPrice") or t.get("entryPriceA") or 0.0)
        t_sym = str(t.get("symbol") or sym_name or "")
        entry_budget = max(1.0, eq_before * (eff_alloc_pct / 100.0))

        if epx > 0 and t_sym:
            min_mrg_1 = max(0.01, float(calculate_margin(t_sym, min_lots, epx, margen_pct)))
            min_cap_req = round(min_mrg_1 * (ind_margen_req / 100.0), 2)
            last_min_cap_req = max(last_min_cap_req, min_cap_req)
            # Regla institucional: si no alcanza el capital para cubrir 1 lote mínimo respetando el indicador de margen,
            # la operación NO puede ejecutarse y se omite del BackTesting.
            if eq_before < min_mrg_1 or eq_before < min_cap_req:
                skipped_for_capital += 1
                continue
            mult_a = max(1, int(entry_budget // min_mrg_1)) if entry_budget >= min_mrg_1 else 1
            units_val = round(mult_a * min_lots, 4)
            alloc_cap = round(mult_a * min_mrg_1, 2)
        else:
            alloc_cap = round(entry_budget, 2)
            units_val = round(min_lots, 4)

        # Recalcular PnL real en USD con el volumen real (units_val) y precios reales (entryPrice -> exitPrice)
        xpx = float(t.get("exitPrice") or t.get("exitPriceA") or 0.0)
        if epx > 0 and xpx > 0 and t_sym and units_val > 0:
            from backend.core.pnl_calculator import calculate_unrealized_pnl
            dir_raw = str(t.get("direction") or t.get("type") or t.get("side") or "LARGO").strip()
            try:
                p_real, _, _, _ = calculate_unrealized_pnl(t_sym, dir_raw, epx, xpx, units_val)
                p = round(float(p_real), 2)
            except Exception:
                pass

        avail_cap = round(eq_before - alloc_cap, 2)
        ret_trade_pct = round((p / eq_before) * 100.0, 2) if eq_before > 0 else 0.0

        sum_pnl += p
        if p > 0:
            win_cnt += 1
            gross_win += p
        elif p < 0:
            loss_cnt += 1
            gross_loss += abs(p)
        eq = round(eq_before + p, 2)

        t["pnl"] = round(p, 2)
        t["units"] = units_val
        t["allocatedCapital"] = alloc_cap
        t["availableCapital"] = avail_cap
        t["returnPct"] = ret_trade_pct
        t["accumCapital"] = eq
        kept_trades.append(t)

        if eq > peak:
            peak = eq
        if eq < min_eq:
            min_eq = eq
        dd_usd = max(0.0, peak - eq)
        if dd_usd > max_dd_usd:
            max_dd_usd = dd_usd
        dd_pct = (dd_usd / peak * 100.0) if peak > 0 else 0.0
        if dd_pct > max_dd_pct:
            max_dd_pct = dd_pct
        for k_dt in ("openTime", "entryDate", "entryTime", "closeTime", "exitDate"):
            v = str(t.get(k_dt) or "").strip()
            if len(v) >= 10 and v[4] == "-":
                op_dates.add(v[:10])
                break

    # Mutar la lista original in-place para que el payload devuelto solo despliegue operaciones financiables
    if trades is not None:
        trades[:] = kept_trades

    if len(kept_trades) == 0:
        m["initialCapital"] = round(base_cap, 2)
        m["netProfit"] = 0.0
        m["finalCapital"] = round(base_cap, 2)
        m["finalBalance"] = round(base_cap, 2)
        m["totalReturnPct"] = 0.0
        m["capitalDisminuido"] = 0.0
        m["minCapital"] = round(base_cap, 2)
        m["maxDrawdownPct"] = 0.0
        m["totalTrades"] = 0
        m["winningTrades"] = 0
        m["losingTrades"] = 0
        m["winRate"] = 0.0
        m["profitFactor"] = 0.0
        m["operatedDays"] = 0
        if skipped_for_capital > 0:
            m["insufficientCapital"] = True
            m["minCapitalRequired"] = round(last_min_cap_req, 2)
        return m

    net_profit = round(sum_pnl, 2)
    final_cap = round(base_cap + net_profit, 2)
    ret_pct = round((net_profit / base_cap) * 100.0, 2) if base_cap > 0 else 0.0
    total_tr = len(kept_trades)
    wr_eff = round((win_cnt / total_tr) * 100.0, 1) if total_tr > 0 else 0.0
    pf_eff = round(min((gross_win / gross_loss) if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0), 99.0), 2)

    m["initialCapital"] = round(base_cap, 2)
    m["netProfit"] = round(net_profit, 2)
    m["finalCapital"] = final_cap
    m["finalBalance"] = final_cap
    m["totalReturnPct"] = ret_pct
    m["capitalDisminuido"] = round(max_dd_usd, 2)
    m["minCapital"] = round(min_eq, 2)
    m["maxDrawdownPct"] = round(max_dd_pct, 2)
    m["totalTrades"] = total_tr
    m["winningTrades"] = win_cnt
    m["losingTrades"] = loss_cnt
    m["winRate"] = wr_eff
    m["profitFactor"] = pf_eff
    m["operatedDays"] = len(op_dates)
    return m


@router.get("/breakout/analysis/{symbol:path}")
async def getBreakoutAnalysis(
    symbol: str,
    timeframe: str = "5min",
    days: int = 60,
    idCuenta: Optional[int] = None,
    multiplicadorRiesgo: Optional[float] = None,
    horaInicio: Optional[str] = None,
    duracionRangoMin: Optional[int] = None,
    horaFin: Optional[str] = None,
    sesion: Optional[str] = None,
    minRr: Optional[float] = None,
    usarEma200: Optional[bool] = None,
    usarImpulseMacd: Optional[bool] = None,
    usarBreakEven: Optional[bool] = None,
    modoEntrada: Optional[str] = None,
    live_only: bool = False,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """
    Obtiene el historial de velas (5min), rango de apertura matutina (NY o Londres),
    zoom de horario de la sesión, señales de ruptura y métricas para BREAKOUT.
    Usa caché en memoria (45s) para el cálculo histórico e inyecta siempre tick vivo y trades activos.
    """
    try:
        import pytz
        from backend.services.microBreakout import (
            fetchBreakoutCandlesHistory,
            calculateBreakoutRangeAndSignals,
            getAdaptiveConfigForBreakout
        )

        symbol = unquote(unquote(str(symbol or ""))).strip()
        tf_lower = str(timeframe or "5min").lower().strip()
        if horaInicio is not None:
            horaInicio = unquote(unquote(str(horaInicio))).strip() or None
        if horaFin is not None:
            horaFin = unquote(unquote(str(horaFin))).strip() or None
        if sesion is not None:
            sesion = unquote(unquote(str(sesion))).strip() or None

        modoEntradaNorm = str(modoEntrada).strip().upper() if modoEntrada else None
        cache_key = (
            "BREAKOUT", symbol.upper(), tf_lower, int(days or 60), idCuenta,
            round(float(multiplicadorRiesgo), 3) if multiplicadorRiesgo is not None else None,
            horaInicio, duracionRangoMin, horaFin, sesion, minRr,
            usarEma200, usarImpulseMacd, usarBreakEven, modoEntradaNorm
        )
        now_ts = time.time()
        cached_entry = _analysis_cache.get(cache_key)

        if cached_entry and (now_ts - cached_entry[0] < 45.0):
            base = cached_entry[1]
            accountCap = base["accountCap"]
            allocPct = base["allocPct"]
            multRiesgoVal = base["multRiesgoVal"]
            adaptiveCfg = base["adaptiveCfg"]
            calcResult = dict(base["calcResult"])
            totalBarsCached = base["totalBars"]
            historyList = list(base["historyList"])
            patched_px = _patch_last_candle_with_live_tick(historyList, symbol)
            currentPx = float(patched_px) if (patched_px and patched_px > 0) else base["lastClose"]
            # Si la última vela viva aún está dentro del rango [rangeStartMs, rangeEndMs), reflejar su high/low real en currentRange
            if historyList and calcResult.get("currentRange"):
                cr_copy = dict(calcResult["currentRange"])
                last_c = historyList[-1]
                l_ms = last_c.get("timeMs")
                rs_ms = cr_copy.get("rangeStartMs")
                re_ms = cr_copy.get("rangeEndMs")
                if l_ms is not None and rs_ms is not None and re_ms is not None and rs_ms <= l_ms < re_ms:
                    l_h = float(last_c.get("high") or currentPx)
                    l_l = float(last_c.get("low") or currentPx)
                    if l_h > float(cr_copy.get("rangeHigh") or l_h):
                        cr_copy["rangeHigh"] = round(l_h, 5)
                    if l_l < float(cr_copy.get("rangeLow") or l_l):
                        cr_copy["rangeLow"] = round(l_l, 5)
                    calcResult["currentRange"] = cr_copy
        else:
            # 1. Obtener velas históricas (por defecto 5min para BREAKOUT)
            limitCandles = max(500, min(3500, int(days or 60) * 150))
            df = await asyncio.to_thread(fetchBreakoutCandlesHistory, symbol, tf_lower, max(15, int(days or 60)), limitCandles)
            if df.empty or len(df) < 20:
                raise HTTPException(status_code=404, detail=f"Sin velas suficientes para {symbol} en temporalidad {timeframe}")

            # 2. Configuración adaptativa
            adaptiveCfg = getAdaptiveConfigForBreakout(db, symbol)

            sesionVal = str(adaptiveCfg.get("sesion", "NY"))
            horaInicioVal = str(adaptiveCfg.get("horaInicio", "08:30"))
            durRangoVal = int(adaptiveCfg.get("duracionRangoMin", 15))
            horaFinVal = str(adaptiveCfg.get("horaFin", "11:00"))
            minRrVal = float(adaptiveCfg.get("minRr", 1.0))
            usarEmaVal = bool(adaptiveCfg.get("usarEma200", True))
            usarMacdVal = bool(adaptiveCfg.get("usarImpulseMacd", True))
            cuerpoVelaVal = float(adaptiveCfg.get("cuerpoVelaMin", 0.60))
            usarBeVal = bool(adaptiveCfg.get("usarBreakEven", True))
            usarTslVal = bool(adaptiveCfg.get("usarTSL", False))

            accountCap = 1000.0
            allocPct = 1.0
            multRiesgoVal = 1.0

            if idCuenta:
                accRow = db.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc LIMIT 1"), {"idc": idCuenta}).fetchone()
                baseRiesgo = 1.0
                if accRow:
                    if accRow[0]:
                        accountCap = _get_strategy_allocated_capital(db, idCuenta, "BREAKOUT", float(accRow[0]))
                    if accRow[1] is not None and float(accRow[1]) > 0:
                        baseRiesgo = float(accRow[1])

                userCfgRow = db.execute(text("""
                    SELECT sesion, horaInicio, duracionRangoMin, horaFin, minRr, maxRr,
                           usarBreakEven, usarTSL, usarEma200, usarImpulseMacd, cuerpoVelaMin, multiplicadorRiesgo
                    FROM userBREAKOUT
                    WHERE idCuenta = :idc AND (symbol = :sym OR REPLACE(symbol, '/', '') = REPLACE(:sym, '/', ''))
                    LIMIT 1
                """), {"idc": idCuenta, "sym": symbol}).mappings().fetchone()

                if userCfgRow:
                    if userCfgRow.get("sesion"): sesionVal = str(userCfgRow["sesion"])
                    if userCfgRow.get("horaInicio"): horaInicioVal = str(userCfgRow["horaInicio"])
                    if userCfgRow.get("duracionRangoMin"): durRangoVal = int(userCfgRow["duracionRangoMin"])
                    if userCfgRow.get("horaFin"): horaFinVal = str(userCfgRow["horaFin"])
                    if userCfgRow.get("minRr") is not None: minRrVal = float(userCfgRow["minRr"])
                    if userCfgRow.get("usarBreakEven") is not None: usarBeVal = bool(userCfgRow["usarBreakEven"])
                    if userCfgRow.get("usarTSL") is not None: usarTslVal = bool(userCfgRow["usarTSL"])
                    if userCfgRow.get("usarEma200") is not None: usarEmaVal = bool(userCfgRow["usarEma200"])
                    if userCfgRow.get("usarImpulseMacd") is not None: usarMacdVal = bool(userCfgRow["usarImpulseMacd"])
                    if userCfgRow.get("cuerpoVelaMin") is not None: cuerpoVelaVal = float(userCfgRow["cuerpoVelaMin"])
                    if userCfgRow.get("multiplicadorRiesgo") is not None: multRiesgoVal = float(userCfgRow["multiplicadorRiesgo"])

                if multiplicadorRiesgo is not None:
                    try:
                        multRiesgoVal = max(0.1, float(multiplicadorRiesgo))
                    except Exception:
                        pass

                allocPct = round(baseRiesgo * multRiesgoVal, 2)

            if horaInicio and str(horaInicio).strip():
                horaInicioVal = str(horaInicio).strip()
            if horaFin and str(horaFin).strip():
                horaFinVal = str(horaFin).strip()
            if duracionRangoMin and int(duracionRangoMin) > 0:
                durRangoVal = int(duracionRangoMin)
            if sesion and str(sesion).strip():
                sesionVal = str(sesion).strip()
            if minRr is not None and float(minRr) > 0:
                minRrVal = float(minRr)
            if usarEma200 is not None:
                usarEmaVal = bool(usarEma200)
            if usarImpulseMacd is not None:
                usarMacdVal = bool(usarImpulseMacd)
            if usarBreakEven is not None:
                usarBeVal = bool(usarBreakEven)

            modoEntradaVal = modoEntradaNorm or "OB_RETEST"
            if modoEntradaNorm is None and idCuenta:
                try:
                    ub_me = db.execute(text("SELECT modoEntrada FROM userBREAKOUT WHERE idCuenta = :idc AND symbol = :sym AND COALESCE(borrado,0)=0 LIMIT 1"), {"idc": int(idCuenta), "sym": symbol}).scalar()
                    if ub_me:
                        modoEntradaVal = str(ub_me).strip().upper()
                except Exception:
                    pass

            # 3. Calcular Rangos y Señales de Ruptura (simulado con el Capital real de la cuenta)
            calcResult = await asyncio.to_thread(
                calculateBreakoutRangeAndSignals,
                df=df,
                symbol=symbol,
                sesion=sesionVal,
                horaInicio=horaInicioVal,
                duracionRangoMin=durRangoVal,
                horaFin=horaFinVal,
                minRr=minRrVal,
                usarEma200=usarEmaVal,
                usarImpulseMacd=usarMacdVal,
                cuerpoVelaMin=cuerpoVelaVal,
                modoEntrada=modoEntradaVal,
                usarBreakEven=usarBeVal,
                initialCapital=accountCap,
                riskPct=allocPct
            )

            # 4. Formatear velas para la gráfica (últimas 360 velas = ~30h para incluir LDN y NY completos)
            df_live = df.tail(360)
            historyList = []
            localTz = pytz.timezone("America/Mexico_City")
            for idx, row in df_live.iterrows():
                ts_str = str(idx)
                time_ms = None
                if hasattr(idx, "strftime"):
                    ts_str = idx.strftime("%Y-%m-%d %H:%M")
                if hasattr(idx, "timestamp"):
                    if getattr(idx, "tzinfo", None) is None:
                        time_ms = int(localTz.localize(idx).timestamp() * 1000)
                    else:
                        time_ms = int(idx.timestamp() * 1000)
                from backend.core.market_hours import is_market_open_at as _is_mo_bo
                historyList.append({
                    "datetime": ts_str,
                    "timeMs": time_ms,
                    "open": round(float(row["open"]), 5),
                    "high": round(float(row["high"]), 5),
                    "low": round(float(row["low"]), 5),
                    "close": round(float(row["close"]), 5),
                    "volume": float(row.get("volume", 0.0) or 0.0),
                    "marketOpen": bool(_is_mo_bo(symbol, ts_str))
                })
            currentPx = float(df["close"].iloc[-1])
            totalBarsCached = len(df)
            _store_analysis_cache(cache_key, {
                "accountCap": accountCap,
                "allocPct": allocPct,
                "multRiesgoVal": multRiesgoVal,
                "adaptiveCfg": adaptiveCfg,
                "calcResult": calcResult,
                "totalBars": totalBarsCached,
                "historyList": historyList,
                "lastClose": currentPx
            })

        # 5. Consultar trade activo en trades para esta cuenta y símbolo (SIEMPRE FRESCO)
        activeTrade = None
        activeTradesList = []
        openTradeRows = []
        if idCuenta:
            openTradeRows = db.execute(text("""
                SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven,
                       margin_used, pnl, openTime, candleTime, status, ticketId
                FROM trades
                WHERE idCuenta = :idc
                  AND strategy IN ('BREAKOUT', 'BreakoutNY')
                  AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                  AND status = 'OPEN'
                ORDER BY idTrade ASC
            """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()

        if openTradeRows:
            activeTradesList = _enrich_single_strategy_open_trades(db, idCuenta, openTradeRows, fallback_px=currentPx)
            if activeTradesList:
                activeTrade = activeTradesList[0]

        return {
            "status": "success",
            "symbol": symbol,
            "timeframe": timeframe,
            "currentPrice": currentPx,
            "initialCapital": accountCap,
            "allocationPct": allocPct,
            "multiplicadorRiesgo": multRiesgoVal,
            "history": historyList,
            "currentRange": calcResult.get("currentRange"),
            "sessionZoom": calcResult.get("sessionZoom"),
            "signals": calcResult.get("signals", []),
            "backtest": None if live_only else {
                "metrics": _enrich_backtest_metrics(calcResult.get("metrics", {}), calcResult.get("trades", []), accountCap, db=db, idCuenta=idCuenta, symbol=symbol, alloc_pct=allocPct),
                "trades": calcResult.get("trades", []),
                "equityCurve": calcResult.get("equityCurve", []),
                "totalBars": totalBarsCached,
                "totalDays": int(days or 60),
                "initialCapital": accountCap
            },
            "adaptiveConfig": adaptiveCfg,
            "activeTrade": activeTrade,
            "activeTrades": activeTradesList
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en getBreakoutAnalysis para {symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/breakout/optimize/{symbol:path}")
async def optimizeBreakoutSymbolEndpoint(
    symbol: str,
    payload: Dict[str, Any] = {},
    idCuenta: Optional[int] = None,
    days: int = 60,
    db: Session = Depends(get_db)
):
    """
    Ejecuta el optimizador adaptativo para una emisora en la estrategia BREAKOUT.
    Determina la mejor sesión (NY vs. LONDRES), duración de rango, hora límite y R:R.
    """
    try:
        from backend.services.microBreakoutOptimizer import optimizeBreakoutForSymbol
        symbol = unquote(unquote(str(symbol or ""))).strip()
        effAccId = idCuenta or payload.get("idCuenta")
        res = await asyncio.to_thread(optimizeBreakoutForSymbol, symbol=symbol, days=days, idCuenta=effAccId)
        return res
    except Exception as e:
        logger.error(f"Error optimizando {symbol} para BREAKOUT: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/breakout/optimize-all")
async def optimizeAllBreakoutEndpoint(
    payload: Dict[str, Any] = {},
    idCuenta: Optional[int] = None,
    days: int = 60,
    db: Session = Depends(get_db)
):
    """
    Ejecuta el optimizador para todo el universo de emisoras y devuelve
    la tabla de recomendaciones institucionales para BREAKOUT.
    """
    try:
        from backend.services.microBreakoutOptimizer import optimizeAllBreakout
        effAccId = idCuenta or payload.get("idCuenta")
        res = await asyncio.to_thread(optimizeAllBreakout, days=days, idCuenta=effAccId)
        return {
            "status": "success",
            "totalAnalyzed": len(res),
            "recommendations": res
        }
    except Exception as e:
        logger.error(f"Error optimizando universo BREAKOUT: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

# ==============================================================================
# ENDPOINTS ESTRATEGIA 5: SILVER BULLET (ICT Liquidity Sweep + MSS + FVG)
# ==============================================================================

@router.get("/user-silverbullet/buscar")
def findUserSilverBullet(
    idUsuario: Optional[int] = None,
    symbol: str = "",
    idCuenta: Optional[int] = None,
    db: Session = Depends(get_db)
):
    symbol = unquote(unquote(str(symbol or ""))).strip()
    query = db.query(UserSilverBullet).filter(
        (UserSilverBullet.borrado == False) | (UserSilverBullet.borrado == None)
    )
    if idCuenta:
        query = query.filter(UserSilverBullet.idCuenta == idCuenta)
    elif idUsuario:
        query = query.filter(UserSilverBullet.idUsuario == idUsuario)

    if symbol:
        clean = symbol.replace("/", "").upper()
        items = query.all()
        matched = [r for r in items if r.symbol.replace("/", "").upper() == clean]
        if matched:
            r = matched[0]
            return {
                "id": r.id,
                "idUsuario": r.idUsuario,
                "idCuenta": r.idCuenta,
                "symbol": r.symbol,
                "Temporalidad": r.Temporalidad or "5min",
                "periodo": r.periodo or 60,
                "ventana": r.ventana or "ALL",
                "fvgMinPct": float(r.fvgMinPct if r.fvgMinPct is not None else 0.0001),
                "minAdx": float(r.minAdx if r.minAdx is not None else 15.0),
                "minRr": float(r.minRr if r.minRr is not None else 1.5),
                "maxRr": float(r.maxRr if r.maxRr is not None else 3.0),
                "usarFiltroHtf": bool(r.usarFiltroHtf if r.usarFiltroHtf is not None else False),
                "operar": bool(r.operar),
                "accionCierre": r.accionCierre or "Continua",
                "tipoCierre": r.tipoCierre or "Estructural",
                "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
                "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
                "multiplicadorRiesgo": float(r.multiplicadorRiesgo or 1.0),
                "origen": r.origen or "MANUAL",
                "estadoRecomendacion": r.estadoRecomendacion or "MANUAL"
            }
    return None


@router.get("/user-silverbullet/{idUsuario}")
def getUserSilverBulletList(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    if idCuenta:
        query = db.query(UserSilverBullet).filter(
            UserSilverBullet.idCuenta == idCuenta,
            (UserSilverBullet.borrado == False) | (UserSilverBullet.borrado == None)
        )
    else:
        query = db.query(UserSilverBullet).filter(
            UserSilverBullet.idUsuario == idUsuario,
            (UserSilverBullet.borrado == False) | (UserSilverBullet.borrado == None)
        )
    items = query.order_by(UserSilverBullet.symbol.asc()).all()

    results = []
    start_week_str = get_current_week_start_str()
    for r in items:
        target_account = r.idCuenta or idCuenta
        try:
            m_data = _get_real_trades_movimientos_data(r.symbol, r.symbol, idCuenta=target_account, strategy="SILVERBULLET", startDate=start_week_str, weeklyMode=True)
            s_data = m_data.get("summary", {})
            pnl_pct = float(s_data.get("plaPct", 0.0) or 0.0)
            net_profit = float(s_data.get("totalWeekPnl", 0.0) or 0.0)
            total_week_margin = float(s_data.get("totalWeekMargin", 0.0) or 0.0)
            closed_cnt = int(s_data.get("closedTrades", 0) or 0)
            open_cnt = int(s_data.get("openTrades", 0) or 0)
            win_cnt = int(s_data.get("winningTrades", 0) or 0)
            win_rate = float(s_data.get("wrUsd", s_data.get("winRate", 0.0)) or 0.0)
            open_pnl = round(sum(t.get("netPnl", 0.0) for t in m_data.get("trades", []) if t.get("status") == "OPEN"), 2)
            has_open = (open_cnt > 0)
        except Exception:
            pnl_pct = net_profit = total_week_margin = win_rate = open_pnl = 0.0
            closed_cnt = open_cnt = win_cnt = 0
            has_open = False

        results.append({
            "id": r.id,
            "idUsuario": r.idUsuario,
            "idCuenta": r.idCuenta,
            "symbol": r.symbol,
            "numerador": r.symbol,
            "denominador": "",
            "Temporalidad": r.Temporalidad or "5min",
            "temporalidad": r.Temporalidad or "5min",
            "periodo": r.periodo or 60,
            "dias": r.periodo or 60,
            "ventana": r.ventana or "ALL",
            "fvgMinPct": float(r.fvgMinPct if r.fvgMinPct is not None else 0.0001),
            "minAdx": float(r.minAdx if r.minAdx is not None else 15.0),
            "minRr": float(r.minRr if r.minRr is not None else 1.5),
            "maxRr": float(r.maxRr if r.maxRr is not None else 3.0),
            "usarFiltroHtf": bool(r.usarFiltroHtf if r.usarFiltroHtf is not None else False),
            "operar": bool(r.operar),
            "accionCierre": r.accionCierre or "Continua",
            "tipoCierre": r.tipoCierre or "Estructural",
            "modoEntrada": (getattr(r, "modoEntrada", None) or "OB_RETEST").upper(),
            "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
            "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
            "multiplicadorRiesgo": float(r.multiplicadorRiesgo if r.multiplicadorRiesgo is not None else 1.0),
            "origen": r.origen or "MANUAL",
            "estadoRecomendacion": r.estadoRecomendacion or "MANUAL",
            "hasOpenTrades": has_open,
            "pnlPct": pnl_pct,
            "netProfit": net_profit,
            "openPnl": open_pnl,
            "closedTrades": closed_cnt,
            "openTrades": open_cnt,
            "winningTrades": win_cnt,
            "winRate": win_rate,
            "plaPct": pnl_pct,
            "totalWeekMargin": total_week_margin
        })
    return annotate_strategy_list_compatibility(db, "SILVERBULLET", results)


@router.post("/user-silverbullet/guardar")
def saveUserSilverBullet(payload: UserSilverBulletCreate, db: Session = Depends(get_db)):
    _invalidate_analysis_cache("SILVERBULLET")
    try:
        payload.symbol = unquote(unquote(str(payload.symbol or ""))).strip()
        cuentaId = payload.idCuenta
        if not cuentaId:
            uc = db.query(UsuarioCuenta).filter(
                UsuarioCuenta.idUsuario == payload.idUsuario,
                UsuarioCuenta.activo == True
            ).order_by(UsuarioCuenta.idUsuarioCuenta.asc()).first()
            cuentaId = uc.idCuenta if uc else 1

        existing = db.query(UserSilverBullet).filter(
            UserSilverBullet.idCuenta == cuentaId,
            UserSilverBullet.symbol == payload.symbol
        ).order_by(UserSilverBullet.id.desc()).first()

        tf_val = payload.Temporalidad or "5min"
        per_val = int(payload.periodo or 60)
        vent_val = str(payload.ventana or "ALL").strip().upper()
        fvg_val = float(payload.fvgMinPct if payload.fvgMinPct is not None else 0.0001)
        adx_val = float(payload.minAdx if payload.minAdx is not None else 15.0)
        min_rr = float(payload.minRr if payload.minRr is not None else 1.5)
        max_rr = float(payload.maxRr if payload.maxRr is not None else 3.0)
        usar_htf = bool(payload.usarFiltroHtf) if payload.usarFiltroHtf is not None else False
        operar_val = bool(payload.operar) if payload.operar is not None else False
        usar_be = bool(payload.usarBreakEven) if payload.usarBreakEven is not None else True
        usar_tsl = bool(payload.usarTSL) if payload.usarTSL is not None else False
        mult_r = float(payload.multiplicadorRiesgo if payload.multiplicadorRiesgo is not None else 1.0)

        if existing:
            existing.idUsuario = payload.idUsuario
            existing.Temporalidad = tf_val
            existing.periodo = per_val
            existing.ventana = vent_val
            existing.fvgMinPct = fvg_val
            existing.minAdx = adx_val
            existing.minRr = min_rr
            existing.maxRr = max_rr
            existing.usarFiltroHtf = usar_htf
            existing.operar = operar_val
            existing.accionCierre = str(payload.accionCierre or "Continua").strip()
            existing.tipoCierre = str(payload.tipoCierre or "Estructural").strip()
            existing.usarBreakEven = usar_be
            existing.usarTSL = usar_tsl
            existing.modoEntrada = str(payload.modoEntrada or "SILVER_BULLET").strip().upper()
            existing.multiplicadorRiesgo = mult_r
            existing.borrado = False
            db.commit()
            db.refresh(existing)
            return {"status": "success", "message": f"Configuración SILVER BULLET actualizada para {payload.symbol}", "id": existing.id}
        else:
            new_item = UserSilverBullet(
                idUsuario=payload.idUsuario,
                idCuenta=cuentaId,
                symbol=payload.symbol,
                Temporalidad=tf_val,
                periodo=per_val,
                ventana=vent_val,
                fvgMinPct=fvg_val,
                minAdx=adx_val,
                minRr=min_rr,
                maxRr=max_rr,
                usarFiltroHtf=usar_htf,
                operar=operar_val,
                accionCierre=str(payload.accionCierre or "Continua").strip(),
                tipoCierre=str(payload.tipoCierre or "Estructural").strip(),
                usarBreakEven=usar_be,
                usarTSL=usar_tsl,
                modoEntrada=str(payload.modoEntrada or "SILVER_BULLET").strip().upper(),
                multiplicadorRiesgo=mult_r,
                origen="MANUAL",
                estadoRecomendacion="MANUAL",
                borrado=False
            )
            db.add(new_item)
            db.commit()
            db.refresh(new_item)
            return {"status": "success", "message": f"Par {payload.symbol} guardado en userSILVERBULLET", "id": new_item.id}
    except Exception as e:
        db.rollback()
        logger.error(f"Error guardando SILVER BULLET {payload.symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-silverbullet/borrar")
def deleteUserSilverBullet(payload: UserSilverBulletDelete, db: Session = Depends(get_db)):
    try:
        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserSilverBullet).filter(
            (UserSilverBullet.borrado == False) | (UserSilverBullet.borrado == None)
        )
        if payload.id:
            query = query.filter(UserSilverBullet.id == payload.id)
        elif payload.idCuenta:
            query = query.filter(UserSilverBullet.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserSilverBullet.idUsuario == payload.idUsuario)

        items = query.all()
        matched = [r for r in items if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            return {"status": "not_found", "message": f"No se encontró {payload.symbol} para borrar"}

        for r in matched:
            r.borrado = True
        db.commit()
        return {"status": "success", "message": f"Par {payload.symbol} eliminado de userSILVERBULLET"}
    except Exception as e:
        db.rollback()
        logger.error(f"Error borrando {payload.symbol} de userSILVERBULLET: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-silverbullet/update-operar")
def updateUserSilverBulletOperar(payload: UserSilverBulletOperarUpdate, db: Session = Depends(get_db)):
    try:
        if payload.id:
            target = db.query(UserSilverBullet).filter(UserSilverBullet.id == payload.id).first()
            if target:
                target.operar = bool(payload.operar)
                if getattr(target, "estadoRecomendacion", None) == "NUEVA":
                    target.estadoRecomendacion = "REVISADA"
                db.commit()
                return {"status": "success", "message": f"Estado actualizado para {target.symbol}", "estadoRecomendacion": getattr(target, "estadoRecomendacion", "MANUAL")}

        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserSilverBullet).filter(
            (UserSilverBullet.borrado == False) | (UserSilverBullet.borrado == None)
        )
        if payload.idCuenta:
            query = query.filter(UserSilverBullet.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserSilverBullet.idUsuario == payload.idUsuario)

        items = query.all()
        matched = [r for r in items if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            raise HTTPException(status_code=404, detail=f"No se encontró {payload.symbol}")

        for r in matched:
            r.operar = bool(payload.operar)
            if getattr(r, "estadoRecomendacion", None) == "NUEVA":
                r.estadoRecomendacion = "REVISADA"
        db.commit()
        return {"status": "success", "message": f"Estado actualizado para {payload.symbol}", "estadoRecomendacion": getattr(matched[0], "estadoRecomendacion", "MANUAL")}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        logger.error(f"Error actualizando operar SILVERBULLET para {payload.symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-silverbullet/update-be-tsl")
def updateUserSilverBulletBeTsl(payload: UserSilverBulletBeTslUpdate, db: Session = Depends(get_db)):
    try:
        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserSilverBullet).filter(
            (UserSilverBullet.borrado == False) | (UserSilverBullet.borrado == None)
        )
        if payload.idCuenta:
            query = query.filter(UserSilverBullet.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserSilverBullet.idUsuario == payload.idUsuario)

        items = query.all()
        matched = [r for r in items if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            raise HTTPException(status_code=404, detail=f"No se encontró {payload.symbol}")

        for r in matched:
            if payload.usarBreakEven is not None:
                r.usarBreakEven = bool(payload.usarBreakEven)
            if payload.usarTSL is not None:
                r.usarTSL = bool(payload.usarTSL)
        db.commit()
        return {"status": "success", "message": f"BE/TSL actualizados para {payload.symbol}"}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        logger.error(f"Error actualizando BE/TSL SILVERBULLET: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/trades/active-summary-silverbullet/{idCuenta}")
def getActiveSilverBulletTradesSummary(idCuenta: int, db: Session = Depends(get_db)):
    rows = db.execute(text("""
        SELECT idTrade, idCuenta, strategy, setup, symbol, direction,
               openTime, size, entryPrice, stopLoss, takeProfit, isBreakEven,
               margin_used, pnl, intervalo, candleTime, status, ticketId
        FROM trades
        WHERE idCuenta = :idc
          AND status = 'OPEN'
          AND (UPPER(strategy) LIKE '%%SILVER%%' OR UPPER(strategy) LIKE '%%BULLET%%')
        ORDER BY symbol, openTime ASC, idTrade ASC
    """), {"idc": idCuenta}).mappings().fetchall()
    return _enrich_single_strategy_open_trades(db, idCuenta, rows)


@router.post("/trades/close-silverbullet/{idCuenta}")
async def manual_close_silverbullet(
    idCuenta: int,
    payload: Dict[str, Any] = {},
    db: Session = Depends(get_db)
):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "SILVERBULLET", "UPPER(strategy) LIKE '%%SILVER%%' OR UPPER(strategy) LIKE '%%BULLET%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error cerrando SILVERBULLET {payload}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/silverbullet/analysis/{symbol:path}")
async def getSilverBulletAnalysis(
    symbol: str,
    timeframe: str = "5min",
    days: int = 60,
    idCuenta: Optional[int] = None,
    multiplicadorRiesgo: Optional[float] = None,
    ventana: Optional[str] = None,
    fvgMinPct: Optional[float] = None,
    minAdx: Optional[float] = None,
    minRr: Optional[float] = None,
    maxRr: Optional[float] = None,
    usarFiltroHtf: Optional[bool] = None,
    usarBreakEven: Optional[bool] = None,
    modoEntrada: Optional[str] = None,
    live_only: bool = False,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    try:
        import pytz
        from backend.services.microSilverBullet import (
            fetchSilverBulletCandlesHistory,
            calculateSilverBulletAnalysis,
            getAdaptiveConfigForSilverBullet
        )

        symbol = unquote(unquote(str(symbol or ""))).strip()
        tf_lower = str(timeframe or "5min").lower().strip()
        if ventana is not None:
            ventana = unquote(unquote(str(ventana))).strip().upper() or None

        cache_key = (
            "SILVERBULLET", symbol.upper(), tf_lower, int(days or 60), idCuenta,
            round(float(multiplicadorRiesgo), 3) if multiplicadorRiesgo is not None else None,
            ventana,
            round(float(fvgMinPct), 6) if fvgMinPct is not None else None,
            round(float(minAdx), 2) if minAdx is not None else None,
            round(float(minRr), 2) if minRr is not None else None,
            round(float(maxRr), 2) if maxRr is not None else None,
            usarFiltroHtf, usarBreakEven,
            str(modoEntrada or "").strip().upper() or None
        )
        now_ts = time.time()
        cached_entry = _analysis_cache.get(cache_key)

        if cached_entry and (now_ts - cached_entry[0] < 45.0):
            base = cached_entry[1]
            accountCap = base["accountCap"]
            allocPct = base["allocPct"]
            multRiesgoVal = base["multRiesgoVal"]
            adaptiveCfg = base["adaptiveCfg"]
            calcResult = dict(base["calcResult"])
            totalBarsCached = base["totalBars"]
            historyList = list(base["historyList"])
            patched_px = _patch_last_candle_with_live_tick(historyList, symbol)
            currentPx = float(patched_px) if (patched_px and patched_px > 0) else base["lastClose"]
        else:
            limitCandles = max(500, min(3500, int(days or 60) * 150))
            df = await asyncio.to_thread(fetchSilverBulletCandlesHistory, symbol, tf_lower, max(15, int(days or 60)), limitCandles)
            if df.empty or len(df) < 35:
                raise HTTPException(status_code=404, detail=f"Sin velas suficientes para {symbol} en temporalidad {timeframe}")

            adaptiveCfg = getAdaptiveConfigForSilverBullet(db, symbol)
            ventanaVal = str(adaptiveCfg.get("ventana", "ALL")).upper()
            fvgMinVal = float(adaptiveCfg.get("fvgMinPct", 0.0001))
            minAdxVal = float(adaptiveCfg.get("minAdx", 15.0))
            minRrVal = float(adaptiveCfg.get("minRr", 1.5))
            maxRrVal = float(adaptiveCfg.get("maxRr", 3.0))
            usarHtfVal = bool(adaptiveCfg.get("usarFiltroHtf", False))
            usarBeVal = bool(adaptiveCfg.get("usarBreakEven", True))
            modoEntradaVal = str(adaptiveCfg.get("modoEntrada") or "SILVER_BULLET").strip().upper()

            accountCap = 1000.0
            allocPct = 1.0
            multRiesgoVal = 1.0

            if idCuenta:
                accRow = db.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc LIMIT 1"), {"idc": idCuenta}).fetchone()
                baseRiesgo = 1.0
                if accRow:
                    if accRow[0]:
                        accountCap = _get_strategy_allocated_capital(db, idCuenta, "SILVERBULLET", float(accRow[0]))
                    if accRow[1] is not None and float(accRow[1]) > 0:
                        baseRiesgo = float(accRow[1])

                userCfgRow = db.execute(text("""
                    SELECT ventana, fvgMinPct, minAdx, minRr, maxRr, usarFiltroHtf, usarBreakEven, multiplicadorRiesgo, modoEntrada
                    FROM userSILVERBULLET
                    WHERE idCuenta = :idc AND (symbol = :sym OR REPLACE(symbol, '/', '') = REPLACE(:sym, '/', ''))
                      AND (borrado = 0 OR borrado IS NULL)
                    LIMIT 1
                """), {"idc": idCuenta, "sym": symbol}).mappings().fetchone()
                if userCfgRow:
                    if userCfgRow.get("ventana"): ventanaVal = str(userCfgRow["ventana"]).upper()
                    if userCfgRow.get("fvgMinPct") is not None: fvgMinVal = float(userCfgRow["fvgMinPct"])
                    if userCfgRow.get("minAdx") is not None: minAdxVal = float(userCfgRow["minAdx"])
                    if userCfgRow.get("minRr") is not None: minRrVal = float(userCfgRow["minRr"])
                    if userCfgRow.get("maxRr") is not None: maxRrVal = float(userCfgRow["maxRr"])
                    if userCfgRow.get("usarFiltroHtf") is not None: usarHtfVal = bool(userCfgRow["usarFiltroHtf"])
                    if userCfgRow.get("usarBreakEven") is not None: usarBeVal = bool(userCfgRow["usarBreakEven"])
                    if userCfgRow.get("multiplicadorRiesgo") is not None: multRiesgoVal = float(userCfgRow["multiplicadorRiesgo"])
                    if userCfgRow.get("modoEntrada"): modoEntradaVal = str(userCfgRow["modoEntrada"]).strip().upper()

                if multiplicadorRiesgo is not None:
                    multRiesgoVal = max(0.1, float(multiplicadorRiesgo))
                allocPct = round(baseRiesgo * multRiesgoVal, 2)

            if ventana: ventanaVal = ventana
            if fvgMinPct is not None and float(fvgMinPct) > 0: fvgMinVal = float(fvgMinPct)
            if minAdx is not None and float(minAdx) >= 0: minAdxVal = float(minAdx)
            if minRr is not None and float(minRr) > 0: minRrVal = float(minRr)
            if maxRr is not None and float(maxRr) > 0: maxRrVal = float(maxRr)
            if usarFiltroHtf is not None: usarHtfVal = bool(usarFiltroHtf)
            if usarBreakEven is not None: usarBeVal = bool(usarBreakEven)
            if modoEntrada and str(modoEntrada).strip(): modoEntradaVal = str(modoEntrada).strip().upper()

            calcResult = await asyncio.to_thread(
                calculateSilverBulletAnalysis,
                df=df,
                symbol=symbol,
                ventana=ventanaVal,
                fvgMinPct=fvgMinVal,
                minAdx=minAdxVal,
                minRr=minRrVal,
                maxRr=maxRrVal,
                usarFiltroHtf=usarHtfVal,
                usarBreakEven=usarBeVal,
                initialCapital=accountCap,
                riskPct=allocPct,
                modoEntrada=modoEntradaVal
            )

            df_live = df.tail(360)
            historyList = []
            localTz = pytz.timezone("America/Mexico_City")
            for idx, row in df_live.iterrows():
                ts_str = idx.strftime("%Y-%m-%d %H:%M") if hasattr(idx, "strftime") else str(idx)
                time_ms = None
                if hasattr(idx, "timestamp"):
                    if getattr(idx, "tzinfo", None) is None:
                        time_ms = int(localTz.localize(idx).timestamp() * 1000)
                    else:
                        time_ms = int(idx.timestamp() * 1000)
                from backend.core.market_hours import is_market_open_at as _is_mo_bo
                historyList.append({
                    "datetime": ts_str,
                    "timeMs": time_ms,
                    "open": round(float(row["open"]), 5),
                    "high": round(float(row["high"]), 5),
                    "low": round(float(row["low"]), 5),
                    "close": round(float(row["close"]), 5),
                    "volume": float(row.get("volume", 0.0) or 0.0),
                    "marketOpen": bool(_is_mo_bo(symbol, ts_str))
                })
            currentPx = float(df["close"].iloc[-1])
            totalBarsCached = len(df)
            _store_analysis_cache(cache_key, {
                "accountCap": accountCap,
                "allocPct": allocPct,
                "multRiesgoVal": multRiesgoVal,
                "adaptiveCfg": adaptiveCfg,
                "calcResult": calcResult,
                "totalBars": totalBarsCached,
                "historyList": historyList,
                "lastClose": currentPx
            })

        activeTrade = None
        activeTradesList = []
        if idCuenta:
            openTradeRows = db.execute(text("""
                SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven,
                       margin_used, pnl, openTime, candleTime, status, ticketId
                FROM trades
                WHERE idCuenta = :idc
                  AND (UPPER(strategy) LIKE '%%SILVER%%' OR UPPER(strategy) LIKE '%%BULLET%%')
                  AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                  AND status = 'OPEN'
                ORDER BY idTrade ASC
            """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()
            activeTradesList = _enrich_single_strategy_open_trades(db, idCuenta, openTradeRows, fallback_px=currentPx)
            if activeTradesList:
                activeTrade = activeTradesList[0]

        return {
            "status": "success",
            "symbol": symbol,
            "timeframe": timeframe,
            "currentPrice": currentPx,
            "initialCapital": accountCap,
            "allocationPct": allocPct,
            "multiplicadorRiesgo": multRiesgoVal,
            "history": historyList,
            "currentWindow": calcResult.get("currentWindow"),
            "sessionZoom": calcResult.get("sessionZoom"),
            "signals": calcResult.get("signals", []),
            "backtest": None if live_only else {
                "metrics": _enrich_backtest_metrics(calcResult.get("metrics", {}), calcResult.get("trades", []), accountCap, db=db, idCuenta=idCuenta, symbol=symbol, alloc_pct=allocPct),
                "trades": calcResult.get("trades", []),
                "equityCurve": calcResult.get("equityCurve", []),
                "totalBars": totalBarsCached,
                "totalDays": int(days or 60),
                "initialCapital": accountCap
            },
            "adaptiveConfig": adaptiveCfg,
            "activeTrade": activeTrade,
            "activeTrades": activeTradesList
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en getSilverBulletAnalysis para {symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/silverbullet/optimize/{symbol:path}")
async def optimizeSilverBulletSymbolEndpoint(
    symbol: str,
    payload: Dict[str, Any] = {},
    idCuenta: Optional[int] = None,
    days: int = 60,
    db: Session = Depends(get_db)
):
    try:
        from backend.services.microSilverBulletOptimizer import optimizeSilverBulletForSymbol
        symbol = unquote(unquote(str(symbol or ""))).strip()
        effAccId = idCuenta or payload.get("idCuenta")
        return await asyncio.to_thread(optimizeSilverBulletForSymbol, symbol=symbol, days=days, idCuenta=effAccId)
    except Exception as e:
        logger.error(f"Error optimizando {symbol} para SILVERBULLET: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/silverbullet/optimize-all")
async def optimizeAllSilverBulletEndpoint(
    payload: Dict[str, Any] = {},
    idCuenta: Optional[int] = None,
    days: int = 60,
    db: Session = Depends(get_db)
):
    try:
        from backend.services.microSilverBulletOptimizer import optimizeAllSilverBullet
        effAccId = idCuenta or payload.get("idCuenta")
        res = await asyncio.to_thread(optimizeAllSilverBullet, days=days, idCuenta=effAccId)
        return {"status": "success", "totalAnalyzed": len(res), "recommendations": res}
    except Exception as e:
        logger.error(f"Error optimizando universo SILVERBULLET: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# ==============================================================================
# ENDPOINTS ESTRATEGIA 6: QTREND (SuperTrend ATR Stop + Q-Trend EMAs)
# ==============================================================================

@router.get("/user-qtrend/buscar")
def findUserQTrend(
    idUsuario: Optional[int] = None,
    symbol: str = "",
    idCuenta: Optional[int] = None,
    db: Session = Depends(get_db)
):
    symbol = unquote(unquote(str(symbol or ""))).strip()
    query = db.query(UserQTrend).filter(
        (UserQTrend.borrado == False) | (UserQTrend.borrado == None)
    )
    if idCuenta:
        query = query.filter(UserQTrend.idCuenta == idCuenta)
    elif idUsuario:
        query = query.filter(UserQTrend.idUsuario == idUsuario)

    if symbol:
        clean = symbol.replace("/", "").upper()
        matched = [r for r in query.all() if r.symbol.replace("/", "").upper() == clean]
        if matched:
            r = matched[0]
            return {
                "id": r.id,
                "idUsuario": r.idUsuario,
                "idCuenta": r.idCuenta,
                "symbol": r.symbol,
                "Temporalidad": r.Temporalidad or "15min",
                "periodo": r.periodo or 60,
                "supertrendPeriod": int(r.supertrendPeriod or 10),
                "supertrendMultiplier": float(r.supertrendMultiplier or 3.0),
                "qtrendFast": int(r.qtrendFast or 11),
                "qtrendSlow": int(r.qtrendSlow or 26),
                "minRr": float(r.minRr if r.minRr is not None else 1.5),
                "maxCrossAge": int(r.maxCrossAge or 3),
                "usarFiltroAtr": bool(r.usarFiltroAtr if r.usarFiltroAtr is not None else True),
                "operar": bool(r.operar),
                "accionCierre": r.accionCierre or "Continua",
                "tipoCierre": r.tipoCierre or "Estructural",
                "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
                "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
                "multiplicadorRiesgo": float(r.multiplicadorRiesgo or 1.0),
                "origen": r.origen or "MANUAL",
                "estadoRecomendacion": r.estadoRecomendacion or "MANUAL"
            }
    return None


@router.get("/user-qtrend/{idUsuario}")
def getUserQTrendList(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    if idCuenta:
        query = db.query(UserQTrend).filter(
            UserQTrend.idCuenta == idCuenta,
            (UserQTrend.borrado == False) | (UserQTrend.borrado == None)
        )
    else:
        query = db.query(UserQTrend).filter(
            UserQTrend.idUsuario == idUsuario,
            (UserQTrend.borrado == False) | (UserQTrend.borrado == None)
        )
    items = query.order_by(UserQTrend.symbol.asc()).all()

    results = []
    start_week_str = get_current_week_start_str()
    for r in items:
        target_account = r.idCuenta or idCuenta
        try:
            m_data = _get_real_trades_movimientos_data(r.symbol, r.symbol, idCuenta=target_account, strategy="QTREND", startDate=start_week_str, weeklyMode=True)
            s_data = m_data.get("summary", {})
            pnl_pct = float(s_data.get("plaPct", 0.0) or 0.0)
            net_profit = float(s_data.get("totalWeekPnl", 0.0) or 0.0)
            total_week_margin = float(s_data.get("totalWeekMargin", 0.0) or 0.0)
            closed_cnt = int(s_data.get("closedTrades", 0) or 0)
            open_cnt = int(s_data.get("openTrades", 0) or 0)
            win_cnt = int(s_data.get("winningTrades", 0) or 0)
            win_rate = float(s_data.get("wrUsd", s_data.get("winRate", 0.0)) or 0.0)
            open_pnl = round(sum(t.get("netPnl", 0.0) for t in m_data.get("trades", []) if t.get("status") == "OPEN"), 2)
            has_open = (open_cnt > 0)
        except Exception:
            pnl_pct = net_profit = total_week_margin = win_rate = open_pnl = 0.0
            closed_cnt = open_cnt = win_cnt = 0
            has_open = False

        results.append({
            "id": r.id,
            "idUsuario": r.idUsuario,
            "idCuenta": r.idCuenta,
            "symbol": r.symbol,
            "numerador": r.symbol,
            "denominador": "",
            "Temporalidad": r.Temporalidad or "15min",
            "temporalidad": r.Temporalidad or "15min",
            "periodo": r.periodo or 60,
            "dias": r.periodo or 60,
            "supertrendPeriod": int(r.supertrendPeriod or 10),
            "supertrendMultiplier": float(r.supertrendMultiplier or 3.0),
            "qtrendFast": int(r.qtrendFast or 11),
            "qtrendSlow": int(r.qtrendSlow or 26),
            "minRr": float(r.minRr if r.minRr is not None else 1.5),
            "maxCrossAge": int(r.maxCrossAge or 3),
            "usarFiltroAtr": bool(r.usarFiltroAtr if r.usarFiltroAtr is not None else True),
            "operar": bool(r.operar),
            "accionCierre": r.accionCierre or "Continua",
            "tipoCierre": r.tipoCierre or "Estructural",
            "modoEntrada": (getattr(r, "modoEntrada", None) or "OB_RETEST").upper(),
            "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
            "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
            "multiplicadorRiesgo": float(r.multiplicadorRiesgo if r.multiplicadorRiesgo is not None else 1.0),
            "origen": r.origen or "MANUAL",
            "estadoRecomendacion": r.estadoRecomendacion or "MANUAL",
            "hasOpenTrades": has_open,
            "pnlPct": pnl_pct,
            "plaPct": pnl_pct,
            "totalWeekMargin": total_week_margin,
            "netProfit": net_profit,
            "openPnl": open_pnl,
            "closedTrades": closed_cnt,
            "openTrades": open_cnt,
            "winningTrades": win_cnt,
            "winRate": win_rate
        })
    return annotate_strategy_list_compatibility(db, "QTREND", results)


@router.post("/user-qtrend/guardar")
def saveUserQTrend(payload: UserQTrendCreate, db: Session = Depends(get_db)):
    _invalidate_analysis_cache("QTREND")
    try:
        payload.symbol = unquote(unquote(str(payload.symbol or ""))).strip()
        cuentaId = payload.idCuenta
        if not cuentaId:
            uc = db.query(UsuarioCuenta).filter(
                UsuarioCuenta.idUsuario == payload.idUsuario,
                UsuarioCuenta.activo == True
            ).order_by(UsuarioCuenta.idUsuarioCuenta.asc()).first()
            cuentaId = uc.idCuenta if uc else 1

        existing = db.query(UserQTrend).filter(
            UserQTrend.idCuenta == cuentaId,
            UserQTrend.symbol == payload.symbol
        ).order_by(UserQTrend.id.desc()).first()

        tf_val = payload.Temporalidad or "15min"
        per_val = int(payload.periodo or 60)
        st_per = int(payload.supertrendPeriod or 10)
        st_mult = float(payload.supertrendMultiplier or 3.0)
        q_fast = int(payload.qtrendFast or 11)
        q_slow = max(q_fast + 2, int(payload.qtrendSlow or 26))
        min_rr = float(payload.minRr if payload.minRr is not None else 1.5)
        max_age = int(payload.maxCrossAge or 3)
        usar_atr = bool(payload.usarFiltroAtr) if payload.usarFiltroAtr is not None else True
        operar_val = bool(payload.operar) if payload.operar is not None else False
        usar_be = bool(payload.usarBreakEven) if payload.usarBreakEven is not None else True
        usar_tsl = bool(payload.usarTSL) if payload.usarTSL is not None else False
        mult_r = float(payload.multiplicadorRiesgo if payload.multiplicadorRiesgo is not None else 1.0)

        if existing:
            existing.idUsuario = payload.idUsuario
            existing.Temporalidad = tf_val
            existing.periodo = per_val
            existing.supertrendPeriod = st_per
            existing.supertrendMultiplier = st_mult
            existing.qtrendFast = q_fast
            existing.qtrendSlow = q_slow
            existing.minRr = min_rr
            existing.maxCrossAge = max_age
            existing.usarFiltroAtr = usar_atr
            existing.operar = operar_val
            existing.accionCierre = str(payload.accionCierre or "Continua").strip()
            existing.tipoCierre = str(payload.tipoCierre or "Estructural").strip()
            existing.usarBreakEven = usar_be
            existing.usarTSL = usar_tsl
            existing.multiplicadorRiesgo = mult_r
            existing.borrado = False
            db.commit()
            db.refresh(existing)
            return {"status": "success", "message": f"Configuración QTREND actualizada para {payload.symbol}", "id": existing.id}
        else:
            new_item = UserQTrend(
                idUsuario=payload.idUsuario,
                idCuenta=cuentaId,
                symbol=payload.symbol,
                Temporalidad=tf_val,
                periodo=per_val,
                supertrendPeriod=st_per,
                supertrendMultiplier=st_mult,
                qtrendFast=q_fast,
                qtrendSlow=q_slow,
                minRr=min_rr,
                maxCrossAge=max_age,
                usarFiltroAtr=usar_atr,
                operar=operar_val,
                accionCierre=str(payload.accionCierre or "Continua").strip(),
                tipoCierre=str(payload.tipoCierre or "Estructural").strip(),
                usarBreakEven=usar_be,
                usarTSL=usar_tsl,
                multiplicadorRiesgo=mult_r,
                origen="MANUAL",
                estadoRecomendacion="MANUAL",
                borrado=False
            )
            db.add(new_item)
            db.commit()
            db.refresh(new_item)
            return {"status": "success", "message": f"Par {payload.symbol} guardado en userQTREND", "id": new_item.id}
    except Exception as e:
        db.rollback()
        logger.error(f"Error guardando QTREND {payload.symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-qtrend/borrar")
def deleteUserQTrend(payload: UserQTrendDelete, db: Session = Depends(get_db)):
    try:
        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserQTrend).filter((UserQTrend.borrado == False) | (UserQTrend.borrado == None))
        if payload.id:
            query = query.filter(UserQTrend.id == payload.id)
        elif payload.idCuenta:
            query = query.filter(UserQTrend.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserQTrend.idUsuario == payload.idUsuario)

        matched = [r for r in query.all() if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            return {"status": "not_found", "message": f"No se encontró {payload.symbol}"}
        for r in matched:
            r.borrado = True
        db.commit()
        return {"status": "success", "message": f"Par {payload.symbol} eliminado de userQTREND"}
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-qtrend/update-operar")
def updateUserQTrendOperar(payload: UserQTrendOperarUpdate, db: Session = Depends(get_db)):
    try:
        if payload.id:
            target = db.query(UserQTrend).filter(UserQTrend.id == payload.id).first()
            if target:
                target.operar = bool(payload.operar)
                db.commit()
                return {"status": "success", "message": f"Estado QTREND actualizado para {target.symbol}"}
        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserQTrend).filter((UserQTrend.borrado == False) | (UserQTrend.borrado == None))
        if payload.idCuenta:
            query = query.filter(UserQTrend.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserQTrend.idUsuario == payload.idUsuario)
        matched = [r for r in query.all() if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            raise HTTPException(status_code=404, detail=f"No se encontró {payload.symbol}")
        for r in matched:
            r.operar = bool(payload.operar)
        db.commit()
        return {"status": "success", "message": f"Estado QTREND actualizado para {payload.symbol}"}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/trades/active-summary-qtrend/{idCuenta}")
def getActiveQTrendTradesSummary(idCuenta: int, db: Session = Depends(get_db)):
    sql = text("""
        SELECT idTrade, idCuenta, strategy, setup, symbol, direction,
               openTime, size, entryPrice, stopLoss, takeProfit, isBreakEven,
               margin_used, pnl, intervalo, candleTime, status, ticketId
        FROM trades
        WHERE idCuenta = :idc
          AND status = 'OPEN'
          AND UPPER(strategy) LIKE '%%QTREND%%'
        ORDER BY symbol, openTime ASC, idTrade ASC
    """)
    rows = db.execute(sql, {"idc": idCuenta}).mappings().fetchall()
    if not rows:
        return []

    excent_positions = get_excent_positions_map(idCuenta, db)
    results = []
    for r in rows:
        sym = str(r["symbol"] or r["setup"] or "").strip()
        clean = sym.replace("/", "").upper()
        d_str = str(r["direction"] or "LARGO").upper()
        is_long = ("LARG" in d_str or "BUY" in d_str)
        sz = float(r["size"] or 0.0)
        ep = float(r["entryPrice"] or 0.0)
        sl = float(r["stopLoss"]) if r.get("stopLoss") is not None else None
        tp = float(r["takeProfit"]) if r.get("takeProfit") is not None else None
        mg = float(r["margin_used"] or 0.0)
        ticket = str(r.get("ticketId") or "").strip()

        row_s = db.execute(text("SELECT pip, priceOffset FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean}).fetchone()
        pip_size = float(row_s[0]) if row_s and row_s[0] is not None and float(row_s[0]) > 0 else (0.01 if "JPY" in sym else 0.0001)
        p_offset = float(row_s[1]) if row_s and len(row_s) > 1 and row_s[1] is not None else 0.0

        ex_pos = excent_positions.get(ticket) if (excent_positions and ticket) else None
        if ex_pos:
            cur_px = float(ex_pos["currentPrice"]) if ex_pos.get("currentPrice") else float(ep or 1.0)
            item_pnl = round(float(ex_pos.get("netProfit", 0.0)), 2)
            pips_val = round(((cur_px - ep) if is_long else (ep - cur_px)) / pip_size, 1) if pip_size > 0 else 0.0
            if ex_pos.get("marginRequired") is not None and ex_pos["marginRequired"] > 0:
                mg = float(ex_pos["marginRequired"])
        else:
            fx_px = get_forex_live_price(sym, idCuenta=idCuenta, db=db)
            if fx_px is not None and float(fx_px) > 0:
                cur_px = float(fx_px)
            else:
                live_px = get_live_price_from_mt5(sym, direction=d_str)
                if live_px is not None and float(live_px) > 0:
                    cur_px = float(live_px)
                else:
                    row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
                    cur_px = float(row_c[0]) if row_c and row_c[0] else float(ep or 1.0)
                if p_offset != 0.0:
                    cur_px = cur_px + p_offset
            item_pnl, pips_val, _, _ = calculate_unrealized_pnl(
                symbol=sym, direction=d_str, entry_price=ep, current_price=cur_px, size=sz, pip_size=pip_size
            )
            item_pnl = round(float(item_pnl or 0.0), 2)
            pips_val = round(float(pips_val or 0.0), 1)

        progress_pct = 0.0
        if ep > 0:
            diff_px = (cur_px - ep) if is_long else (ep - cur_px)
            if diff_px >= 0 and tp is not None and abs(tp - ep) > 1e-9:
                progress_pct = round(min(150.0, (diff_px / abs(tp - ep)) * 100.0), 1)
            elif diff_px < 0 and sl is not None and abs(ep - sl) > 1e-9:
                progress_pct = round(max(-150.0, (diff_px / abs(ep - sl)) * 100.0), 1)

        dt_v = r.get("openTime") or r.get("candleTime")
        results.append({
            "idTrade": r["idTrade"],
            "symbol": sym,
            "direction": d_str,
            "isLong": is_long,
            "size": sz,
            "entryPrice": ep,
            "currentPrice": round(cur_px, 5),
            "stopLoss": sl,
            "takeProfit": tp,
            "isBreakEven": bool(r.get("isBreakEven", 0)),
            "margin": round(mg, 2),
            "pnl": item_pnl,
            "pips": pips_val,
            "tpPnlUsd": _calc_target_pnl_usd(sym, d_str, ep, tp, sz, pip_size),
            "slPnlUsd": _calc_target_pnl_usd(sym, d_str, ep, sl, sz, pip_size),
            "progressPct": progress_pct,
            "ticketId": ticket,
            "openTime": dt_v.strftime("%Y-%m-%d %H:%M") if hasattr(dt_v, "strftime") else str(dt_v or "")
        })
    return results


@router.post("/trades/close-qtrend/{idCuenta}")
async def manual_close_qtrend(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        from backend.services.trade_executor import execute_single_asset_close
        symbol = unquote(unquote(str(payload.get("symbol") or ""))).strip()
        idTrade = payload.get("idTrade")
        if idTrade:
            rows = db.execute(text("""
                SELECT * FROM trades
                WHERE idCuenta = :idc AND idTrade = :idt AND status = 'OPEN'
            """), {"idc": idCuenta, "idt": int(idTrade)}).mappings().fetchall()
        elif symbol:
            rows = db.execute(text("""
                SELECT * FROM trades
                WHERE idCuenta = :idc AND status = 'OPEN' AND UPPER(strategy) LIKE '%%QTREND%%'
                  AND (UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', '')) OR setup = :sym)
                ORDER BY idTrade ASC
            """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()
        else:
            rows = db.execute(text("""
                SELECT * FROM trades
                WHERE idCuenta = :idc AND status = 'OPEN' AND UPPER(strategy) LIKE '%%QTREND%%'
                ORDER BY idTrade ASC
            """), {"idc": idCuenta}).mappings().fetchall()

        if not rows:
            return {"status": "ok", "closed": 0, "message": f"No hay posiciones abiertas de QTREND para {symbol or 'esta cuenta'}"}

        closed_count = 0
        errors = []
        for r in rows:
            t_sym = str(r.get("symbol") or symbol)
            d = str(r.get("direction") or "LARGO").upper()
            px = get_live_price_from_mt5(t_sym, direction=d)
            if not px or float(px) <= 0:
                clean = t_sym.replace("/", "").upper()
                row_c = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s ORDER BY timestamp DESC LIMIT 1"), {"s": clean}).fetchone()
                px = float(row_c[0]) if row_c and row_c[0] else float(r.get("entryPrice") or 0.0)
            res = await asyncio.to_thread(
                execute_single_asset_close,
                dbSession=db,
                idCuenta=idCuenta,
                tradeRow=dict(r),
                strategy="QTREND",
                exitPrice=float(px),
                closeReason="Cierre Manual de Emergencia QTREND"
            )
            if isinstance(res, dict) and res.get("success"):
                closed_count += 1
            else:
                errors.append(str(res.get("error") if isinstance(res, dict) else res))

        _invalidate_analysis_cache("QTREND")
        if closed_count == 0 and errors:
            return {"status": "error", "closed": 0, "message": f"No se pudo cerrar QTREND: {'; '.join(errors)}"}
        return {
            "status": "success",
            "closed": closed_count,
            "message": f"Cierre QTREND ejecutado: {closed_count} posición(es) cerradas" + (f" (Avisos: {'; '.join(errors)})" if errors else "")
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en manual_close_qtrend cuenta #{idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/qtrend/analysis/{symbol:path}")
async def getQTrendAnalysis(
    symbol: str,
    timeframe: str = "15min",
    days: int = 60,
    idCuenta: Optional[int] = None,
    multiplicadorRiesgo: Optional[float] = None,
    supertrendPeriod: Optional[int] = None,
    supertrendMultiplier: Optional[float] = None,
    qtrendFast: Optional[int] = None,
    qtrendSlow: Optional[int] = None,
    minRr: Optional[float] = None,
    maxCrossAge: Optional[int] = None,
    usarFiltroAtr: Optional[bool] = None,
    usarBreakEven: Optional[bool] = None,
    live_only: bool = False,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    try:
        import pytz
        from backend.services.microQTrend import (
            fetchQTrendCandlesHistory,
            calculateQTrendAnalysis,
            getAdaptiveConfigForQTrend
        )

        symbol = unquote(unquote(str(symbol or ""))).strip()
        tf_lower = str(timeframe or "15min").lower().strip()

        cache_key = (
            "QTREND", symbol.upper(), tf_lower, int(days or 60), idCuenta,
            round(float(multiplicadorRiesgo), 3) if multiplicadorRiesgo is not None else None,
            supertrendPeriod,
            round(float(supertrendMultiplier), 2) if supertrendMultiplier is not None else None,
            qtrendFast, qtrendSlow,
            round(float(minRr), 2) if minRr is not None else None,
            maxCrossAge, usarFiltroAtr, usarBreakEven
        )
        now_ts = time.time()
        cached_entry = _analysis_cache.get(cache_key)

        if cached_entry and (now_ts - cached_entry[0] < 45.0):
            base = cached_entry[1]
            accountCap = base["accountCap"]
            allocPct = base["allocPct"]
            multRiesgoVal = base["multRiesgoVal"]
            adaptiveCfg = base["adaptiveCfg"]
            calcResult = dict(base["calcResult"])
            totalBarsCached = base["totalBars"]
            historyList = list(base["historyList"])
            patched_px = _patch_last_candle_with_live_tick(historyList, symbol)
            currentPx = float(patched_px) if (patched_px and patched_px > 0) else base["lastClose"]
        else:
            limitCandles = max(500, min(3500, int(days or 60) * 100))
            df = await asyncio.to_thread(fetchQTrendCandlesHistory, symbol, tf_lower, max(20, int(days or 60)), limitCandles)
            if df.empty or len(df) < 40:
                raise HTTPException(status_code=404, detail=f"Sin velas suficientes para {symbol} en {timeframe}")

            adaptiveCfg = getAdaptiveConfigForQTrend(db, symbol)
            stPerVal = int(adaptiveCfg.get("supertrendPeriod", 10))
            stMultVal = float(adaptiveCfg.get("supertrendMultiplier", 3.0))
            qFastVal = int(adaptiveCfg.get("qtrendFast", 11))
            qSlowVal = int(adaptiveCfg.get("qtrendSlow", 26))
            minRrVal = float(adaptiveCfg.get("minRr", 1.5))
            maxAgeVal = int(adaptiveCfg.get("maxCrossAge", 3))
            usarAtrVal = bool(adaptiveCfg.get("usarFiltroAtr", True))
            usarBeVal = bool(adaptiveCfg.get("usarBreakEven", True))

            accountCap = 1000.0
            allocPct = 1.0
            multRiesgoVal = 1.0

            if idCuenta:
                accRow = db.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc LIMIT 1"), {"idc": idCuenta}).fetchone()
                baseRiesgo = 1.0
                if accRow:
                    if accRow[0]: accountCap = _get_strategy_allocated_capital(db, idCuenta, "QTREND", float(accRow[0]))
                    if accRow[1] is not None and float(accRow[1]) > 0: baseRiesgo = float(accRow[1])

                userCfgRow = db.execute(text("""
                    SELECT supertrendPeriod, supertrendMultiplier, qtrendFast, qtrendSlow,
                           minRr, maxCrossAge, usarFiltroAtr, usarBreakEven, multiplicadorRiesgo
                    FROM userQTREND
                    WHERE idCuenta = :idc AND (symbol = :sym OR REPLACE(symbol, '/', '') = REPLACE(:sym, '/', ''))
                      AND (borrado = 0 OR borrado IS NULL)
                    LIMIT 1
                """), {"idc": idCuenta, "sym": symbol}).mappings().fetchone()
                if userCfgRow:
                    if userCfgRow.get("supertrendPeriod"): stPerVal = int(userCfgRow["supertrendPeriod"])
                    if userCfgRow.get("supertrendMultiplier") is not None: stMultVal = float(userCfgRow["supertrendMultiplier"])
                    if userCfgRow.get("qtrendFast"): qFastVal = int(userCfgRow["qtrendFast"])
                    if userCfgRow.get("qtrendSlow"): qSlowVal = int(userCfgRow["qtrendSlow"])
                    if userCfgRow.get("minRr") is not None: minRrVal = float(userCfgRow["minRr"])
                    if userCfgRow.get("maxCrossAge"): maxAgeVal = int(userCfgRow["maxCrossAge"])
                    if userCfgRow.get("usarFiltroAtr") is not None: usarAtrVal = bool(userCfgRow["usarFiltroAtr"])
                    if userCfgRow.get("usarBreakEven") is not None: usarBeVal = bool(userCfgRow["usarBreakEven"])
                    if userCfgRow.get("multiplicadorRiesgo") is not None: multRiesgoVal = float(userCfgRow["multiplicadorRiesgo"])

                if multiplicadorRiesgo is not None:
                    multRiesgoVal = max(0.1, float(multiplicadorRiesgo))
                allocPct = round(baseRiesgo * multRiesgoVal, 2)

            if supertrendPeriod is not None and int(supertrendPeriod) > 0: stPerVal = int(supertrendPeriod)
            if supertrendMultiplier is not None and float(supertrendMultiplier) > 0: stMultVal = float(supertrendMultiplier)
            if qtrendFast is not None and int(qtrendFast) > 0: qFastVal = int(qtrendFast)
            if qtrendSlow is not None and int(qtrendSlow) > 0: qSlowVal = max(qFastVal + 2, int(qtrendSlow))
            if minRr is not None and float(minRr) > 0: minRrVal = float(minRr)
            if maxCrossAge is not None and int(maxCrossAge) > 0: maxAgeVal = int(maxCrossAge)
            if usarFiltroAtr is not None: usarAtrVal = bool(usarFiltroAtr)
            if usarBreakEven is not None: usarBeVal = bool(usarBreakEven)

            calcResult = await asyncio.to_thread(
                calculateQTrendAnalysis,
                df=df, symbol=symbol,
                supertrendPeriod=stPerVal, supertrendMultiplier=stMultVal,
                qtrendFast=qFastVal, qtrendSlow=qSlowVal,
                minRr=minRrVal, maxCrossAge=maxAgeVal,
                usarFiltroAtr=usarAtrVal, usarBreakEven=usarBeVal,
                initialCapital=accountCap, riskPct=allocPct
            )

            liveLen = min(360, len(df))
            df_live = df.tail(liveLen)
            historyList = []
            localTz = pytz.timezone("America/Mexico_City")
            ind = calcResult.get("indicators", {})
            emaFList = (ind.get("emaFast", []) or [])[-liveLen:]
            emaSList = (ind.get("emaSlow", []) or [])[-liveLen:]
            stTrList = (ind.get("stTrail", []) or [])[-liveLen:]
            stDirList = (ind.get("stTrend", []) or [])[-liveLen:]

            for pos_i, (idx, row) in enumerate(df_live.iterrows()):
                ts_str = idx.strftime("%Y-%m-%d %H:%M") if hasattr(idx, "strftime") else str(idx)
                time_ms = None
                if hasattr(idx, "timestamp"):
                    if getattr(idx, "tzinfo", None) is None:
                        time_ms = int(localTz.localize(idx).timestamp() * 1000)
                    else:
                        time_ms = int(idx.timestamp() * 1000)
                from backend.core.market_hours import is_market_open_at as _is_mo_qt
                historyList.append({
                    "datetime": ts_str,
                    "timeMs": time_ms,
                    "open": round(float(row["open"]), 5),
                    "high": round(float(row["high"]), 5),
                    "low": round(float(row["low"]), 5),
                    "close": round(float(row["close"]), 5),
                    "volume": float(row.get("volume", 0.0) or 0.0),
                    "marketOpen": bool(_is_mo_qt(symbol, ts_str)),
                    "emaFast": emaFList[pos_i] if pos_i < len(emaFList) else None,
                    "emaSlow": emaSList[pos_i] if pos_i < len(emaSList) else None,
                    "stTrail": stTrList[pos_i] if pos_i < len(stTrList) else None,
                    "stTrend": stDirList[pos_i] if pos_i < len(stDirList) else 1
                })
            patched_px = _patch_last_candle_with_live_tick(historyList, symbol)
            currentPx = float(patched_px) if (patched_px and patched_px > 0) else float(df["close"].iloc[-1])
            totalBarsCached = len(df)
            _store_analysis_cache(cache_key, {
                "accountCap": accountCap, "allocPct": allocPct, "multRiesgoVal": multRiesgoVal,
                "adaptiveCfg": adaptiveCfg, "calcResult": calcResult,
                "totalBars": totalBarsCached, "historyList": historyList, "lastClose": currentPx
            })

        activeTrade = None
        activeTradesList = []
        if idCuenta:
            openTradeRows = db.execute(text("""
                SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven,
                       margin_used, pnl, openTime, candleTime, status, ticketId
                FROM trades
                WHERE idCuenta = :idc
                  AND UPPER(strategy) LIKE '%%QTREND%%'
                  AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                  AND status = 'OPEN'
                ORDER BY idTrade ASC
            """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()
            if openTradeRows:
                clean_sym = symbol.replace("/", "").upper()
                row_s = db.execute(text("SELECT pip, priceOffset FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean_sym}).fetchone()
                pip_size = float(row_s[0]) if row_s and row_s[0] is not None and float(row_s[0]) > 0 else (0.01 if "JPY" in symbol else 0.0001)
                p_offset = float(row_s[1]) if row_s and len(row_s) > 1 and row_s[1] is not None else 0.0
                excent_positions = get_excent_positions_map(idCuenta, db)

                for row in openTradeRows:
                    rDir = str(row["direction"] or "LARGO").upper()
                    is_long = ("LARG" in rDir or "BUY" in rDir)
                    ep = float(row["entryPrice"] or currentPx)
                    sl_v = float(row["stopLoss"]) if row.get("stopLoss") is not None else None
                    tp_v = float(row["takeProfit"]) if row.get("takeProfit") is not None else None
                    sz = float(row["size"] or 0.0)
                    mg = float(row["margin_used"] or 0.0)
                    ticket = str(row.get("ticketId") or "").strip()
                    ex_pos = excent_positions.get(ticket) if (excent_positions and ticket) else None

                    if ex_pos:
                        live_px = float(ex_pos["currentPrice"]) if ex_pos.get("currentPrice") else currentPx
                        live_pnl = round(float(ex_pos.get("netProfit", 0.0)), 2)
                        live_pips = round(((live_px - ep) if is_long else (ep - live_px)) / pip_size, 1) if pip_size > 0 else 0.0
                    else:
                        fx_px = get_forex_live_price(symbol, idCuenta=idCuenta, db=db)
                        if fx_px is not None and float(fx_px) > 0:
                            live_px = float(fx_px)
                        else:
                            mt5_px = get_live_price_from_mt5(symbol, direction=rDir)
                            live_px = (float(mt5_px) + p_offset) if (mt5_px is not None and float(mt5_px) > 0) else currentPx
                        live_pnl, live_pips, _, _ = calculate_unrealized_pnl(
                            symbol=symbol, direction=rDir, entry_price=ep, current_price=live_px, size=sz, pip_size=pip_size
                        )
                        live_pnl = round(float(live_pnl or 0.0), 2)
                        live_pips = round(float(live_pips or 0.0), 1)

                    progress_pct = 0.0
                    if ep > 0:
                        diff_px = (live_px - ep) if is_long else (ep - live_px)
                        if diff_px >= 0 and tp_v is not None and abs(tp_v - ep) > 1e-9:
                            progress_pct = round(min(150.0, (diff_px / abs(tp_v - ep)) * 100.0), 1)
                        elif diff_px < 0 and sl_v is not None and abs(ep - sl_v) > 1e-9:
                            progress_pct = round(max(-150.0, (diff_px / abs(ep - sl_v)) * 100.0), 1)

                    dt_val = row["openTime"] or row["candleTime"]
                    activeTradesList.append({
                        "idTrade": row["idTrade"],
                        "symbol": symbol,
                        "direction": rDir,
                        "isLong": is_long,
                        "entryPrice": ep,
                        "currentPrice": round(live_px, 5),
                        "stopLoss": sl_v,
                        "takeProfit": tp_v,
                        "isBreakEven": bool(row.get("isBreakEven", 0)),
                        "size": sz,
                        "margin": round(mg, 2),
                        "pnl": live_pnl,
                        "pips": live_pips,
                        "tpPnlUsd": _calc_target_pnl_usd(symbol, rDir, ep, tp_v, sz, pip_size),
                        "slPnlUsd": _calc_target_pnl_usd(symbol, rDir, ep, sl_v, sz, pip_size),
                        "progressPct": progress_pct,
                        "openTime": dt_val.strftime("%Y-%m-%d %H:%M") if hasattr(dt_val, "strftime") else str(dt_val or ""),
                        "ticketId": ticket
                    })
                if activeTradesList:
                    activeTrade = activeTradesList[0]

        return {
            "status": "success",
            "symbol": symbol,
            "timeframe": timeframe,
            "currentPrice": currentPx,
            "initialCapital": accountCap,
            "allocationPct": allocPct,
            "multiplicadorRiesgo": multRiesgoVal,
            "history": historyList,
            "currentState": calcResult.get("currentState"),
            "signals": calcResult.get("signals", []),
            "backtest": None if live_only else {
                "metrics": _enrich_backtest_metrics(calcResult.get("metrics", {}), calcResult.get("trades", []), accountCap, db=db, idCuenta=idCuenta, symbol=symbol, alloc_pct=allocPct),
                "trades": calcResult.get("trades", []),
                "equityCurve": calcResult.get("equityCurve", []),
                "totalBars": totalBarsCached,
                "totalDays": int(days or 60),
                "initialCapital": accountCap
            },
            "adaptiveConfig": adaptiveCfg,
            "activeTrade": activeTrade,
            "activeTrades": activeTradesList
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en getQTrendAnalysis para {symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/qtrend/optimize/{symbol:path}")
async def optimizeQTrendSymbolEndpoint(
    symbol: str,
    payload: Dict[str, Any] = {},
    timeframe: str = "15min",
    idCuenta: Optional[int] = None,
    days: int = 60,
    db: Session = Depends(get_db)
):
    try:
        from backend.services.microQTrendOptimizer import optimizeQTrendForSymbol
        symbol = unquote(unquote(str(symbol or ""))).strip()
        effAccId = idCuenta or payload.get("idCuenta")
        return await asyncio.to_thread(optimizeQTrendForSymbol, symbol=symbol, timeframe=timeframe, days=days, idCuenta=effAccId)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/qtrend/optimize-all")
async def optimizeAllQTrendEndpoint(
    payload: Dict[str, Any] = {},
    timeframe: str = "15min",
    idCuenta: Optional[int] = None,
    days: int = 60,
    db: Session = Depends(get_db)
):
    try:
        from backend.services.microQTrendOptimizer import optimizeAllQTrend
        effAccId = idCuenta or payload.get("idCuenta")
        res = await asyncio.to_thread(optimizeAllQTrend, timeframe=timeframe, days=days, idCuenta=effAccId)
        return {"status": "success", "totalAnalyzed": len(res), "recommendations": res}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ==============================================================================
# ENDPOINTS ESTRATEGIA 7: ICHIMOKU (Sentinel Ichimoku Kinko Hyo Cloud + Doble Kumo HTF)
# ==============================================================================

@router.get("/user-ichimoku/buscar")
def findUserIchimoku(
    idUsuario: Optional[int] = None,
    symbol: str = "",
    idCuenta: Optional[int] = None,
    db: Session = Depends(get_db)
):
    symbol = unquote(unquote(str(symbol or ""))).strip()
    query = db.query(UserIchimoku).filter(
        (UserIchimoku.borrado == False) | (UserIchimoku.borrado == None)
    )
    if idCuenta:
        query = query.filter(UserIchimoku.idCuenta == idCuenta)
    elif idUsuario:
        query = query.filter(UserIchimoku.idUsuario == idUsuario)

    if symbol:
        clean = symbol.replace("/", "").upper()
        matched = [r for r in query.all() if r.symbol.replace("/", "").upper() == clean]
        if matched:
            r = matched[0]
            return {
                "id": r.id,
                "idUsuario": r.idUsuario,
                "idCuenta": r.idCuenta,
                "symbol": r.symbol,
                "Temporalidad": r.Temporalidad or "15min",
                "periodo": r.periodo or 60,
                "tenkanPeriod": int(r.tenkanPeriod or 9),
                "kijunPeriod": int(r.kijunPeriod or 26),
                "senkouPeriod": int(r.senkouPeriod or 52),
                "displacement": int(r.displacement or 26),
                "minRr": float(r.minRr if r.minRr is not None else 1.5),
                "usarFiltroHtf": bool(r.usarFiltroHtf if r.usarFiltroHtf is not None else True),
                "usarFiltroBb": bool(r.usarFiltroBb if r.usarFiltroBb is not None else False),
                "operar": bool(r.operar),
                "accionCierre": r.accionCierre or "Continua",
                "tipoCierre": r.tipoCierre or "Estructural",
                "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
                "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
                "multiplicadorRiesgo": float(r.multiplicadorRiesgo or 1.0),
                "origen": r.origen or "MANUAL",
                "estadoRecomendacion": r.estadoRecomendacion or "MANUAL"
            }
    return None


@router.get("/user-ichimoku/{idUsuario}")
def getUserIchimokuList(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    if idCuenta:
        query = db.query(UserIchimoku).filter(
            UserIchimoku.idCuenta == idCuenta,
            (UserIchimoku.borrado == False) | (UserIchimoku.borrado == None)
        )
    else:
        query = db.query(UserIchimoku).filter(
            UserIchimoku.idUsuario == idUsuario,
            (UserIchimoku.borrado == False) | (UserIchimoku.borrado == None)
        )
    items = query.order_by(UserIchimoku.symbol.asc()).all()

    results = []
    start_week_str = get_current_week_start_str()
    for r in items:
        target_account = r.idCuenta or idCuenta
        try:
            m_data = _get_real_trades_movimientos_data(r.symbol, r.symbol, idCuenta=target_account, strategy="ICHIMOKU", startDate=start_week_str, weeklyMode=True)
            s_data = m_data.get("summary", {})
            pnl_pct = float(s_data.get("plaPct", 0.0) or 0.0)
            net_profit = float(s_data.get("totalWeekPnl", 0.0) or 0.0)
            total_week_margin = float(s_data.get("totalWeekMargin", 0.0) or 0.0)
            closed_cnt = int(s_data.get("closedTrades", 0) or 0)
            open_cnt = int(s_data.get("openTrades", 0) or 0)
            win_cnt = int(s_data.get("winningTrades", 0) or 0)
            win_rate = float(s_data.get("wrUsd", s_data.get("winRate", 0.0)) or 0.0)
            open_pnl = round(sum(t.get("netPnl", 0.0) for t in m_data.get("trades", []) if t.get("status") == "OPEN"), 2)
            has_open = (open_cnt > 0)
        except Exception:
            pnl_pct = net_profit = total_week_margin = win_rate = open_pnl = 0.0
            closed_cnt = open_cnt = win_cnt = 0
            has_open = False

        results.append({
            "id": r.id,
            "idUsuario": r.idUsuario,
            "idCuenta": r.idCuenta,
            "symbol": r.symbol,
            "numerador": r.symbol,
            "denominador": "",
            "Temporalidad": r.Temporalidad or "15min",
            "temporalidad": r.Temporalidad or "15min",
            "periodo": r.periodo or 60,
            "dias": r.periodo or 60,
            "tenkanPeriod": int(r.tenkanPeriod or 9),
            "kijunPeriod": int(r.kijunPeriod or 26),
            "senkouPeriod": int(r.senkouPeriod or 52),
            "displacement": int(r.displacement or 26),
            "minRr": float(r.minRr if r.minRr is not None else 1.5),
            "usarFiltroHtf": bool(r.usarFiltroHtf if r.usarFiltroHtf is not None else True),
            "usarFiltroBb": bool(r.usarFiltroBb if r.usarFiltroBb is not None else False),
            "operar": bool(r.operar),
            "accionCierre": r.accionCierre or "Continua",
            "tipoCierre": r.tipoCierre or "Estructural",
            "modoEntrada": (getattr(r, "modoEntrada", None) or "OB_RETEST").upper(),
            "usarBreakEven": bool(r.usarBreakEven if r.usarBreakEven is not None else True),
            "usarTSL": bool(r.usarTSL if r.usarTSL is not None else False),
            "multiplicadorRiesgo": float(r.multiplicadorRiesgo if r.multiplicadorRiesgo is not None else 1.0),
            "origen": r.origen or "MANUAL",
            "estadoRecomendacion": r.estadoRecomendacion or "MANUAL",
            "hasOpenTrades": has_open,
            "pnlPct": pnl_pct,
            "netProfit": net_profit,
            "openPnl": open_pnl,
            "closedTrades": closed_cnt,
            "openTrades": open_cnt,
            "winningTrades": win_cnt,
            "winRate": win_rate,
            "plaPct": pnl_pct,
            "totalWeekMargin": total_week_margin
        })
    return annotate_strategy_list_compatibility(db, "ICHIMOKU", results)


@router.post("/user-ichimoku/guardar")
def saveUserIchimoku(payload: UserIchimokuCreate, db: Session = Depends(get_db)):
    _invalidate_analysis_cache("ICHIMOKU")
    try:
        payload.symbol = unquote(unquote(str(payload.symbol or ""))).strip()
        cuentaId = payload.idCuenta
        if not cuentaId:
            uc = db.query(UsuarioCuenta).filter(
                UsuarioCuenta.idUsuario == payload.idUsuario,
                UsuarioCuenta.activo == True
            ).order_by(UsuarioCuenta.idUsuarioCuenta.asc()).first()
            cuentaId = uc.idCuenta if uc else 1

        existing = db.query(UserIchimoku).filter(
            UserIchimoku.idCuenta == cuentaId,
            UserIchimoku.symbol == payload.symbol
        ).order_by(UserIchimoku.id.desc()).first()

        tf_val = payload.Temporalidad or "15min"
        per_val = int(payload.periodo or 60)
        t_per = max(3, int(payload.tenkanPeriod or 9))
        k_per = max(t_per + 2, int(payload.kijunPeriod or 26))
        s_per = max(k_per + 4, int(payload.senkouPeriod or 52))
        disp_val = max(10, int(payload.displacement or 26))
        min_rr = float(payload.minRr if payload.minRr is not None else 1.5)
        usar_htf = bool(payload.usarFiltroHtf) if payload.usarFiltroHtf is not None else True
        usar_bb = bool(payload.usarFiltroBb) if payload.usarFiltroBb is not None else False
        operar_val = bool(payload.operar) if payload.operar is not None else False
        usar_be = bool(payload.usarBreakEven) if payload.usarBreakEven is not None else True
        usar_tsl = bool(payload.usarTSL) if payload.usarTSL is not None else False
        mult_r = float(payload.multiplicadorRiesgo if payload.multiplicadorRiesgo is not None else 1.0)

        if existing:
            existing.idUsuario = payload.idUsuario
            existing.Temporalidad = tf_val
            existing.periodo = per_val
            existing.tenkanPeriod = t_per
            existing.kijunPeriod = k_per
            existing.senkouPeriod = s_per
            existing.displacement = disp_val
            existing.minRr = min_rr
            existing.usarFiltroHtf = usar_htf
            existing.usarFiltroBb = usar_bb
            existing.operar = operar_val
            existing.accionCierre = str(payload.accionCierre or "Continua").strip()
            existing.tipoCierre = str(payload.tipoCierre or "Estructural").strip()
            existing.usarBreakEven = usar_be
            existing.usarTSL = usar_tsl
            existing.multiplicadorRiesgo = mult_r
            existing.borrado = False
            db.commit()
            db.refresh(existing)
            return {"status": "success", "message": f"Configuración ICHIMOKU actualizada para {payload.symbol}", "id": existing.id}
        else:
            new_item = UserIchimoku(
                idUsuario=payload.idUsuario,
                idCuenta=cuentaId,
                symbol=payload.symbol,
                Temporalidad=tf_val,
                periodo=per_val,
                tenkanPeriod=t_per,
                kijunPeriod=k_per,
                senkouPeriod=s_per,
                displacement=disp_val,
                minRr=min_rr,
                usarFiltroHtf=usar_htf,
                usarFiltroBb=usar_bb,
                operar=operar_val,
                accionCierre=str(payload.accionCierre or "Continua").strip(),
                tipoCierre=str(payload.tipoCierre or "Estructural").strip(),
                usarBreakEven=usar_be,
                usarTSL=usar_tsl,
                multiplicadorRiesgo=mult_r,
                origen="MANUAL",
                estadoRecomendacion="MANUAL",
                borrado=False
            )
            db.add(new_item)
            db.commit()
            db.refresh(new_item)
            return {"status": "success", "message": f"Par {payload.symbol} guardado en userICHIMOKU", "id": new_item.id}
    except Exception as e:
        db.rollback()
        logger.error(f"Error guardando ICHIMOKU {payload.symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-ichimoku/borrar")
def deleteUserIchimoku(payload: UserIchimokuDelete, db: Session = Depends(get_db)):
    try:
        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserIchimoku).filter((UserIchimoku.borrado == False) | (UserIchimoku.borrado == None))
        if payload.id:
            query = query.filter(UserIchimoku.id == payload.id)
        elif payload.idCuenta:
            query = query.filter(UserIchimoku.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserIchimoku.idUsuario == payload.idUsuario)
        matched = [r for r in query.all() if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            return {"status": "not_found", "message": f"No se encontró {payload.symbol} para borrar"}
        for item in matched:
            item.borrado = True
            item.operar = False
        db.commit()
        return {"status": "success", "message": f"Par {payload.symbol} eliminado de userICHIMOKU"}
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-ichimoku/update-operar")
def updateUserIchimokuOperar(payload: UserIchimokuOperarUpdate, db: Session = Depends(get_db)):
    try:
        if payload.id:
            target = db.query(UserIchimoku).filter(UserIchimoku.id == payload.id).first()
            if target:
                target.operar = bool(payload.operar)
                db.commit()
                return {"status": "success", "message": f"Estado ICHIMOKU actualizado para {target.symbol}"}
        clean = unquote(unquote(str(payload.symbol or ""))).strip().replace("/", "").upper()
        query = db.query(UserIchimoku).filter((UserIchimoku.borrado == False) | (UserIchimoku.borrado == None))
        if payload.idCuenta:
            query = query.filter(UserIchimoku.idCuenta == payload.idCuenta)
        else:
            query = query.filter(UserIchimoku.idUsuario == payload.idUsuario)
        matched = [r for r in query.all() if r.symbol.replace("/", "").upper() == clean]
        if not matched:
            raise HTTPException(status_code=404, detail=f"No se encontró {payload.symbol} en userICHIMOKU")
        for r in matched:
            r.operar = bool(payload.operar)
        db.commit()
        return {"status": "success", "message": f"Estado ICHIMOKU actualizado para {payload.symbol}"}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/trades/active-summary-ichimoku/{idCuenta}")
def getActiveSummaryIchimoku(idCuenta: int, db: Session = Depends(get_db)):
    try:
        rows = db.execute(text("""
            SELECT idTrade, idCuenta, strategy, setup, symbol, direction,
                   openTime, size, entryPrice, stopLoss, takeProfit, isBreakEven,
                   margin_used, pnl, intervalo, candleTime, status, ticketId
            FROM trades
            WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%%ICHIMOKU%%' AND status = 'OPEN'
            ORDER BY symbol, openTime ASC, idTrade ASC
        """), {"idc": idCuenta}).mappings().fetchall()
        return _enrich_single_strategy_open_trades(db, idCuenta, rows)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/trades/close-ichimoku/{idCuenta}")
async def closeIchimokuManual(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "ICHIMOKU", "UPPER(strategy) LIKE '%%ICHIMOKU%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error cerrando ICHIMOKU cuenta #{idCuenta}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/ichimoku/analysis/{symbol:path}")
async def getIchimokuAnalysis(
    symbol: str,
    timeframe: str = "15min",
    days: int = 60,
    idCuenta: Optional[int] = None,
    multiplicadorRiesgo: Optional[float] = None,
    tenkanPeriod: Optional[int] = None,
    kijunPeriod: Optional[int] = None,
    senkouPeriod: Optional[int] = None,
    displacement: Optional[int] = None,
    minRr: Optional[float] = None,
    usarFiltroHtf: Optional[bool] = None,
    usarFiltroBb: Optional[bool] = None,
    usarBreakEven: Optional[bool] = None,
    usarTSL: Optional[bool] = None,
    live_only: bool = False,
    db: Session = Depends(get_db)
) -> Dict[str, Any]:
    try:
        import pytz
        from backend.services.microIchimoku import (
            fetchIchimokuCandlesHistory,
            calculateIchimokuAnalysis,
            getAdaptiveConfigForIchimoku
        )

        symbol = unquote(unquote(str(symbol or ""))).strip()
        tf_lower = str(timeframe or "15min").lower().strip()

        cache_key = (
            "ICHIMOKU", symbol.upper(), tf_lower, int(days or 60), idCuenta,
            round(float(multiplicadorRiesgo), 3) if multiplicadorRiesgo is not None else None,
            tenkanPeriod, kijunPeriod, senkouPeriod, displacement,
            round(float(minRr), 2) if minRr is not None else None,
            usarFiltroHtf, usarFiltroBb, usarBreakEven, usarTSL
        )
        now_ts = time.time()
        cached_entry = _analysis_cache.get(cache_key)

        if cached_entry and (now_ts - cached_entry[0] < 45.0):
            base = cached_entry[1]
            accountCap = base["accountCap"]
            allocPct = base["allocPct"]
            multRiesgoVal = base["multRiesgoVal"]
            adaptiveCfg = base["adaptiveCfg"]
            calcResult = dict(base["calcResult"])
            totalBarsCached = base["totalBars"]
            historyList = list(base["historyList"])
            patched_px = _patch_last_candle_with_live_tick(historyList, symbol)
            currentPx = float(patched_px) if (patched_px and patched_px > 0) else base["lastClose"]
        else:
            limitCandles = max(600, min(3500, int(days or 60) * 100))
            df = await asyncio.to_thread(fetchIchimokuCandlesHistory, symbol, tf_lower, max(20, int(days or 60)), limitCandles)
            if df.empty or len(df) < 80:
                raise HTTPException(status_code=404, detail=f"Sin velas suficientes para {symbol} en {timeframe}")

            adaptiveCfg = getAdaptiveConfigForIchimoku(db, symbol)
            tPerVal = int(adaptiveCfg.get("tenkanPeriod", 9))
            kPerVal = int(adaptiveCfg.get("kijunPeriod", 26))
            sPerVal = int(adaptiveCfg.get("senkouPeriod", 52))
            dispVal = int(adaptiveCfg.get("displacement", 26))
            minRrVal = float(adaptiveCfg.get("minRr", 1.5))
            usarHtfVal = bool(adaptiveCfg.get("usarFiltroHtf", True))
            usarBbVal = bool(adaptiveCfg.get("usarFiltroBb", False))
            usarBeVal = bool(adaptiveCfg.get("usarBreakEven", True))
            usarTslVal = bool(adaptiveCfg.get("usarTSL", False))

            accountCap = 1000.0
            allocPct = 1.0
            multRiesgoVal = 1.0

            if idCuenta:
                accRow = db.execute(text("SELECT Capital, riesgoPorOperacion FROM cuenta WHERE idCuenta = :idc LIMIT 1"), {"idc": idCuenta}).fetchone()
                baseRiesgo = 1.0
                if accRow:
                    if accRow[0]: accountCap = _get_strategy_allocated_capital(db, idCuenta, "ICHIMOKU", float(accRow[0]))
                    if accRow[1] is not None and float(accRow[1]) > 0: baseRiesgo = float(accRow[1])

                userCfgRow = db.execute(text("""
                    SELECT tenkanPeriod, kijunPeriod, senkouPeriod, displacement,
                           minRr, usarFiltroHtf, usarFiltroBb, usarBreakEven, usarTSL, multiplicadorRiesgo
                    FROM userICHIMOKU
                    WHERE idCuenta = :idc AND (symbol = :sym OR REPLACE(symbol, '/', '') = REPLACE(:sym, '/', ''))
                      AND (borrado = 0 OR borrado IS NULL)
                    LIMIT 1
                """), {"idc": idCuenta, "sym": symbol}).mappings().fetchone()
                if userCfgRow:
                    if userCfgRow.get("tenkanPeriod"): tPerVal = int(userCfgRow["tenkanPeriod"])
                    if userCfgRow.get("kijunPeriod"): kPerVal = int(userCfgRow["kijunPeriod"])
                    if userCfgRow.get("senkouPeriod"): sPerVal = int(userCfgRow["senkouPeriod"])
                    if userCfgRow.get("displacement"): dispVal = int(userCfgRow["displacement"])
                    if userCfgRow.get("minRr") is not None: minRrVal = float(userCfgRow["minRr"])
                    if userCfgRow.get("usarFiltroHtf") is not None: usarHtfVal = bool(userCfgRow["usarFiltroHtf"])
                    if userCfgRow.get("usarFiltroBb") is not None: usarBbVal = bool(userCfgRow["usarFiltroBb"])
                    if userCfgRow.get("usarBreakEven") is not None: usarBeVal = bool(userCfgRow["usarBreakEven"])
                    if userCfgRow.get("usarTSL") is not None: usarTslVal = bool(userCfgRow["usarTSL"])
                    if userCfgRow.get("multiplicadorRiesgo") is not None: multRiesgoVal = float(userCfgRow["multiplicadorRiesgo"])

                if multiplicadorRiesgo is not None:
                    multRiesgoVal = max(0.1, float(multiplicadorRiesgo))
                allocPct = round(baseRiesgo * multRiesgoVal, 2)

            if tenkanPeriod is not None and int(tenkanPeriod) > 0: tPerVal = int(tenkanPeriod)
            if kijunPeriod is not None and int(kijunPeriod) > 0: kPerVal = max(tPerVal + 2, int(kijunPeriod))
            if senkouPeriod is not None and int(senkouPeriod) > 0: sPerVal = max(kPerVal + 4, int(senkouPeriod))
            if displacement is not None and int(displacement) > 0: dispVal = int(displacement)
            if minRr is not None and float(minRr) > 0: minRrVal = float(minRr)
            if usarFiltroHtf is not None: usarHtfVal = bool(usarFiltroHtf)
            if usarFiltroBb is not None: usarBbVal = bool(usarFiltroBb)
            if usarBreakEven is not None: usarBeVal = bool(usarBreakEven)
            if usarTSL is not None: usarTslVal = bool(usarTSL)

            calcResult = await asyncio.to_thread(
                calculateIchimokuAnalysis,
                df=df, symbol=symbol, timeframe=tf_lower,
                tenkanPeriod=tPerVal, kijunPeriod=kPerVal,
                senkouPeriod=sPerVal, displacement=dispVal,
                minRr=minRrVal, usarFiltroHtf=usarHtfVal,
                usarFiltroBb=usarBbVal, usarBreakEven=usarBeVal, usarTSL=usarTslVal,
                initialCapital=accountCap, riskPct=allocPct
            )

            liveLen = min(360, len(df))
            df_live = df.tail(liveLen)
            historyList = []
            localTz = pytz.timezone("America/Mexico_City")
            ind = calcResult.get("indicators", {})
            tenkanList = (ind.get("tenkan", []) or [])[-liveLen:]
            kijunList = (ind.get("kijun", []) or [])[-liveLen:]
            spanAList = (ind.get("spanA", []) or [])[-liveLen:]
            spanBList = (ind.get("spanB", []) or [])[-liveLen:]

            for pos_i, (idx, row) in enumerate(df_live.iterrows()):
                ts_str = idx.strftime("%Y-%m-%d %H:%M") if hasattr(idx, "strftime") else str(idx)
                time_ms = None
                if hasattr(idx, "timestamp"):
                    if getattr(idx, "tzinfo", None) is None:
                        time_ms = int(localTz.localize(idx).timestamp() * 1000)
                    else:
                        time_ms = int(idx.timestamp() * 1000)
                from backend.core.market_hours import is_market_open_at as _is_mo_ic
                historyList.append({
                    "datetime": ts_str,
                    "timeMs": time_ms,
                    "open": round(float(row["open"]), 5),
                    "high": round(float(row["high"]), 5),
                    "low": round(float(row["low"]), 5),
                    "close": round(float(row["close"]), 5),
                    "volume": float(row.get("volume", 0.0) or 0.0),
                    "marketOpen": bool(_is_mo_ic(symbol, ts_str)),
                    "tenkan": tenkanList[pos_i] if pos_i < len(tenkanList) else None,
                    "kijun": kijunList[pos_i] if pos_i < len(kijunList) else None,
                    "spanA": spanAList[pos_i] if pos_i < len(spanAList) else None,
                    "spanB": spanBList[pos_i] if pos_i < len(spanBList) else None
                })
            currentPx = float(df["close"].iloc[-1])
            totalBarsCached = len(df)
            _store_analysis_cache(cache_key, {
                "accountCap": accountCap, "allocPct": allocPct, "multRiesgoVal": multRiesgoVal,
                "adaptiveCfg": adaptiveCfg, "calcResult": calcResult,
                "totalBars": totalBarsCached, "historyList": historyList, "lastClose": currentPx
            })

        activeTrade = None
        activeTradesList = []
        if idCuenta:
            openTradeRows = db.execute(text("""
                SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven,
                       margin_used, pnl, openTime, candleTime, status, ticketId
                FROM trades
                WHERE idCuenta = :idc
                  AND UPPER(strategy) LIKE '%%ICHIMOKU%%'
                  AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
                  AND status = 'OPEN'
                ORDER BY idTrade ASC
            """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()
            activeTradesList = _enrich_single_strategy_open_trades(db, idCuenta, openTradeRows, fallback_px=currentPx)
            if activeTradesList:
                activeTrade = activeTradesList[0]

        return {
            "status": "success",
            "symbol": symbol,
            "timeframe": timeframe,
            "currentPrice": currentPx,
            "initialCapital": accountCap,
            "allocationPct": allocPct,
            "multiplicadorRiesgo": multRiesgoVal,
            "history": historyList,
            "currentState": calcResult.get("currentState"),
            "signals": calcResult.get("signals", []),
            "backtest": None if live_only else {
                "metrics": _enrich_backtest_metrics(calcResult.get("metrics", {}), calcResult.get("trades", []), accountCap, db=db, idCuenta=idCuenta, symbol=symbol, alloc_pct=allocPct),
                "trades": calcResult.get("trades", []),
                "equityCurve": calcResult.get("equityCurve", []),
                "totalBars": totalBarsCached,
                "totalDays": int(days or 60),
                "initialCapital": accountCap
            },
            "adaptiveConfig": adaptiveCfg,
            "activeTrade": activeTrade,
            "activeTrades": activeTradesList
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en getIchimokuAnalysis para {symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/ichimoku/optimize/{symbol:path}")
async def optimizeIchimokuSymbolEndpoint(
    symbol: str,
    payload: Dict[str, Any] = {},
    timeframe: str = "15min",
    idCuenta: Optional[int] = None,
    days: int = 60,
    db: Session = Depends(get_db)
):
    try:
        from backend.services.microIchimokuOptimizer import optimizeIchimokuForSymbol
        symbol = unquote(unquote(str(symbol or ""))).strip()
        effAccId = idCuenta or payload.get("idCuenta")
        return await asyncio.to_thread(optimizeIchimokuForSymbol, symbol=symbol, timeframe=timeframe, days=days, idCuenta=effAccId)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/ichimoku/optimize-all")
async def optimizeAllIchimokuEndpoint(
    payload: Dict[str, Any] = {},
    timeframe: str = "15min",
    idCuenta: Optional[int] = None,
    days: int = 60,
    db: Session = Depends(get_db)
):
    try:
        from backend.services.microIchimokuOptimizer import optimizeAllIchimoku
        effAccId = idCuenta or payload.get("idCuenta")
        res = await asyncio.to_thread(optimizeAllIchimoku, timeframe=timeframe, days=days, idCuenta=effAccId)
        return {"status": "success", "totalAnalyzed": len(res), "recommendations": res}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ==============================================================================
# ANUNCIOS BARRA DESLIZANTE TIPO BMV (Festivos, Calendario Económico, Manuales)
# ==============================================================================

class AnuncioCreateRequest(BaseModel):
    fechaInicio: str = Field(..., description="Fecha y hora de inicio (YYYY-MM-DD HH:MM:SS)")
    fechaFin: str = Field(..., description="Fecha y hora de fin (YYYY-MM-DD HH:MM:SS)")
    mensaje: str = Field(..., max_length=200, description="Mensaje del anuncio (máximo 200 caracteres)")
    usuario: Optional[str] = Field("automatico", description="Usuario que inserta el anuncio")
    impacto: Optional[str] = Field("#16a34a", description="Color o nivel de impacto (BAJO/#16a34a, MEDIO/#ea580c, ALTO/#dc2626)")
    pais: Optional[str] = Field(None, description="Código de país opcional para bandera (US, MX, EU, GB, CA, JP, AU, NZ, CH, CN)")


@router.get("/anuncios/vigentes")
def getAnunciosVigentesEndpoint(username: Optional[str] = None, idUsuario: Optional[int] = None):
    """Devuelve los anuncios vigentes en la fecha y hora actuales (avisos por cuenta filtrados por usuario firmado)."""
    try:
        from backend.services.anunciosService import getVigentesAnuncios
        items = getVigentesAnuncios(idUsuario=idUsuario, username=username)
        return {"status": "success", "count": len(items), "anuncios": items}
    except Exception as e:
        logger.error(f"Error consultando anuncios vigentes: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/anuncios")
def listAnunciosEndpoint(limit: int = 80):
    """Lista los anuncios recientes y próximos para consulta/gestión."""
    try:
        from backend.services.anunciosService import listRecentAnuncios
        items = listRecentAnuncios(limit=limit)
        return {"status": "success", "count": len(items), "anuncios": items}
    except Exception as e:
        logger.error(f"Error listando anuncios: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/anuncios")
def createAnuncioEndpoint(payload: AnuncioCreateRequest):
    """Crea un nuevo anuncio manual o automático en la tabla `anuncios`."""
    try:
        from backend.services.anunciosService import createAnuncio
        item = createAnuncio(
            fechaInicio=payload.fechaInicio,
            fechaFin=payload.fechaFin,
            mensaje=payload.mensaje,
            usuario=payload.usuario or "automatico",
            impacto=payload.impacto or "#16a34a",
            pais=payload.pais,
        )
        return {"status": "success", "anuncio": item}
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        logger.error(f"Error creando anuncio: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.delete("/anuncios/{anuncio_id}")
def deleteAnuncioEndpoint(anuncio_id: int):
    """Elimina un anuncio por su ID."""
    try:
        from backend.services.anunciosService import deleteAnuncio
        ok = deleteAnuncio(anuncio_id)
        if not ok:
            raise HTTPException(status_code=404, detail="Anuncio no encontrado")
        return {"status": "success", "deletedId": anuncio_id}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error eliminando anuncio #{anuncio_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/anuncios/sync")
def syncAnunciosEndpoint():
    """Sincroniza manualmente días festivos y calendario económico hacia la tabla `anuncios`."""
    try:
        from backend.services.anunciosService import syncAllAutomaticAnuncios
        stats = syncAllAutomaticAnuncios()
        return {"status": "success", **stats}
    except Exception as e:
        logger.error(f"Error sincronizando anuncios automáticos: {e}")
        raise HTTPException(status_code=500, detail=str(e))


def _has_open_trades_for_strategy(db: Session, idCuenta: Optional[int], strategy: str, symbol: str = "", pairA: str = "", pairB: str = "") -> bool:
    if not idCuenta:
        return False
    s = (strategy or "").strip().upper().replace(" ", "").replace("_", "")
    if s in ("RATIO", "RATIOS"):
        setup_ab = f"{pairA} - {pairB}"
        setup_ba = f"{pairB} - {pairA}"
        cnt = db.execute(text("""
            SELECT COUNT(*) FROM trades
            WHERE idCuenta = :idc AND status = 'OPEN'
              AND TRIM(REPLACE(COALESCE(setup, ''), ' Cobertura', '')) IN (:ab, :ba)
        """), {"idc": idCuenta, "ab": setup_ab, "ba": setup_ba}).scalar() or 0
        return int(cnt) > 0
    clean = (symbol or "").replace("/", "").replace("_", "").upper().strip()
    strat_like = "%RIDER%" if s in ("RIDER", "CART") else f"%{s}%"
    extra_cond = "OR strategy LIKE '%CART%'" if s in ("RIDER", "CART") else ""
    cnt = db.execute(text(f"""
        SELECT COUNT(*) FROM trades
        WHERE idCuenta = :idc AND status = 'OPEN'
          AND (UPPER(strategy) LIKE :st {extra_cond})
          AND (symbol = :sym OR setup = :sym OR UPPER(REPLACE(REPLACE(symbol, '/', ''), '_', '')) = :csym)
    """), {"idc": idCuenta, "st": strat_like, "sym": symbol, "csym": clean}).scalar() or 0
    return int(cnt) > 0


@router.post("/calibrate/{strategy}")
def calibrateStrategyEndpoint(strategy: str, payload: Dict[str, Any], db: Session = Depends(get_db)):
    """
    Calibración automática independiente para la configuración analizada en Sección 2.
    Reutiliza exactamente el mismo motor `strategyCalibrator` que usa el proceso sabatino.
    Si autoSave=True y no hay posición abierta, persiste automáticamente en BD.
    """
    from backend.services.strategyCalibrator import calibrate_strategy

    s = (strategy or "").strip().upper().replace(" ", "").replace("_", "")
    idCuenta = payload.get("idCuenta")
    recordId = payload.get("recordId")
    symbol = str(payload.get("symbol") or "").strip()
    pairA = str(payload.get("pairA") or "").strip()
    pairB = str(payload.get("pairB") or "").strip()
    autoSave = bool(payload.get("autoSave", True))

    # Misma firma exacta que run_saturday_calibration_for_strategy() para garantizar 100% paridad:
    # - RATIO: usa los periodos en pantalla (default 180) y sin idCuenta (capital estándar)
    # - Resto de estrategias: solo symbol (defaults fijos de ventana, capital estándar y horario)
    kwargs: Dict[str, Any] = {}
    if s in ("RATIO", "RATIOS"):
        days = int(payload.get("days") or 180)
        if days <= 0:
            days = 180
        kwargs["pairA"] = pairA
        kwargs["pairB"] = pairB
        kwargs["days"] = days
    else:
        kwargs["symbol"] = symbol

    from backend.services.strategyCalibrator import has_missing_wr_or_rend, meets_quality_activation_gate
    res = calibrate_strategy(s, **kwargs)
    _missing_wr_rend, _missing_rsn = has_missing_wr_or_rend(res)
    if _missing_wr_rend:
        _tbl_map_cal = {
            "RIDER": "userCART", "CART": "userCART",
            "SNIPER": "userSNIPER",
            "BREAKOUT": "userBREAKOUT", "BREAKOUTNY": "userBREAKOUT",
            "SILVERBULLET": "userSILVERBULLET", "SB": "userSILVERBULLET",
            "QTREND": "userQTREND", "QT": "userQTREND",
            "ICHIMOKU": "userICHIMOKU", "ICHI": "userICHIMOKU",
            "VWAP": "userVWAP", "VWAPPULSE": "userVWAP",
            "PATRON4H": "userPATRON4H", "PATRON": "userPATRON4H",
            "SPEEDBOT": "userSPEEDBOT", "SPEED": "userSPEEDBOT",
            "SWING4H": "userSWING4H", "SWING": "userSWING4H",
            "PENDULUM": "userPENDULUM", "RANGO": "userPENDULUM", "REVERSION": "userPENDULUM",
            "SWEEP": "userSWEEP", "TURTLESOUP": "userSWEEP",
            "FIBONACCI": "userFIBONACCI", "FIBO": "userFIBONACCI", "GOLDEN": "userFIBONACCI",
        }
        _tbl_off = _tbl_map_cal.get(s)
        if autoSave and idCuenta and _tbl_off and s not in ("RATIO", "RATIOS"):
            _blk = _has_open_trades_for_strategy(db, idCuenta, s, symbol=symbol, pairA=pairA, pairB=pairB)
            if not _blk:
                try:
                    _w = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND COALESCE(borrado, 0) = 0"
                    _p = {"idc": int(idCuenta), "sym": symbol}
                    if recordId:
                        _p["rid"] = int(recordId)
                    db.execute(text(f"UPDATE `{_tbl_off}` SET operar = 0, fechaRecomendacion = NOW() WHERE {_w}"), _p)
                    db.commit()
                    res["autoDisabled"] = True
                    res["autoDisableReason"] = _missing_rsn
                except Exception as _exOff:
                    db.rollback()
                    logger.warning(f"No se pudo auto-desactivar {s}/{symbol} tras calibración sin WR/Rend: {_exOff}")
        if res.get("status") != "success":
            return res

    best = res.get("bestParams") or {}
    saved_to_db = False
    blocked_open = False

    if autoSave and idCuenta:
        blocked_open = _has_open_trades_for_strategy(db, idCuenta, s, symbol=symbol, pairA=pairA, pairB=pairB)
        if not blocked_open:
            try:
                if s in ("RATIO", "RATIOS"):
                    if recordId:
                        db.execute(text("""
                            UPDATE user_ratios
                            SET Temporalidad = :tf, periodo = :per, tipoEntrada = :te,
                                tipoCierre = :tc, cierreDivergencia = :cd, umbralDiferencia = :ud,
                                fechaRecomendacion = NOW()
                            WHERE id = :rid AND idCuenta = :idc
                        """), {
                            "tf": best["temporalidad"], "per": int(best.get("periodo", days)),
                            "te": best["tipoEntrada"], "tc": best["tipoCierre"],
                            "cd": 1 if best["tipoCierre"] == "Reactivo" else 0,
                            "ud": float(best.get("umbralDiferencia", 0.20)),
                            "rid": int(recordId), "idc": int(idCuenta)
                        })
                    else:
                        db.execute(text("""
                            UPDATE user_ratios
                            SET Temporalidad = :tf, periodo = :per, tipoEntrada = :te,
                                tipoCierre = :tc, cierreDivergencia = :cd, umbralDiferencia = :ud,
                                fechaRecomendacion = NOW()
                            WHERE idCuenta = :idc AND numerador = :pA AND denominador = :pB AND (borrado = 0 OR borrado IS NULL)
                        """), {
                            "tf": best["temporalidad"], "per": int(best.get("periodo", days)),
                            "te": best["tipoEntrada"], "tc": best["tipoCierre"],
                            "cd": 1 if best["tipoCierre"] == "Reactivo" else 0,
                            "ud": float(best.get("umbralDiferencia", 0.20)),
                            "idc": int(idCuenta), "pA": pairA, "pB": pairB
                        })
                    saved_to_db = True
                elif s in ("RIDER", "CART"):
                    where_sql = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"
                    params = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "el": int(best.get("emaLenta", best.get("carWindow", 20))),
                        "cw": int(best.get("carWindow", 20)), "es": int(best.get("emaSugerida", best.get("carWindow", 20))),
                        "cm": float(best.get("carMultiplier", 1.0)),
                        "be": 1 if best.get("salirBreakeven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0,
                        "fh": 1 if best.get("filtroHorario") else 0,
                        "ecv": 1 if best.get("esperarCierreVela") else 0,
                        "idc": int(idCuenta), "sym": symbol
                    }
                    if recordId:
                        params["rid"] = int(recordId)
                    db.execute(text(f"""
                        UPDATE userCART
                        SET Temporalidad = :tf, periodo = :per, EMALenta = :el, carWindow = :cw,
                            emaSugerida = :es, carMultiplier = :cm, salirBreakeven = :be,
                            usarTSL = :tsl, filtroHorario = :fh, esperarCierreVela = :ecv, fechaRecomendacion = NOW()
                        WHERE {where_sql}
                    """), params)
                    saved_to_db = True
                elif s == "SNIPER":
                    where_sql = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"
                    params = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "mc": float(best.get("minConfidence", 65.0)),
                        "rr": float(best.get("minRr", 1.5)), "mrr": float(best.get("maxRr", 2.5)),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0,
                        "fh": 1 if best.get("filtroHorario") else 0,
                        "idc": int(idCuenta), "sym": symbol
                    }
                    if recordId:
                        params["rid"] = int(recordId)
                    db.execute(text(f"""
                        UPDATE userSNIPER
                        SET Temporalidad = :tf, periodo = :per, minConfidence = :mc, minRr = :rr,
                            maxRr = :mrr, usarBreakEven = :be, usarTSL = :tsl, filtroHorario = :fh, fechaRecomendacion = NOW()
                        WHERE {where_sql}
                    """), params)
                    saved_to_db = True
                elif s == "BREAKOUT":
                    where_sql = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"
                    params = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "ses": best.get("sesion", "NY"), "hi": best.get("horaInicio", "09:30"),
                        "dur": int(best.get("duracionRangoMin", 15)), "hf": best.get("horaFin", "12:00"),
                        "rr": float(best.get("minRr", 1.5)),
                        "ema": 1 if best.get("usarEma200") else 0,
                        "imp": 1 if best.get("usarImpulseMacd") else 0,
                        "me": str(best.get("modoEntrada") or "OB_RETEST").upper(),
                        "idc": int(idCuenta), "sym": symbol
                    }
                    if recordId:
                        params["rid"] = int(recordId)
                    db.execute(text(f"""
                        UPDATE userBREAKOUT
                        SET Temporalidad = :tf, periodo = :per, sesion = :ses, horaInicio = :hi,
                            duracionRangoMin = :dur, horaFin = :hf, minRr = :rr,
                            usarEma200 = :ema, usarImpulseMacd = :imp, modoEntrada = :me, fechaRecomendacion = NOW()
                        WHERE {where_sql}
                    """), params)
                    saved_to_db = True
                elif s in ("SILVERBULLET", "SB"):
                    where_sql = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"
                    params = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "vent": best.get("ventana", "ALL"), "fvg": float(best.get("fvgMinPct", 0.0001)),
                        "adx": float(best.get("minAdx", 15.0)), "rr": float(best.get("minRr", 1.5)),
                        "mrr": float(best.get("maxRr", 3.0)),
                        "htf": 1 if best.get("usarFiltroHtf") else 0,
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "idc": int(idCuenta), "sym": symbol
                    }
                    params["me"] = str(best.get("modoEntrada") or "SILVER_BULLET").upper()
                    if recordId:
                        params["rid"] = int(recordId)
                    db.execute(text(f"""
                        UPDATE userSILVERBULLET
                        SET Temporalidad = :tf, periodo = :per, ventana = :vent, fvgMinPct = :fvg,
                            minAdx = :adx, minRr = :rr, maxRr = :mrr, usarFiltroHtf = :htf, usarBreakEven = :be, modoEntrada = :me, fechaRecomendacion = NOW()
                        WHERE {where_sql}
                    """), params)
                    saved_to_db = True
                elif s in ("QTREND", "QT"):
                    where_sql = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"
                    params = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "stp": int(best.get("supertrendPeriod", 10)), "stm": float(best.get("supertrendMultiplier", 3.0)),
                        "qf": int(best.get("qtrendFast", 11)), "qs": int(best.get("qtrendSlow", 26)),
                        "rr": float(best.get("minRr", 1.5)),
                        "fatr": 1 if best.get("usarFiltroAtr") else 0,
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "idc": int(idCuenta), "sym": symbol
                    }
                    if recordId:
                        params["rid"] = int(recordId)
                    db.execute(text(f"""
                        UPDATE userQTREND
                        SET Temporalidad = :tf, periodo = :per, supertrendPeriod = :stp, supertrendMultiplier = :stm,
                            qtrendFast = :qf, qtrendSlow = :qs, minRr = :rr, usarFiltroAtr = :fatr, usarBreakEven = :be, fechaRecomendacion = NOW()
                        WHERE {where_sql}
                    """), params)
                    saved_to_db = True
                elif s in ("ICHIMOKU", "ICHI"):
                    where_sql = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"
                    params = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "tp": int(best.get("tenkanPeriod", 9)), "kp": int(best.get("kijunPeriod", 26)),
                        "sp": int(best.get("senkouPeriod", 52)), "rr": float(best.get("minRr", 1.5)),
                        "htf": 1 if best.get("usarFiltroHtf") else 0,
                        "bb": 1 if best.get("usarFiltroBb") else 0,
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0,
                        "idc": int(idCuenta), "sym": symbol
                    }
                    if recordId:
                        params["rid"] = int(recordId)
                    db.execute(text(f"""
                        UPDATE userICHIMOKU
                        SET Temporalidad = :tf, periodo = :per, tenkanPeriod = :tp, kijunPeriod = :kp,
                            senkouPeriod = :sp, minRr = :rr, usarFiltroHtf = :htf, usarFiltroBb = :bb,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE {where_sql}
                    """), params)
                    saved_to_db = True
                elif s in ("PATRON4H", "PATRON"):
                    db.execute(text("""
                        UPDATE userPATRON4H
                        SET Temporalidad = :tf, periodo = :per, fvgMinPct = :fvg, displacementPct = :disp,
                            atrMult = :am, minRr = :rr, usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "fvg": float(best["fvgMinPct"]), "disp": float(best["displacementPct"]),
                        "am": float(best["atrMult"]), "rr": float(best["minRr"]),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "rid": int(recordId),
                    })
                    saved_to_db = True
                elif s in ("SPEEDBOT", "SPEED"):
                    db.execute(text("""
                        UPDATE userSPEEDBOT
                        SET Temporalidad = :tf, periodo = :per, atrMult = :am, bodyRatio = :br,
                            confirmRatio = :cr, minRr = :rr, usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "am": float(best["atrMult"]), "br": float(best["bodyRatio"]),
                        "cr": float(best["confirmRatio"]), "rr": float(best["minRr"]),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0, "rid": int(recordId),
                    })
                    saved_to_db = True
                elif s in ("SWING4H", "SWING"):
                    db.execute(text("""
                        UPDATE userSWING4H
                        SET Temporalidad = :tf, periodo = :per, donchianPeriod = :dp, emaPeriod = :ep,
                            minAdx = :adx, slAtrMult = :slm, trailAtrMult = :trm, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "dp": int(best.get("donchianPeriod", 15)), "ep": int(best.get("emaPeriod", 50)),
                        "adx": float(best.get("minAdx", 18.0)), "slm": float(best.get("slAtrMult", 1.8)),
                        "trm": float(best.get("trailAtrMult", 1.5)), "rr": float(best.get("minRr", 3.0)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", True) else 0, "rid": int(recordId),
                    })
                    saved_to_db = True
                elif s in ("PENDULUM", "RANGO", "REVERSION"):
                    db.execute(text("""
                        UPDATE userPENDULUM
                        SET Temporalidad = :tf, periodo = :per, maxAdx = :adx, bbStd = :bbs,
                            rsiLow = :rsil, slAtrMult = :slm, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "adx": float(best.get("maxAdx", 22.0)), "bbs": float(best.get("bbStd", 2.0)),
                        "rsil": float(best.get("rsiLow", 34.0)), "slm": float(best.get("slAtrMult", 1.5)),
                        "rr": float(best.get("minRr", 1.5)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "rid": int(recordId),
                    })
                    saved_to_db = True
                elif s in ("SWEEP", "TURTLESOUP"):
                    db.execute(text("""
                        UPDATE userSWEEP
                        SET Temporalidad = :tf, periodo = :per, lookback = :lb, minWickRatio = :mwr,
                            slAtrBuffer = :slb, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 90)),
                        "lb": int(best.get("lookback", 20)), "mwr": float(best.get("minWickRatio", 0.35)),
                        "slb": float(best.get("slAtrBuffer", 0.30)), "rr": float(best.get("minRr", 2.0)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "rid": int(recordId),
                    })
                    saved_to_db = True
                elif s in ("FIBONACCI", "FIBO", "GOLDEN"):
                    db.execute(text("""
                        UPDATE userFIBONACCI
                        SET Temporalidad = :tf, periodo = :per, pivotLen = :pl, minImpAtr = :mia,
                            minAdx = :ma, tpMode = :tpm, minRr = :rr,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE id = :rid
                    """), {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 180)),
                        "pl": int(best.get("pivotLen", 5)), "mia": float(best.get("minImpAtr", 2.5)),
                        "ma": float(best.get("minAdx", 18.0)), "tpm": str(best.get("tpMode", "swing0")),
                        "rr": float(best.get("minRr", 1.3)),
                        "be": 1 if best.get("usarBreakEven", True) else 0,
                        "tsl": 1 if best.get("usarTSL", False) else 0, "rid": int(recordId),
                    })
                    saved_to_db = True
                elif s in ("VWAP", "VWAPPULSE"):
                    where_sql = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"
                    params = {
                        "tf": best["temporalidad"], "per": int(best.get("periodo", 60)),
                        "ef": int(best.get("emaFast", 9)), "es": int(best.get("emaSlow", 21)),
                        "ap": int(best.get("adxPeriod", 14)), "ma": float(best.get("minAdx", 20.0)),
                        "rr": float(best.get("minRr", 2.0)), "mca": int(best.get("maxCrossAge", 12)),
                        "be": 1 if best.get("usarBreakEven") else 0,
                        "tsl": 1 if best.get("usarTSL") else 0,
                        "idc": int(idCuenta), "sym": symbol
                    }
                    if recordId:
                        params["rid"] = int(recordId)
                    db.execute(text(f"""
                        UPDATE userVWAP
                        SET Temporalidad = :tf, periodo = :per, emaFast = :ef, emaSlow = :es,
                            adxPeriod = :ap, minAdx = :ma, minRr = :rr, maxCrossAge = :mca,
                            usarBreakEven = :be, usarTSL = :tsl, fechaRecomendacion = NOW()
                        WHERE {where_sql}
                    """), params)
                    saved_to_db = True
                if saved_to_db and s not in ("RATIO", "RATIOS"):
                    _tbl_map_q = {
                        "RIDER": "userCART", "CART": "userCART",
                        "SNIPER": "userSNIPER",
                        "BREAKOUT": "userBREAKOUT", "BREAKOUTNY": "userBREAKOUT",
                        "SILVERBULLET": "userSILVERBULLET", "SB": "userSILVERBULLET",
                        "QTREND": "userQTREND", "QT": "userQTREND",
                        "ICHIMOKU": "userICHIMOKU", "ICHI": "userICHIMOKU",
                        "VWAP": "userVWAP", "VWAPPULSE": "userVWAP",
                        "PATRON4H": "userPATRON4H", "PATRON": "userPATRON4H",
                        "SPEEDBOT": "userSPEEDBOT", "SPEED": "userSPEEDBOT",
                    }
                    _tbl_q = _tbl_map_q.get(s)
                    _m_cal = res.get("metrics") or {}
                    _q_ok, _q_rsn = meets_quality_activation_gate(_m_cal, best, s)
                    _wr_m = _m_cal.get("winRate")
                    _ret_m = _m_cal.get("totalReturnPct")
                    _pnl_m = _m_cal.get("netProfit")
                    _neg_wr_rend = (
                        (_wr_m is None or float(_wr_m) <= 0.0)
                        or (_ret_m is None or float(_ret_m) < 1.0)
                        or (_pnl_m is not None and float(_pnl_m) <= 0.0)
                    )
                    if _tbl_q and (_neg_wr_rend or not _q_ok):
                        _wq = "id = :rid AND idCuenta = :idc" if recordId else "idCuenta = :idc AND symbol = :sym AND COALESCE(borrado, 0) = 0"
                        _pq = {"idc": int(idCuenta), "sym": symbol}
                        if recordId:
                            _pq["rid"] = int(recordId)
                        db.execute(text(f"UPDATE `{_tbl_q}` SET operar = 0 WHERE {_wq}"), _pq)
                        res["autoDisabled"] = True
                        res["autoDisableReason"] = _q_rsn if not _q_ok else "WR o Rendimiento <= 0"
                db.commit()
            except Exception as eSave:
                db.rollback()
                logger.error(f"Error guardando calibración automática {s}: {eSave}")
                saved_to_db = False

    res["savedToDb"] = saved_to_db
    res["blockedByOpenTrade"] = blocked_open
    return res


@router.post("/user-strategy/quick-add")
def quickAddUserStrategyPair(payload: Dict[str, Any], db: Session = Depends(get_db)):
    """
    Botón '+' unificado de Sección 1 para todas las 7 estrategias:
    - Si ya existe el registro para (idCuenta, par) con borrado=1, solo quita borrado=0 (reactiva).
    - Si ya existe activo (borrado=0), informa alreadyExists=True sin duplicar.
    - Si no existe, crea uno nuevo con defaults y operar=0.
    """
    s = str(payload.get("strategy") or "").strip().upper().replace(" ", "").replace("_", "")
    idUsuario = int(payload.get("idUsuario") or 1)
    idCuenta = int(payload.get("idCuenta") or 0)
    symbol = str(payload.get("symbol") or "").strip()
    pairA = str(payload.get("pairA") or symbol).strip()
    pairB = str(payload.get("pairB") or "").strip()

    if not idCuenta:
        raise HTTPException(status_code=400, detail="idCuenta es obligatorio.")

    try:
        if s in ("RATIO", "RATIOS"):
            if not pairA or not pairB or pairA == pairB:
                raise HTTPException(status_code=400, detail="Selecciona dos emisoras distintas para crear el Ratio.")
            existing = db.execute(text("""
                SELECT id, borrado FROM user_ratios
                WHERE idCuenta = :idc
                  AND ((numerador = :a AND denominador = :b) OR (numerador = :b AND denominador = :a))
                ORDER BY id DESC LIMIT 1
            """), {"idc": idCuenta, "a": pairA, "b": pairB}).fetchone()
            if existing:
                if existing[1]:
                    db.execute(text("UPDATE user_ratios SET borrado = 0, operar = 0 WHERE id = :id"), {"id": existing[0]})
                    db.commit()
                    return {"status": "success", "action": "reactivated", "id": existing[0], "message": f"Ratio {pairA} - {pairB} reactivado (ID #{existing[0]})."}
                return {"status": "success", "action": "exists", "id": existing[0], "message": f"El Ratio {pairA} - {pairB} ya existe activo (ID #{existing[0]})."}
            res = db.execute(text("""
                INSERT INTO user_ratios (idUsuario, idCuenta, numerador, denominador, Temporalidad, periodo, EMARapida, EMALenta, operar, borrado, tipoEntrada, accionCierre, tipoCierre, umbralDiferencia, salirBreakeven, usarTSL, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :a, :b, '1h', 180, 2, 20, 0, 0, 'Selectiva', 'Continua', 'Tolerante', 0.20, 1, 1, 'MANUAL', 'MANUAL', NOW())
            """), {"uid": idUsuario, "idc": idCuenta, "a": pairA, "b": pairB})
            db.commit()
            return {"status": "success", "action": "created", "id": res.lastrowid, "message": f"Ratio {pairA} - {pairB} creado (ID #{res.lastrowid})."}

        if not symbol:
            raise HTTPException(status_code=400, detail="Selecciona una emisora.")

        table_map = {
            "RIDER": ("userCART", """
                INSERT INTO userCART (idUsuario, idCuenta, symbol, Temporalidad, periodo, EMARapida, EMALenta, carWindow, emaSugerida, carMultiplier, operar, borrado, tipoEntrada, accionCierre, tipoCierre, umbralDiferencia, salirBreakeven, filtroHorario, horaInicio, horaFin, usarTSL, esperarCierreVela, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '1h', 180, 2, 20, 20, 20, 1.0, 0, 0, 'Selectiva', 'Continua', 'Tolerante', 0.20, 1, 1, '07:00', '16:00', 1, 0, 'MANUAL', 'MANUAL', NOW())
            """),
            "CART": ("userCART", """
                INSERT INTO userCART (idUsuario, idCuenta, symbol, Temporalidad, periodo, EMARapida, EMALenta, carWindow, emaSugerida, carMultiplier, operar, borrado, tipoEntrada, accionCierre, tipoCierre, umbralDiferencia, salirBreakeven, filtroHorario, horaInicio, horaFin, usarTSL, esperarCierreVela, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '1h', 180, 2, 20, 20, 20, 1.0, 0, 0, 'Selectiva', 'Continua', 'Tolerante', 0.20, 1, 1, '07:00', '16:00', 1, 0, 'MANUAL', 'MANUAL', NOW())
            """),
            "SNIPER": ("userSNIPER", """
                INSERT INTO userSNIPER (idUsuario, idCuenta, symbol, Temporalidad, periodo, minConfidence, minRr, maxRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, filtroHorario, horaInicio, horaFin, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '15min', 60, 65.0, 1.5, 2.5, 0, 0, 'Continua', 'Tolerante', 1, 1, 0, '07:00', '16:00', 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "BREAKOUT": ("userBREAKOUT", """
                INSERT INTO userBREAKOUT (idUsuario, idCuenta, symbol, Temporalidad, periodo, sesion, horaInicio, duracionRangoMin, horaFin, minRr, maxRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, usarEma200, usarImpulseMacd, cuerpoVelaMin, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '5min', 60, 'NY', '09:30', 15, '12:00', 1.5, 3.0, 0, 0, 'Continua', 'Tolerante', 1, 1, 1, 1, 0.60, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "SILVERBULLET": ("userSILVERBULLET", """
                INSERT INTO userSILVERBULLET (idUsuario, idCuenta, symbol, Temporalidad, periodo, ventana, fvgMinPct, minAdx, minRr, maxRr, usarFiltroHtf, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '5min', 60, 'ALL', 0.0001, 15.0, 1.5, 3.0, 0, 0, 0, 'Continua', 'Tolerante', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "QTREND": ("userQTREND", """
                INSERT INTO userQTREND (idUsuario, idCuenta, symbol, Temporalidad, periodo, supertrendPeriod, supertrendMultiplier, qtrendFast, qtrendSlow, minRr, maxCrossAge, usarFiltroAtr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '15min', 60, 10, 3.0, 11, 26, 1.5, 3, 1, 0, 0, 'Continua', 'Tolerante', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "ICHIMOKU": ("userICHIMOKU", """
                INSERT INTO userICHIMOKU (idUsuario, idCuenta, symbol, Temporalidad, periodo, tenkanPeriod, kijunPeriod, senkouPeriod, displacement, minRr, usarFiltroHtf, usarFiltroBb, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '15min', 60, 9, 26, 52, 26, 1.5, 1, 0, 0, 0, 'Continua', 'Tolerante', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "PATRON4H": ("userPATRON4H", """
                INSERT INTO userPATRON4H (idUsuario, idCuenta, symbol, Temporalidad, periodo, fvgMinPct, displacementPct, atrMult, minRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '4h', 60, 0.0001, 0.0005, 1.5, 1.5, 0, 0, 'Continua', 'Estructural', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "SPEEDBOT": ("userSPEEDBOT", """
                INSERT INTO userSPEEDBOT (idUsuario, idCuenta, symbol, Temporalidad, periodo, atrMult, bodyRatio, confirmRatio, minRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '15min', 60, 1.2, 0.75, 0.30, 2.0, 0, 0, 'Continua', 'Estructural', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "SWING4H": ("userSWING4H", """
                INSERT INTO userSWING4H (idUsuario, idCuenta, symbol, Temporalidad, periodo, donchianPeriod, emaPeriod, minAdx, slAtrMult, trailAtrMult, minRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '4h', 180, 15, 50, 18.0, 1.8, 1.5, 3.0, 0, 0, 'Continua', 'Estructural', 1, 1, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "PENDULUM": ("userPENDULUM", """
                INSERT INTO userPENDULUM (idUsuario, idCuenta, symbol, Temporalidad, periodo, maxAdx, bbStd, rsiLow, slAtrMult, minRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '15min', 60, 22.0, 2.0, 34.0, 1.5, 1.5, 0, 0, 'Continua', 'Estructural', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "SWEEP": ("userSWEEP", """
                INSERT INTO userSWEEP (idUsuario, idCuenta, symbol, Temporalidad, periodo, lookback, minWickRatio, slAtrBuffer, minRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '1h', 90, 20, 0.35, 0.30, 2.0, 0, 0, 'Continua', 'Estructural', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "FIBONACCI": ("userFIBONACCI", """
                INSERT INTO userFIBONACCI (idUsuario, idCuenta, symbol, Temporalidad, periodo, pivotLen, minImpAtr, minAdx, tpMode, minRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '1h', 180, 5, 2.5, 18.0, 'swing0', 1.3, 0, 0, 'Continua', 'Estructural', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
            "VWAP": ("userVWAP", """
                INSERT INTO userVWAP (idUsuario, idCuenta, symbol, Temporalidad, periodo, emaFast, emaSlow, adxPeriod, minAdx, minRr, maxCrossAge, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, '15min', 60, 9, 21, 14, 20.0, 2.0, 12, 0, 0, 'Continua', 'Estructural', 1, 0, 1.0, 'MANUAL', 'MANUAL', NOW())
            """),
        }
        if s not in table_map:
            raise HTTPException(status_code=400, detail=f"Estrategia no soportada: {s}")
        tbl, ins_sql = table_map[s]
        existing = db.execute(text(f"SELECT id, borrado FROM {tbl} WHERE idCuenta = :idc AND symbol = :sym ORDER BY id DESC LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
        if existing:
            if existing[1]:
                db.execute(text(f"UPDATE {tbl} SET borrado = 0, operar = 0 WHERE id = :id"), {"id": existing[0]})
                db.commit()
                return {"status": "success", "action": "reactivated", "id": existing[0], "message": f"{symbol} reactivado en {s} (ID #{existing[0]})."}
            return {"status": "success", "action": "exists", "id": existing[0], "message": f"{symbol} ya existe activo en {s} (ID #{existing[0]})."}
        res = db.execute(text(ins_sql), {"uid": idUsuario, "idc": idCuenta, "sym": symbol})
        db.commit()
        return {"status": "success", "action": "created", "id": res.lastrowid, "message": f"{symbol} añadido a {s} (ID #{res.lastrowid})."}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        logger.error(f"Error en quickAddUserStrategyPair ({s}): {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ==============================================================================
# ESTRATEGIA VWAP (EMA 9/21 + VWAP de Sesión + ADX Momentum)
# ==============================================================================

@router.get("/user-vwap/buscar")
def buscarUserVwap(idUsuario: int, symbol: str, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    try:
        sql = """
            SELECT id, idUsuario, idCuenta, symbol, Temporalidad, periodo,
                   emaFast, emaSlow, adxPeriod, minAdx, minRr, maxCrossAge,
                   operar, accionCierre, tipoCierre, usarBreakEven, usarTSL,
                   multiplicadorRiesgo, origen, estadoRecomendacion, fechaRecomendacion
            FROM userVWAP
            WHERE idUsuario = :u AND symbol = :s AND (borrado = 0 OR borrado IS NULL)
        """
        params: Dict[str, Any] = {"u": idUsuario, "s": symbol}
        if idCuenta is not None:
            sql += " AND idCuenta = :idc"
            params["idc"] = idCuenta
        sql += " ORDER BY id DESC LIMIT 1"
        row = db.execute(text(sql), params).mappings().first()
        if not row:
            return {"found": False}
        d = dict(row)
        d["found"] = True
        d["operar"] = bool(d.get("operar"))
        d["usarBreakEven"] = bool(d.get("usarBreakEven"))
        d["usarTSL"] = bool(d.get("usarTSL"))
        if d.get("fechaRecomendacion"):
            d["fechaRecomendacion"] = str(d["fechaRecomendacion"])
        return d
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/user-vwap/{idUsuario}")
def getUserVwapList(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    try:
        sql = """
            SELECT id, idUsuario, idCuenta, symbol, Temporalidad, periodo,
                   emaFast, emaSlow, adxPeriod, minAdx, minRr, maxCrossAge,
                   operar, accionCierre, tipoCierre, usarBreakEven, usarTSL,
                   multiplicadorRiesgo, origen, estadoRecomendacion, fechaRecomendacion, createdAt
            FROM userVWAP
            WHERE idUsuario = :u AND (borrado = 0 OR borrado IS NULL)
        """
        params: Dict[str, Any] = {"u": idUsuario}
        if idCuenta is not None:
            sql += " AND idCuenta = :idc"
            params["idc"] = idCuenta
        sql += " ORDER BY symbol ASC"
        rows = db.execute(text(sql), params).mappings().all()

        # Métricas semanales (Dom-Sáb)
        weekly_map: Dict[str, Dict[str, Any]] = {}
        if idCuenta is not None:
            now_dt = datetime.now()
            days_since_sun = (now_dt.weekday() + 1) % 7
            week_start = (now_dt - timedelta(days=days_since_sun)).replace(hour=0, minute=0, second=0, microsecond=0)
            w_rows = db.execute(text("""
                SELECT symbol,
                       SUM(CASE WHEN status = 'OPEN' THEN 1 ELSE 0 END) AS openCnt,
                       SUM(CASE WHEN status = 'CLOSED' THEN 1 ELSE 0 END) AS closedCnt,
                       SUM(CASE WHEN status = 'CLOSED' AND pnl > 0 THEN 1 ELSE 0 END) AS winCnt,
                       SUM(CASE WHEN status = 'CLOSED' AND pnl > 0 THEN pnl ELSE 0 END) AS grossWin,
                       SUM(CASE WHEN status = 'CLOSED' AND pnl < 0 THEN ABS(pnl) ELSE 0 END) AS grossLoss,
                       SUM(CASE WHEN status = 'CLOSED' THEN COALESCE(pnl, 0) ELSE 0 END) AS closedPnl,
                       SUM(COALESCE(margin_used, 0)) AS totalMrg
                FROM trades
                WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%%VWAP%%'
                  AND (status = 'OPEN' OR COALESCE(closeTime, openTime, candleTime) >= :ws)
                GROUP BY symbol
            """), {"idc": idCuenta, "ws": week_start}).mappings().all()
            for wr in w_rows:
                weekly_map[str(wr["symbol"]).upper()] = dict(wr)

        start_week_str_vwap = get_current_week_start_str()
        out = []
        for r in rows:
            sym = str(r["symbol"])
            wm = weekly_map.get(sym.upper()) or {}
            open_cnt = int(wm.get("openCnt") or 0)
            closed_cnt = int(wm.get("closedCnt") or 0)
            win_cnt = int(wm.get("winCnt") or 0)
            net_pnl = round(float(wm.get("closedPnl") or 0.0), 2)
            tot_mrg = round(float(wm.get("totalMrg") or 0.0), 2)
            pnl_pct = round((net_pnl / tot_mrg) * 100.0, 2) if tot_mrg > 0 else 0.0
            _vw_gw = float(wm.get("grossWin") or 0.0)
            _vw_gl = float(wm.get("grossLoss") or 0.0)
            win_rate = round((_vw_gw / (_vw_gw + _vw_gl)) * 100.0, 1) if (_vw_gw + _vw_gl) > 0 else 0.0
            if open_cnt > 0 and idCuenta is not None:
                try:
                    m_data = _get_real_trades_movimientos_data(sym, sym, idCuenta=int(idCuenta), strategy="VWAP", startDate=start_week_str_vwap, weeklyMode=True)
                    s_data = m_data.get("summary", {})
                    net_pnl = float(s_data.get("totalWeekPnl", s_data.get("netProfit", net_pnl)) or 0.0)
                    tot_mrg = float(s_data.get("totalWeekMargin", tot_mrg) or 0.0)
                    pnl_pct = float(s_data.get("plaPct", pnl_pct) or 0.0)
                    closed_cnt = int(s_data.get("closedTrades", closed_cnt) or 0)
                    open_cnt = int(s_data.get("openTrades", open_cnt) or 0)
                    win_cnt = int(s_data.get("winningTrades", win_cnt) or 0)
                    win_rate = float(s_data.get("wrUsd", s_data.get("winRate", win_rate)) or 0.0)
                except Exception:
                    pass
            out.append({
                "id": int(r["id"]),
                "idUsuario": int(r["idUsuario"]),
                "idCuenta": int(r["idCuenta"]),
                "symbol": sym,
                "temporalidad": str(r["Temporalidad"] or "15min"),
                "periodo": int(r["periodo"] or 60),
                "emaFast": int(r["emaFast"] or 9),
                "emaSlow": int(r["emaSlow"] or 21),
                "adxPeriod": int(r["adxPeriod"] or 14),
                "minAdx": float(r["minAdx"] or 20.0),
                "minRr": float(r["minRr"] or 2.0),
                "maxCrossAge": int(r["maxCrossAge"] or 12),
                "operar": bool(r["operar"]),
                "accionCierre": str(r["accionCierre"] or "Continua"),
                "tipoCierre": str(r["tipoCierre"] or "Estructural"),
                "usarBreakEven": bool(r["usarBreakEven"]),
                "usarTSL": bool(r["usarTSL"]),
                "multiplicadorRiesgo": float(r["multiplicadorRiesgo"] or 1.0),
                "origen": str(r["origen"] or "MANUAL"),
                "estadoRecomendacion": str(r["estadoRecomendacion"] or "MANUAL"),
                "fechaRecomendacion": str(r["fechaRecomendacion"]) if r.get("fechaRecomendacion") else "",
                "hasOpenTrades": (open_cnt > 0),
                "openTrades": open_cnt,
                "closedTrades": closed_cnt,
                "winningTrades": win_cnt,
                "winRate": win_rate,
                "netProfit": net_pnl,
                "totalWeekMargin": tot_mrg,
                "pnlPct": pnl_pct,
                "compatible": True,
                "incompatibleReason": "",
            })
        return annotate_strategy_list_compatibility(db, "VWAP", out)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-vwap/guardar")
def guardarUserVwap(payload: Dict[str, Any], db: Session = Depends(get_db)):
    try:
        idUsuario = int(payload.get("idUsuario") or 1)
        idCuenta = int(payload.get("idCuenta") or 0)
        symbol = str(payload.get("symbol") or "").strip()
        if not idCuenta or not symbol:
            raise HTTPException(status_code=400, detail="idCuenta y symbol son obligatorios.")
        p = {
            "uid": idUsuario, "idc": idCuenta, "sym": symbol,
            "tf": str(payload.get("temporalidad") or payload.get("Temporalidad") or "15min"),
            "per": int(payload.get("periodo") or 60),
            "ef": int(payload.get("emaFast") or 9),
            "es": int(payload.get("emaSlow") or 21),
            "ap": int(payload.get("adxPeriod") or 14),
            "ma": float(payload.get("minAdx") if payload.get("minAdx") is not None else 20.0),
            "rr": float(payload.get("minRr") if payload.get("minRr") is not None else 2.0),
            "mca": int(payload.get("maxCrossAge") or 12),
            "op": 1 if payload.get("operar") else 0,
            "ac": str(payload.get("accionCierre") or "Continua"),
            "tc": str(payload.get("tipoCierre") or "Estructural"),
            "be": 1 if payload.get("usarBreakEven", True) else 0,
            "tsl": 1 if payload.get("usarTSL", False) else 0,
            "mr": float(payload.get("multiplicadorRiesgo") or 1.0),
        }
        ex = db.execute(text("SELECT id FROM userVWAP WHERE idCuenta = :idc AND symbol = :sym ORDER BY id DESC LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
        if ex:
            p["id"] = int(ex[0])
            db.execute(text("""
                UPDATE userVWAP
                SET Temporalidad=:tf, periodo=:per, emaFast=:ef, emaSlow=:es, adxPeriod=:ap,
                    minAdx=:ma, minRr=:rr, maxCrossAge=:mca, operar=:op, borrado=0,
                    accionCierre=:ac, tipoCierre=:tc, usarBreakEven=:be, usarTSL=:tsl,
                    multiplicadorRiesgo=:mr
                WHERE id=:id
            """), p)
            rid = p["id"]
        else:
            res = db.execute(text("""
                INSERT INTO userVWAP (idUsuario, idCuenta, symbol, Temporalidad, periodo, emaFast, emaSlow,
                    adxPeriod, minAdx, minRr, maxCrossAge, operar, borrado, accionCierre, tipoCierre,
                    usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
                VALUES (:uid, :idc, :sym, :tf, :per, :ef, :es, :ap, :ma, :rr, :mca, :op, 0, :ac, :tc,
                    :be, :tsl, :mr, 'MANUAL', 'MANUAL', NOW())
            """), p)
            rid = res.lastrowid
        db.commit()
        return {"status": "success", "id": rid}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/user-vwap/borrar")
def borrarUserVwap(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    if not rid:
        raise HTTPException(status_code=400, detail="id obligatorio")
    db.execute(text("UPDATE userVWAP SET borrado = 1, operar = 0 WHERE id = :id"), {"id": int(rid)})
    db.commit()
    return {"status": "success"}


@router.post("/user-vwap/update-operar")
def updateOperarUserVwap(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    op = 1 if payload.get("operar") else 0
    if rid:
        db.execute(text("UPDATE userVWAP SET operar = :op WHERE id = :id"), {"op": op, "id": int(rid)})
    else:
        db.execute(text("UPDATE userVWAP SET operar = :op WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"),
                   {"op": op, "idc": int(payload.get("idCuenta") or 0), "sym": str(payload.get("symbol") or "")})
    db.commit()
    return {"status": "success", "operar": bool(op)}


@router.get("/trades/active-summary-vwap/{idCuenta}")
def getActiveSummaryVwap(idCuenta: int, db: Session = Depends(get_db)):
    rows = db.execute(text("""
        SELECT idTrade, symbol, setup, direction, size, entryPrice, stopLoss, takeProfit,
               isBreakEven, margin_used, pnl, openTime, candleTime, status, ticketId
        FROM trades
        WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%%VWAP%%' AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta}).mappings().fetchall()
    return _enrich_single_strategy_open_trades(db, idCuenta, rows)


@router.post("/trades/close-vwap/{idCuenta}")
async def closeVwapManual(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "VWAP", "UPPER(strategy) LIKE '%%VWAP%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/vwap/analysis/{symbol:path}")
async def getVwapAnalysis(
    symbol: str,
    timeframe: str = "15min",
    days: int = 60,
    idCuenta: Optional[int] = None,
    emaFast: Optional[int] = None,
    emaSlow: Optional[int] = None,
    adxPeriod: Optional[int] = None,
    minAdx: Optional[float] = None,
    minRr: Optional[float] = None,
    maxCrossAge: Optional[int] = None,
    usarBreakEven: Optional[bool] = None,
    usarTSL: Optional[bool] = None,
    db: Session = Depends(get_db),
):
    from backend.services.microVwap import fetchVwapCandlesHistory, calculateVwapAnalysis
    from backend.core.market_hours import is_market_open_at as _is_mo_vw

    tf_lower = (timeframe or "15min").strip().lower()
    df = await asyncio.to_thread(fetchVwapCandlesHistory, symbol=symbol, timeframe=tf_lower, days=max(10, int(days or 60)), limit=2500)
    if df is None or df.empty:
        return {"status": "error", "message": f"Sin velas para {symbol} ({tf_lower})"}

    efVal = int(emaFast or 9)
    esVal = int(emaSlow or 21)
    apVal = int(adxPeriod or 14)
    maVal = float(minAdx if minAdx is not None else 20.0)
    rrVal = float(minRr if minRr is not None else 2.0)
    mcaVal = int(maxCrossAge or 12)
    beVal = bool(True if usarBreakEven is None else usarBreakEven)
    tslVal = bool(False if usarTSL is None else usarTSL)

    accountCap = _get_strategy_allocated_capital(db, idCuenta, "VWAP", 1000.0)

    calcResult = await asyncio.to_thread(
        calculateVwapAnalysis,
        df=df, symbol=symbol, timeframe=tf_lower,
        emaFast=efVal, emaSlow=esVal, adxPeriod=apVal, minAdx=maVal,
        minRr=rrVal, maxCrossAge=mcaVal, usarBreakEven=beVal, usarTSL=tslVal,
        initialCapital=accountCap, riskPct=1.0,
    )

    liveLen = min(360, len(df))
    df_live = df.tail(liveLen)
    ind = calcResult.get("indicators", {})
    efList = (ind.get("emaFast", []) or [])[-liveLen:]
    esList = (ind.get("emaSlow", []) or [])[-liveLen:]
    vwList = (ind.get("vwap", []) or [])[-liveLen:]
    adxList = (ind.get("adx", []) or [])[-liveLen:]

    localTz = pytz.timezone("America/Mexico_City")
    historyList = []
    for pos_i, (idx, row) in enumerate(df_live.iterrows()):
        ts_str = idx.strftime("%Y-%m-%d %H:%M") if hasattr(idx, "strftime") else str(idx)
        time_ms = None
        if hasattr(idx, "timestamp"):
            time_ms = int((localTz.localize(idx) if getattr(idx, "tzinfo", None) is None else idx).timestamp() * 1000)
        historyList.append({
            "datetime": ts_str,
            "timeMs": time_ms,
            "open": round(float(row["open"]), 5),
            "high": round(float(row["high"]), 5),
            "low": round(float(row["low"]), 5),
            "close": round(float(row["close"]), 5),
            "volume": float(row.get("volume", 0.0) or 0.0),
            "marketOpen": bool(_is_mo_vw(symbol, ts_str)),
            "emaFast": efList[pos_i] if pos_i < len(efList) else None,
            "emaSlow": esList[pos_i] if pos_i < len(esList) else None,
            "vwap": vwList[pos_i] if pos_i < len(vwList) else None,
            "adx": adxList[pos_i] if pos_i < len(adxList) else None,
        })

    currentPx = float(df["close"].iloc[-1])
    activeTrade = None
    activeTradesList = []
    realTradesList = []
    if idCuenta:
        openRows = db.execute(text("""
            SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven,
                   margin_used, pnl, openTime, candleTime, status, ticketId
            FROM trades
            WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%%VWAP%%'
              AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
              AND status = 'OPEN'
            ORDER BY idTrade ASC
        """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()
        activeTradesList = _enrich_single_strategy_open_trades(db, idCuenta, openRows, fallback_px=currentPx)
        if activeTradesList:
            activeTrade = activeTradesList[0]

        rtRows = db.execute(text("""
            SELECT idTrade, symbol, direction, size, entryPrice, exitPrice, stopLoss, takeProfit,
                   pnl, openTime, closeTime, status, ticketId
            FROM trades
            WHERE idCuenta = :idc AND UPPER(strategy) LIKE '%%VWAP%%'
              AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
            ORDER BY idTrade DESC LIMIT 30
        """), {"idc": idCuenta, "sym": symbol}).mappings().fetchall()
        for rt in rtRows:
            realTradesList.append({
                "idTrade": int(rt["idTrade"]),
                "direction": str(rt["direction"] or ""),
                "size": float(rt["size"] or 0.0),
                "entryPrice": float(rt["entryPrice"] or 0.0),
                "exitPrice": float(rt["exitPrice"]) if rt["exitPrice"] is not None else None,
                "stopLoss": float(rt["stopLoss"]) if rt["stopLoss"] is not None else None,
                "takeProfit": float(rt["takeProfit"]) if rt["takeProfit"] is not None else None,
                "pnl": float(rt["pnl"] or 0.0),
                "openTime": rt["openTime"].strftime("%Y-%m-%d %H:%M") if rt.get("openTime") else "",
                "closeTime": rt["closeTime"].strftime("%Y-%m-%d %H:%M") if rt.get("closeTime") else "",
                "status": str(rt["status"] or ""),
            })

    return {
        "status": "success",
        "symbol": symbol,
        "timeframe": tf_lower,
        "history": historyList,
        "signals": calcResult.get("signals", []),
        "backtestTrades": calcResult.get("backtestTrades", []),
        "backtestMetrics": _enrich_backtest_metrics(calcResult.get("backtestMetrics", {}), calcResult.get("backtestTrades", []), accountCap, db=db, idCuenta=idCuenta, symbol=symbol),
        "currentState": calcResult.get("currentState", {}),
        "activeTrade": activeTrade,
        "activeTrades": activeTradesList,
        "realTrades": realTradesList,
    }



# ==============================================================================
# ENDPOINTS REUTILIZABLES PARA PATRON4H (Swing 4H FVG) Y SPEEDBOT (Momentum ATR)
# ==============================================================================
def _list_single_strategy_rows(db: Session, table_name: str, strategy_tag: str, idUsuario: int, idCuenta: Optional[int], extra_cols: List[str]):
    sql = f"""
        SELECT id, idUsuario, idCuenta, symbol, Temporalidad, periodo, minRr, operar,
               accionCierre, tipoCierre, usarBreakEven, usarTSL, multiplicadorRiesgo,
               origen, estadoRecomendacion, fechaRecomendacion, {', '.join(extra_cols)}
        FROM `{table_name}`
        WHERE (borrado = 0 OR borrado IS NULL)
    """
    params: Dict[str, Any] = {}
    if idCuenta:
        sql += " AND idCuenta = :idc"
        params["idc"] = idCuenta
    else:
        sql += " AND idUsuario = :uid"
        params["uid"] = idUsuario
    sql += " ORDER BY id ASC"
    rows = db.execute(text(sql), params).mappings().fetchall()

    start_week_str_gen = get_current_week_start_str()
    stats_map: Dict[str, Dict[str, Any]] = {}
    if idCuenta:
        t_rows = db.execute(text(f"""
            SELECT symbol, status, pnl, margin_used
            FROM trades
            WHERE idCuenta = :idc AND UPPER(strategy) LIKE :pat
              AND (status = 'OPEN' OR COALESCE(closeTime, openTime, candleTime) >= :ws)
        """), {"idc": idCuenta, "pat": f"%{strategy_tag}%", "ws": start_week_str_gen}).mappings().fetchall()
        for tr in t_rows:
            k = str(tr["symbol"] or "").replace("/", "").upper()
            st = stats_map.setdefault(k, {"open": 0, "closed": 0, "wins": 0, "pnl": 0.0, "margin": 0.0})
            if str(tr["status"] or "").upper() == "OPEN":
                st["open"] += 1
            else:
                st["closed"] += 1
                p = float(tr["pnl"] or 0.0)
                st["pnl"] += p
                if p > 0:
                    st["wins"] += 1
                    st["g_win"] = st.get("g_win", 0.0) + p
                elif p < 0:
                    st["g_loss"] = st.get("g_loss", 0.0) + abs(p)
            st["margin"] += float(tr["margin_used"] or 0.0)

    out = []
    for r in rows:
        sym = str(r["symbol"])
        k = sym.replace("/", "").upper()
        st = dict(stats_map.get(k, {"open": 0, "closed": 0, "wins": 0, "g_win": 0.0, "g_loss": 0.0, "pnl": 0.0, "margin": 0.0}))
        wr_override = None
        if st["open"] > 0 and idCuenta:
            try:
                m_data = _get_real_trades_movimientos_data(sym, sym, idCuenta=int(idCuenta), strategy=strategy_tag, startDate=start_week_str_gen, weeklyMode=True)
                s_data = m_data.get("summary", {})
                st["pnl"] = float(s_data.get("totalWeekPnl", s_data.get("netProfit", st["pnl"])) or 0.0)
                st["margin"] = float(s_data.get("totalWeekMargin", st["margin"]) or 0.0)
                st["closed"] = int(s_data.get("closedTrades", st["closed"]) or 0)
                st["open"] = int(s_data.get("openTrades", st["open"]) or 0)
                st["wins"] = int(s_data.get("winningTrades", st["wins"]) or 0)
                wr_override = float(s_data.get("wrUsd", s_data.get("winRate", 0.0)) or 0.0)
            except Exception:
                pass
        _ggw, _ggl = float(st.get("g_win") or 0.0), float(st.get("g_loss") or 0.0)
        wr = wr_override if wr_override is not None else (round((_ggw / (_ggw + _ggl) * 100.0), 1) if (_ggw + _ggl) > 0 else 0.0)
        pnl_pct = round((st["pnl"] / st["margin"] * 100.0), 2) if st["margin"] > 0 else 0.0
        item = {
            "id": int(r["id"]),
            "idUsuario": int(r["idUsuario"]),
            "idCuenta": int(r["idCuenta"]),
            "symbol": sym,
            "temporalidad": str(r["Temporalidad"] or "15min"),
            "periodo": int(r["periodo"] or 60),
            "minRr": float(r["minRr"] or 1.5),
            "operar": bool(r["operar"]),
            "accionCierre": str(r["accionCierre"] or "Continua"),
            "tipoCierre": str(r["tipoCierre"] or "Estructural"),
            "usarBreakEven": bool(r["usarBreakEven"]),
            "usarTSL": bool(r["usarTSL"]),
            "origen": str(r["origen"] or "MANUAL"),
            "estadoRecomendacion": str(r["estadoRecomendacion"] or "MANUAL"),
            "hasOpenTrades": (st["open"] > 0),
            "openTrades": st["open"],
            "closedTrades": st["closed"],
            "winningTrades": st["wins"],
            "winRate": wr,
            "netProfit": round(st["pnl"], 2),
            "totalWeekMargin": round(st["margin"], 2),
            "pnlPct": pnl_pct,
            "compatible": True,
            "incompatibleReason": "",
        }
        for col in extra_cols:
            item[col] = r[col] if isinstance(r[col], str) else (float(r[col]) if r[col] is not None else 0.0)
        out.append(item)
    return annotate_strategy_list_compatibility(db, strategy_tag, out)


def _active_summary_single_strategy(db: Session, idCuenta: int, strategy_tag: str):
    open_rows = db.execute(text("""
        SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven,
               margin_used, pnl, openTime, candleTime, status, ticketId
        FROM trades
        WHERE idCuenta = :idc AND UPPER(strategy) LIKE :pat AND status = 'OPEN'
        ORDER BY idTrade ASC
    """), {"idc": idCuenta, "pat": f"%{strategy_tag}%"}).mappings().fetchall()
    return _enrich_single_strategy_open_trades(db, idCuenta, open_rows)


def _close_single_strategy_manual(db: Session, idCuenta: int, strategy_tag: str, symbol: Optional[str]):
    from backend.services.trade_executor import execute_single_asset_close
    sql = "SELECT * FROM trades WHERE idCuenta = :idc AND UPPER(strategy) LIKE :pat AND status = 'OPEN'"
    params: Dict[str, Any] = {"idc": idCuenta, "pat": f"%{strategy_tag}%"}
    if symbol and symbol.strip():
        sql += " AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)"
        params["sym"] = symbol.strip()
    rows = db.execute(text(sql), params).mappings().fetchall()
    if not rows:
        return {"status": "error", "message": f"No se encontraron posiciones {strategy_tag} abiertas."}
    closed = 0
    for tr in rows:
        live = get_forex_live_price(str(tr["symbol"]), idCuenta, db) or float(tr["entryPrice"] or 0.0)
        res = execute_single_asset_close(db, idCuenta, int(tr["idTrade"]), live, reason=f"Cierre Manual {strategy_tag}")
        if res and res.get("success"):
            closed += 1
    return {"status": "success", "closed": closed}


def _build_strategy_analysis_payload(db: Session, idCuenta: Optional[int], symbol: str, tf_lower: str, strategy_tag: str, df, calc_res: Dict[str, Any], ind_keys: List[str]):
    from backend.core.market_hours import is_market_open_at as _is_mo
    live_len = min(360, len(df))
    df_live = df.tail(live_len)
    ind = calc_res.get("indicators", {})
    trimmed_ind = {k: (ind.get(k, []) or [])[-live_len:] for k in ind_keys}
    local_tz = pytz.timezone("America/Mexico_City")
    history_list = []
    for pos_i, (idx, row) in enumerate(df_live.iterrows()):
        ts_str = idx.strftime("%Y-%m-%d %H:%M") if hasattr(idx, "strftime") else str(idx)
        time_ms = int((local_tz.localize(idx) if getattr(idx, "tzinfo", None) is None else idx).timestamp() * 1000) if hasattr(idx, "timestamp") else None
        item = {
            "datetime": ts_str,
            "timeMs": time_ms,
            "open": round(float(row["open"]), 5),
            "high": round(float(row["high"]), 5),
            "low": round(float(row["low"]), 5),
            "close": round(float(row["close"]), 5),
            "volume": float(row.get("volume", 0.0) or 0.0),
            "marketOpen": bool(_is_mo(symbol, ts_str)),
        }
        for k in ind_keys:
            arr = trimmed_ind[k]
            item[k] = arr[pos_i] if pos_i < len(arr) else None
        history_list.append(item)

    cur_px = float(df["close"].iloc[-1])
    active_trades = []
    real_trades = []
    if idCuenta:
        open_rows = db.execute(text("""
            SELECT idTrade, symbol, direction, size, entryPrice, stopLoss, takeProfit, isBreakEven,
                   margin_used, pnl, openTime, candleTime, status, ticketId
            FROM trades
            WHERE idCuenta = :idc AND UPPER(strategy) LIKE :pat
              AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
              AND status = 'OPEN'
            ORDER BY idTrade ASC
        """), {"idc": idCuenta, "pat": f"%{strategy_tag}%", "sym": symbol}).mappings().fetchall()
        active_trades = _enrich_single_strategy_open_trades(db, idCuenta, open_rows, fallback_px=cur_px)

        rt_rows = db.execute(text("""
            SELECT idTrade, symbol, direction, size, entryPrice, exitPrice, stopLoss, takeProfit,
                   pnl, openTime, closeTime, status, ticketId
            FROM trades
            WHERE idCuenta = :idc AND UPPER(strategy) LIKE :pat
              AND (REPLACE(symbol, '/', '') = REPLACE(:sym, '/', '') OR setup = :sym)
            ORDER BY idTrade DESC LIMIT 30
        """), {"idc": idCuenta, "pat": f"%{strategy_tag}%", "sym": symbol}).mappings().fetchall()
        for rt in rt_rows:
            real_trades.append({
                "idTrade": int(rt["idTrade"]),
                "direction": str(rt["direction"] or ""),
                "size": float(rt["size"] or 0.0),
                "entryPrice": float(rt["entryPrice"] or 0.0),
                "exitPrice": float(rt["exitPrice"]) if rt["exitPrice"] is not None else None,
                "stopLoss": float(rt["stopLoss"]) if rt["stopLoss"] is not None else None,
                "takeProfit": float(rt["takeProfit"]) if rt["takeProfit"] is not None else None,
                "pnl": float(rt["pnl"] or 0.0),
                "openTime": rt["openTime"].strftime("%Y-%m-%d %H:%M") if rt.get("openTime") else "",
                "closeTime": rt["closeTime"].strftime("%Y-%m-%d %H:%M") if rt.get("closeTime") else "",
                "status": str(rt["status"] or ""),
            })

    acc_cap_real = _get_strategy_allocated_capital(db, idCuenta, strategy_tag, float((calc_res.get("backtestMetrics") or {}).get("initialCapital") or 1000.0))

    return {
        "status": "success",
        "symbol": symbol,
        "timeframe": tf_lower,
        "history": history_list,
        "signals": calc_res.get("signals", []),
        "backtestTrades": calc_res.get("backtestTrades", []),
        "backtestMetrics": _enrich_backtest_metrics(
            calc_res.get("backtestMetrics", {}),
            calc_res.get("backtestTrades", []),
            acc_cap_real,
            db=db,
            idCuenta=idCuenta,
            symbol=symbol,
        ),
        "currentState": calc_res.get("currentState", {}),
        "activeTrades": active_trades,
        "realTrades": real_trades,
    }


# --- PATRON4H ---
@router.get("/user-patron4h/{idUsuario}")
def listUserPatron4h(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    return _list_single_strategy_rows(db, "userPATRON4H", "PATRON4H", idUsuario, idCuenta, ["fvgMinPct", "displacementPct", "atrMult"])


@router.post("/user-patron4h/guardar")
def saveUserPatron4h(payload: Dict[str, Any], db: Session = Depends(get_db)):
    idUsuario = int(payload.get("idUsuario") or 1)
    idCuenta = int(payload.get("idCuenta") or 0)
    symbol = str(payload.get("symbol") or "").strip()
    if not idCuenta or not symbol:
        raise HTTPException(status_code=400, detail="idCuenta y symbol requeridos")
    p = {
        "uid": idUsuario, "idc": idCuenta, "sym": symbol,
        "tf": str(payload.get("temporalidad") or "4h"), "per": int(payload.get("periodo") or 60),
        "fvg": float(payload.get("fvgMinPct") or 0.0001), "disp": float(payload.get("displacementPct") or 0.0005),
        "am": float(payload.get("atrMult") or 1.5), "rr": float(payload.get("minRr") or 1.5),
        "op": 1 if payload.get("operar") else 0,
        "be": 1 if payload.get("usarBreakEven", True) else 0,
        "tsl": 1 if payload.get("usarTSL", False) else 0,
    }
    ex = db.execute(text("SELECT id FROM userPATRON4H WHERE idCuenta=:idc AND symbol=:sym ORDER BY id DESC LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
    if ex:
        p["rid"] = int(ex[0])
        db.execute(text("""
            UPDATE userPATRON4H SET Temporalidad=:tf, periodo=:per, fvgMinPct=:fvg, displacementPct=:disp,
                atrMult=:am, minRr=:rr, operar=:op, usarBreakEven=:be, usarTSL=:tsl, borrado=0
            WHERE id=:rid
        """), p)
        db.commit()
        return {"status": "success", "id": p["rid"]}
    r = db.execute(text("""
        INSERT INTO userPATRON4H (idUsuario, idCuenta, symbol, Temporalidad, periodo, fvgMinPct, displacementPct,
            atrMult, minRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL,
            multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
        VALUES (:uid, :idc, :sym, :tf, :per, :fvg, :disp, :am, :rr, :op, 0, 'Continua', 'Estructural', :be, :tsl,
            1.0, 'MANUAL', 'MANUAL', NOW())
    """), p)
    db.commit()
    return {"status": "success", "id": int(r.lastrowid or 0)}


@router.post("/user-patron4h/borrar")
def deleteUserPatron4h(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    if rid:
        db.execute(text("UPDATE userPATRON4H SET borrado = 1, operar = 0 WHERE id = :id"), {"id": int(rid)})
        db.commit()
    return {"status": "success"}


@router.post("/user-patron4h/update-operar")
def updateUserPatron4hOperar(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    op = 1 if payload.get("operar") else 0
    if rid:
        db.execute(text("UPDATE userPATRON4H SET operar = :op WHERE id = :id"), {"op": op, "id": int(rid)})
    elif payload.get("idCuenta") and payload.get("symbol"):
        db.execute(text("UPDATE userPATRON4H SET operar = :op WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"),
                   {"op": op, "idc": int(payload["idCuenta"]), "sym": str(payload["symbol"])})
    db.commit()
    return {"status": "success"}


@router.get("/trades/active-summary-patron4h/{idCuenta}")
def activeSummaryPatron4h(idCuenta: int, db: Session = Depends(get_db)):
    return _active_summary_single_strategy(db, idCuenta, "PATRON4H")


@router.post("/trades/close-patron4h/{idCuenta}")
async def closePatron4hManual(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "PATRON4H", "UPPER(strategy) LIKE '%%PATRON4H%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/patron4h/analysis/{symbol:path}")
async def getPatron4hAnalysis(
    symbol: str, timeframe: str = "4h", days: int = 60, idCuenta: Optional[int] = None,
    fvgMinPct: float = 0.0001, displacementPct: float = 0.0005, atrMult: float = 1.5,
    minRr: float = 1.5, usarBreakEven: bool = True, usarTSL: bool = False,
    db: Session = Depends(get_db),
):
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microPatron4h import calculatePatron4hAnalysis
    tf_lower = (timeframe or "4h").strip().lower()
    df = await asyncio.to_thread(fetchVwapCandlesHistory, symbol=symbol, timeframe=tf_lower, days=max(15, int(days or 60)), limit=2000)
    if df is None or df.empty:
        return {"status": "error", "message": f"Sin velas para {symbol} ({tf_lower})"}
    cap = _get_strategy_allocated_capital(db, idCuenta, "PATRON4H", 1000.0)
    calc_res = await asyncio.to_thread(
        calculatePatron4hAnalysis, df=df, symbol=symbol, timeframe=tf_lower,
        fvgMinPct=fvgMinPct, displacementPct=displacementPct, atrMult=atrMult,
        minRr=minRr, usarBreakEven=usarBreakEven, usarTSL=usarTSL, initialCapital=cap, riskPct=1.0,
    )
    return _build_strategy_analysis_payload(db, idCuenta, symbol, tf_lower, "PATRON4H", df, calc_res, ["ema21"])


# --- SPEEDBOT ---
@router.get("/user-speedbot/{idUsuario}")
def listUserSpeedBot(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    return _list_single_strategy_rows(db, "userSPEEDBOT", "SPEEDBOT", idUsuario, idCuenta, ["atrMult", "bodyRatio", "confirmRatio"])


@router.post("/user-speedbot/guardar")
def saveUserSpeedBot(payload: Dict[str, Any], db: Session = Depends(get_db)):
    idUsuario = int(payload.get("idUsuario") or 1)
    idCuenta = int(payload.get("idCuenta") or 0)
    symbol = str(payload.get("symbol") or "").strip()
    if not idCuenta or not symbol:
        raise HTTPException(status_code=400, detail="idCuenta y symbol requeridos")
    p = {
        "uid": idUsuario, "idc": idCuenta, "sym": symbol,
        "tf": str(payload.get("temporalidad") or "15min"), "per": int(payload.get("periodo") or 60),
        "am": float(payload.get("atrMult") or 1.2), "br": float(payload.get("bodyRatio") or 0.75),
        "cr": float(payload.get("confirmRatio") or 0.30), "rr": float(payload.get("minRr") or 2.0),
        "op": 1 if payload.get("operar") else 0,
        "be": 1 if payload.get("usarBreakEven", True) else 0,
        "tsl": 1 if payload.get("usarTSL", False) else 0,
    }
    ex = db.execute(text("SELECT id FROM userSPEEDBOT WHERE idCuenta=:idc AND symbol=:sym ORDER BY id DESC LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
    if ex:
        p["rid"] = int(ex[0])
        db.execute(text("""
            UPDATE userSPEEDBOT SET Temporalidad=:tf, periodo=:per, atrMult=:am, bodyRatio=:br,
                confirmRatio=:cr, minRr=:rr, operar=:op, usarBreakEven=:be, usarTSL=:tsl, borrado=0
            WHERE id=:rid
        """), p)
        db.commit()
        return {"status": "success", "id": p["rid"]}
    r = db.execute(text("""
        INSERT INTO userSPEEDBOT (idUsuario, idCuenta, symbol, Temporalidad, periodo, atrMult, bodyRatio,
            confirmRatio, minRr, operar, borrado, accionCierre, tipoCierre, usarBreakEven, usarTSL,
            multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
        VALUES (:uid, :idc, :sym, :tf, :per, :am, :br, :cr, :rr, :op, 0, 'Continua', 'Estructural', :be, :tsl,
            1.0, 'MANUAL', 'MANUAL', NOW())
    """), p)
    db.commit()
    return {"status": "success", "id": int(r.lastrowid or 0)}


@router.post("/user-speedbot/borrar")
def deleteUserSpeedBot(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    if rid:
        db.execute(text("UPDATE userSPEEDBOT SET borrado = 1, operar = 0 WHERE id = :id"), {"id": int(rid)})
        db.commit()
    return {"status": "success"}


@router.post("/user-speedbot/update-operar")
def updateUserSpeedBotOperar(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    op = 1 if payload.get("operar") else 0
    if rid:
        db.execute(text("UPDATE userSPEEDBOT SET operar = :op WHERE id = :id"), {"op": op, "id": int(rid)})
    elif payload.get("idCuenta") and payload.get("symbol"):
        db.execute(text("UPDATE userSPEEDBOT SET operar = :op WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"),
                   {"op": op, "idc": int(payload["idCuenta"]), "sym": str(payload["symbol"])})
    db.commit()
    return {"status": "success"}


@router.get("/trades/active-summary-speedbot/{idCuenta}")
def activeSummarySpeedBot(idCuenta: int, db: Session = Depends(get_db)):
    return _active_summary_single_strategy(db, idCuenta, "SPEEDBOT")


@router.post("/trades/close-speedbot/{idCuenta}")
async def closeSpeedBotManual(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "SPEEDBOT", "UPPER(strategy) LIKE '%%SPEEDBOT%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/speedbot/analysis/{symbol:path}")
async def getSpeedBotAnalysis(
    symbol: str, timeframe: str = "15min", days: int = 60, idCuenta: Optional[int] = None,
    atrMult: float = 1.2, bodyRatio: float = 0.75, confirmRatio: float = 0.30,
    minRr: float = 2.0, usarBreakEven: bool = True, usarTSL: bool = False,
    db: Session = Depends(get_db),
):
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microSpeedBot import calculateSpeedBotAnalysis
    tf_lower = (timeframe or "15min").strip().lower()
    df = await asyncio.to_thread(fetchVwapCandlesHistory, symbol=symbol, timeframe=tf_lower, days=max(15, int(days or 60)), limit=2500)
    if df is None or df.empty:
        return {"status": "error", "message": f"Sin velas para {symbol} ({tf_lower})"}
    cap = _get_strategy_allocated_capital(db, idCuenta, "SPEEDBOT", 1000.0)
    calc_res = await asyncio.to_thread(
        calculateSpeedBotAnalysis, df=df, symbol=symbol, timeframe=tf_lower,
        atrMult=atrMult, bodyRatio=bodyRatio, confirmRatio=confirmRatio,
        minRr=minRr, usarBreakEven=usarBreakEven, usarTSL=usarTSL, initialCapital=cap, riskPct=1.0,
    )
    return _build_strategy_analysis_payload(db, idCuenta, symbol, tf_lower, "SPEEDBOT", df, calc_res, ["ema9", "atr14"])


# --- SWING4H ---
@router.get("/user-swing4h/{idUsuario}")
def listUserSwing4h(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    return _list_single_strategy_rows(db, "userSWING4H", "SWING4H", idUsuario, idCuenta, ["donchianPeriod", "emaPeriod", "minAdx", "slAtrMult", "trailAtrMult"])


@router.post("/user-swing4h/guardar")
def saveUserSwing4h(payload: Dict[str, Any], db: Session = Depends(get_db)):
    idUsuario = int(payload.get("idUsuario") or 1)
    idCuenta = int(payload.get("idCuenta") or 0)
    symbol = str(payload.get("symbol") or "").strip()
    if not idCuenta or not symbol:
        raise HTTPException(status_code=400, detail="idCuenta y symbol requeridos")
    p = {
        "uid": idUsuario, "idc": idCuenta, "sym": symbol,
        "tf": str(payload.get("temporalidad") or "4h"), "per": int(payload.get("periodo") or 180),
        "dp": int(payload.get("donchianPeriod") or 15), "ep": int(payload.get("emaPeriod") or 50),
        "adx": float(payload.get("minAdx") or 18.0), "slm": float(payload.get("slAtrMult") or 1.8),
        "trm": float(payload.get("trailAtrMult") or 1.5), "rr": float(payload.get("minRr") or 3.0),
        "op": 1 if payload.get("operar") else 0,
        "be": 1 if payload.get("usarBreakEven", True) else 0,
        "tsl": 1 if payload.get("usarTSL", True) else 0,
    }
    ex = db.execute(text("SELECT id FROM userSWING4H WHERE idCuenta=:idc AND symbol=:sym ORDER BY id DESC LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
    if ex:
        p["rid"] = int(ex[0])
        db.execute(text("""
            UPDATE userSWING4H SET Temporalidad=:tf, periodo=:per, donchianPeriod=:dp, emaPeriod=:ep,
                minAdx=:adx, slAtrMult=:slm, trailAtrMult=:trm, minRr=:rr, operar=:op,
                usarBreakEven=:be, usarTSL=:tsl, borrado=0
            WHERE id=:rid
        """), p)
        db.commit()
        return {"status": "success", "id": p["rid"]}
    r = db.execute(text("""
        INSERT INTO userSWING4H (idUsuario, idCuenta, symbol, Temporalidad, periodo, donchianPeriod, emaPeriod,
            minAdx, slAtrMult, trailAtrMult, minRr, operar, borrado, accionCierre, tipoCierre,
            usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
        VALUES (:uid, :idc, :sym, :tf, :per, :dp, :ep, :adx, :slm, :trm, :rr, :op, 0,
            'Continua', 'Estructural', :be, :tsl, 1.0, 'MANUAL', 'MANUAL', NOW())
    """), p)
    db.commit()
    return {"status": "success", "id": int(r.lastrowid or 0)}


@router.post("/user-swing4h/borrar")
def deleteUserSwing4h(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    if rid:
        db.execute(text("UPDATE userSWING4H SET borrado = 1, operar = 0 WHERE id = :id"), {"id": int(rid)})
        db.commit()
    return {"status": "success"}


@router.post("/user-swing4h/update-operar")
def updateUserSwing4hOperar(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    op = 1 if payload.get("operar") else 0
    if rid:
        db.execute(text("UPDATE userSWING4H SET operar = :op WHERE id = :id"), {"op": op, "id": int(rid)})
    elif payload.get("idCuenta") and payload.get("symbol"):
        db.execute(text("UPDATE userSWING4H SET operar = :op WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"),
                   {"op": op, "idc": int(payload["idCuenta"]), "sym": str(payload["symbol"])})
    db.commit()
    return {"status": "success"}


@router.get("/trades/active-summary-swing4h/{idCuenta}")
def activeSummarySwing4h(idCuenta: int, db: Session = Depends(get_db)):
    return _active_summary_single_strategy(db, idCuenta, "SWING4H")


@router.post("/trades/close-swing4h/{idCuenta}")
async def closeSwing4hManual(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "SWING4H", "UPPER(strategy) LIKE '%%SWING4H%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/swing4h/analysis/{symbol:path}")
async def getSwing4hAnalysis(
    symbol: str, timeframe: str = "4h", days: int = 180, idCuenta: Optional[int] = None,
    donchianPeriod: int = 15, emaPeriod: int = 50, minAdx: float = 18.0,
    slAtrMult: float = 1.8, trailAtrMult: float = 1.5, minRr: float = 3.0,
    usarBreakEven: bool = True, usarTSL: bool = True,
    db: Session = Depends(get_db),
):
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microSwing4h import calculateSwing4hAnalysis
    tf_lower = (timeframe or "4h").strip().lower()
    df = await asyncio.to_thread(fetchVwapCandlesHistory, symbol=symbol, timeframe=tf_lower, days=max(90, int(days or 180)), limit=1500)
    if df is None or df.empty:
        return {"status": "error", "message": f"Sin velas para {symbol} ({tf_lower})"}
    cap = _get_strategy_allocated_capital(db, idCuenta, "SWING4H", 1000.0)
    calc_res = await asyncio.to_thread(
        calculateSwing4hAnalysis, df=df, symbol=symbol, timeframe=tf_lower,
        donchianPeriod=donchianPeriod, emaPeriod=emaPeriod, minAdx=minAdx,
        slAtrMult=slAtrMult, trailAtrMult=trailAtrMult, minRr=minRr,
        usarBreakEven=usarBreakEven, usarTSL=usarTSL, initialCapital=cap, riskPct=1.0,
    )
    return _build_strategy_analysis_payload(db, idCuenta, symbol, tf_lower, "SWING4H", df, calc_res, ["ema50", "donchianHigh", "donchianLow", "atr14"])


# --- PENDULUM ---
@router.get("/user-pendulum/{idUsuario}")
def listUserPendulum(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    return _list_single_strategy_rows(db, "userPENDULUM", "PENDULUM", idUsuario, idCuenta, ["maxAdx", "bbStd", "rsiLow", "slAtrMult"])


@router.post("/user-pendulum/guardar")
def saveUserPendulum(payload: Dict[str, Any], db: Session = Depends(get_db)):
    idUsuario = int(payload.get("idUsuario") or 1)
    idCuenta = int(payload.get("idCuenta") or 0)
    symbol = str(payload.get("symbol") or "").strip()
    if not idCuenta or not symbol:
        raise HTTPException(status_code=400, detail="idCuenta y symbol requeridos")
    p = {
        "uid": idUsuario, "idc": idCuenta, "sym": symbol,
        "tf": str(payload.get("temporalidad") or "15min"), "per": int(payload.get("periodo") or 60),
        "adx": float(payload.get("maxAdx") or 22.0), "bbs": float(payload.get("bbStd") or 2.0),
        "rsil": float(payload.get("rsiLow") or 34.0), "slm": float(payload.get("slAtrMult") or 1.5),
        "rr": float(payload.get("minRr") or 1.5),
        "op": 1 if payload.get("operar") else 0,
        "be": 1 if payload.get("usarBreakEven", True) else 0,
        "tsl": 1 if payload.get("usarTSL", False) else 0,
    }
    ex = db.execute(text("SELECT id FROM userPENDULUM WHERE idCuenta=:idc AND symbol=:sym ORDER BY id DESC LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
    if ex:
        p["rid"] = int(ex[0])
        db.execute(text("""
            UPDATE userPENDULUM SET Temporalidad=:tf, periodo=:per, maxAdx=:adx, bbStd=:bbs,
                rsiLow=:rsil, slAtrMult=:slm, minRr=:rr, operar=:op,
                usarBreakEven=:be, usarTSL=:tsl, borrado=0
            WHERE id=:rid
        """), p)
        db.commit()
        return {"status": "success", "id": p["rid"]}
    r = db.execute(text("""
        INSERT INTO userPENDULUM (idUsuario, idCuenta, symbol, Temporalidad, periodo, maxAdx, bbStd,
            rsiLow, slAtrMult, minRr, operar, borrado, accionCierre, tipoCierre,
            usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
        VALUES (:uid, :idc, :sym, :tf, :per, :adx, :bbs, :rsil, :slm, :rr, :op, 0,
            'Continua', 'Estructural', :be, :tsl, 1.0, 'MANUAL', 'MANUAL', NOW())
    """), p)
    db.commit()
    return {"status": "success", "id": int(r.lastrowid or 0)}


@router.post("/user-pendulum/borrar")
def deleteUserPendulum(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    if rid:
        db.execute(text("UPDATE userPENDULUM SET borrado = 1, operar = 0 WHERE id = :id"), {"id": int(rid)})
        db.commit()
    return {"status": "success"}


@router.post("/user-pendulum/update-operar")
def updateUserPendulumOperar(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    op = 1 if payload.get("operar") else 0
    if rid:
        db.execute(text("UPDATE userPENDULUM SET operar = :op WHERE id = :id"), {"op": op, "id": int(rid)})
    elif payload.get("idCuenta") and payload.get("symbol"):
        db.execute(text("UPDATE userPENDULUM SET operar = :op WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"),
                   {"op": op, "idc": int(payload["idCuenta"]), "sym": str(payload["symbol"])})
    db.commit()
    return {"status": "success"}


@router.get("/trades/active-summary-pendulum/{idCuenta}")
def activeSummaryPendulum(idCuenta: int, db: Session = Depends(get_db)):
    return _active_summary_single_strategy(db, idCuenta, "PENDULUM")


@router.post("/trades/close-pendulum/{idCuenta}")
async def closePendulumManual(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "PENDULUM", "UPPER(strategy) LIKE '%%PENDULUM%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/pendulum/analysis/{symbol:path}")
async def getPendulumAnalysis(
    symbol: str, timeframe: str = "15min", days: int = 60, idCuenta: Optional[int] = None,
    maxAdx: float = 22.0, bbStd: float = 2.0, rsiLow: float = 34.0,
    slAtrMult: float = 1.5, minRr: float = 1.5,
    usarBreakEven: bool = True, usarTSL: bool = False,
    db: Session = Depends(get_db),
):
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microPendulum import calculatePendulumAnalysis
    tf_lower = (timeframe or "15min").strip().lower()
    df = await asyncio.to_thread(fetchVwapCandlesHistory, symbol=symbol, timeframe=tf_lower, days=max(15, int(days or 60)), limit=2500)
    if df is None or df.empty:
        return {"status": "error", "message": f"Sin velas para {symbol} ({tf_lower})"}
    cap = _get_strategy_allocated_capital(db, idCuenta, "PENDULUM", 1000.0)
    calc_res = await asyncio.to_thread(
        calculatePendulumAnalysis, df=df, symbol=symbol, timeframe=tf_lower,
        maxAdx=maxAdx, bbStd=bbStd, rsiLow=rsiLow, slAtrMult=slAtrMult,
        minRr=minRr, usarBreakEven=usarBreakEven, usarTSL=usarTSL, initialCapital=cap, riskPct=1.0,
    )
    return _build_strategy_analysis_payload(db, idCuenta, symbol, tf_lower, "PENDULUM", df, calc_res, ["bbMid", "bbUpper", "bbLower", "atr14"])


# --- SWEEP ---
@router.get("/user-sweep/{idUsuario}")
def listUserSweep(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    return _list_single_strategy_rows(db, "userSWEEP", "SWEEP", idUsuario, idCuenta, ["lookback", "minWickRatio", "slAtrBuffer"])


@router.post("/user-sweep/guardar")
def saveUserSweep(payload: Dict[str, Any], db: Session = Depends(get_db)):
    idUsuario = int(payload.get("idUsuario") or 1)
    idCuenta = int(payload.get("idCuenta") or 0)
    symbol = str(payload.get("symbol") or "").strip()
    if not idCuenta or not symbol:
        raise HTTPException(status_code=400, detail="idCuenta y symbol requeridos")
    p = {
        "uid": idUsuario, "idc": idCuenta, "sym": symbol,
        "tf": str(payload.get("temporalidad") or "1h"), "per": int(payload.get("periodo") or 90),
        "lb": int(payload.get("lookback") or 20), "mwr": float(payload.get("minWickRatio") or 0.35),
        "slb": float(payload.get("slAtrBuffer") or 0.30), "rr": float(payload.get("minRr") or 2.0),
        "op": 1 if payload.get("operar") else 0,
        "be": 1 if payload.get("usarBreakEven", True) else 0,
        "tsl": 1 if payload.get("usarTSL", False) else 0,
    }
    ex = db.execute(text("SELECT id FROM userSWEEP WHERE idCuenta=:idc AND symbol=:sym ORDER BY id DESC LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
    if ex:
        p["rid"] = int(ex[0])
        db.execute(text("""
            UPDATE userSWEEP SET Temporalidad=:tf, periodo=:per, lookback=:lb, minWickRatio=:mwr,
                slAtrBuffer=:slb, minRr=:rr, operar=:op, usarBreakEven=:be, usarTSL=:tsl, borrado=0
            WHERE id=:rid
        """), p)
        db.commit()
        return {"status": "success", "id": p["rid"]}
    r = db.execute(text("""
        INSERT INTO userSWEEP (idUsuario, idCuenta, symbol, Temporalidad, periodo, lookback, minWickRatio,
            slAtrBuffer, minRr, operar, borrado, accionCierre, tipoCierre,
            usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
        VALUES (:uid, :idc, :sym, :tf, :per, :lb, :mwr, :slb, :rr, :op, 0,
            'Continua', 'Estructural', :be, :tsl, 1.0, 'MANUAL', 'MANUAL', NOW())
    """), p)
    db.commit()
    return {"status": "success", "id": int(r.lastrowid or 0)}


@router.post("/user-sweep/borrar")
def deleteUserSweep(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    if rid:
        db.execute(text("UPDATE userSWEEP SET borrado = 1, operar = 0 WHERE id = :id"), {"id": int(rid)})
        db.commit()
    return {"status": "success"}


@router.post("/user-sweep/update-operar")
def updateUserSweepOperar(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    op = 1 if payload.get("operar") else 0
    if rid:
        db.execute(text("UPDATE userSWEEP SET operar = :op WHERE id = :id"), {"op": op, "id": int(rid)})
    elif payload.get("idCuenta") and payload.get("symbol"):
        db.execute(text("UPDATE userSWEEP SET operar = :op WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"),
                   {"op": op, "idc": int(payload["idCuenta"]), "sym": str(payload["symbol"])})
    db.commit()
    return {"status": "success"}


@router.get("/trades/active-summary-sweep/{idCuenta}")
def activeSummarySweep(idCuenta: int, db: Session = Depends(get_db)):
    return _active_summary_single_strategy(db, idCuenta, "SWEEP")


@router.post("/trades/close-sweep/{idCuenta}")
async def closeSweepManual(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "SWEEP", "UPPER(strategy) LIKE '%%SWEEP%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/sweep/analysis/{symbol:path}")
async def getSweepAnalysis(
    symbol: str, timeframe: str = "1h", days: int = 90, idCuenta: Optional[int] = None,
    lookback: int = 20, minWickRatio: float = 0.35, slAtrBuffer: float = 0.30,
    minRr: float = 2.0, usarBreakEven: bool = True, usarTSL: bool = False,
    db: Session = Depends(get_db),
):
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microSweep import calculateSweepAnalysis
    tf_lower = (timeframe or "1h").strip().lower()
    df = await asyncio.to_thread(fetchVwapCandlesHistory, symbol=symbol, timeframe=tf_lower, days=max(30, int(days or 90)), limit=2500)
    if df is None or df.empty:
        return {"status": "error", "message": f"Sin velas para {symbol} ({tf_lower})"}
    cap = _get_strategy_allocated_capital(db, idCuenta, "SWEEP", 1000.0)
    calc_res = await asyncio.to_thread(
        calculateSweepAnalysis, df=df, symbol=symbol, timeframe=tf_lower,
        lookback=lookback, minWickRatio=minWickRatio, slAtrBuffer=slAtrBuffer,
        minRr=minRr, usarBreakEven=usarBreakEven, usarTSL=usarTSL, initialCapital=cap, riskPct=1.0,
    )
    return _build_strategy_analysis_payload(db, idCuenta, symbol, tf_lower, "SWEEP", df, calc_res, ["rangeHigh", "rangeLow", "ema20", "atr14"])


# --- FIBONACCI (Golden Zone 0.50 - 0.618) ---
@router.get("/user-fibonacci/{idUsuario}")
def listUserFibonacci(idUsuario: int, idCuenta: Optional[int] = None, db: Session = Depends(get_db)):
    return _list_single_strategy_rows(db, "userFIBONACCI", "FIBONACCI", idUsuario, idCuenta, ["pivotLen", "minImpAtr", "minAdx", "tpMode"])


@router.post("/user-fibonacci/guardar")
def saveUserFibonacci(payload: Dict[str, Any], db: Session = Depends(get_db)):
    idUsuario = int(payload.get("idUsuario") or 1)
    idCuenta = int(payload.get("idCuenta") or 0)
    symbol = str(payload.get("symbol") or "").strip()
    if not idCuenta or not symbol:
        raise HTTPException(status_code=400, detail="idCuenta y symbol requeridos")
    p = {
        "uid": idUsuario, "idc": idCuenta, "sym": symbol,
        "tf": str(payload.get("temporalidad") or "1h"), "per": int(payload.get("periodo") or 180),
        "pl": int(payload.get("pivotLen") or 5), "mia": float(payload.get("minImpAtr") or 2.5),
        "ma": float(payload.get("minAdx") or 18.0), "tpm": str(payload.get("tpMode") or "swing0"),
        "rr": float(payload.get("minRr") or 1.3),
        "op": 1 if payload.get("operar") else 0,
        "be": 1 if payload.get("usarBreakEven", True) else 0,
        "tsl": 1 if payload.get("usarTSL", False) else 0,
    }
    ex = db.execute(text("SELECT id FROM userFIBONACCI WHERE idCuenta=:idc AND symbol=:sym ORDER BY id DESC LIMIT 1"), {"idc": idCuenta, "sym": symbol}).fetchone()
    if ex:
        p["rid"] = int(ex[0])
        db.execute(text("""
            UPDATE userFIBONACCI SET Temporalidad=:tf, periodo=:per, pivotLen=:pl, minImpAtr=:mia,
                minAdx=:ma, tpMode=:tpm, minRr=:rr, operar=:op, usarBreakEven=:be, usarTSL=:tsl, borrado=0
            WHERE id=:rid
        """), p)
        db.commit()
        return {"status": "success", "id": p["rid"]}
    r = db.execute(text("""
        INSERT INTO userFIBONACCI (idUsuario, idCuenta, symbol, Temporalidad, periodo, pivotLen, minImpAtr,
            minAdx, tpMode, minRr, operar, borrado, accionCierre, tipoCierre,
            usarBreakEven, usarTSL, multiplicadorRiesgo, origen, estadoRecomendacion, createdAt)
        VALUES (:uid, :idc, :sym, :tf, :per, :pl, :mia, :ma, :tpm, :rr, :op, 0,
            'Continua', 'Estructural', :be, :tsl, 1.0, 'MANUAL', 'MANUAL', NOW())
    """), p)
    db.commit()
    return {"status": "success", "id": int(r.lastrowid or 0)}


@router.post("/user-fibonacci/borrar")
def deleteUserFibonacci(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    if rid:
        db.execute(text("UPDATE userFIBONACCI SET borrado = 1, operar = 0 WHERE id = :id"), {"id": int(rid)})
        db.commit()
    return {"status": "success"}


@router.post("/user-fibonacci/update-operar")
def updateUserFibonacciOperar(payload: Dict[str, Any], db: Session = Depends(get_db)):
    rid = payload.get("id")
    op = 1 if payload.get("operar") else 0
    if rid:
        db.execute(text("UPDATE userFIBONACCI SET operar = :op WHERE id = :id"), {"op": op, "id": int(rid)})
    elif payload.get("idCuenta") and payload.get("symbol"):
        db.execute(text("UPDATE userFIBONACCI SET operar = :op WHERE idCuenta = :idc AND symbol = :sym AND (borrado = 0 OR borrado IS NULL)"),
                   {"op": op, "idc": int(payload["idCuenta"]), "sym": str(payload["symbol"])})
    db.commit()
    return {"status": "success"}


@router.get("/trades/active-summary-fibonacci/{idCuenta}")
def activeSummaryFibonacci(idCuenta: int, db: Session = Depends(get_db)):
    return _active_summary_single_strategy(db, idCuenta, "FIBONACCI")


@router.post("/trades/close-fibonacci/{idCuenta}")
async def closeFibonacciManual(idCuenta: int, payload: Dict[str, Any] = {}, db: Session = Depends(get_db)):
    try:
        return await _execute_manual_strategy_close(
            db, idCuenta, "FIBONACCI", "UPPER(strategy) LIKE '%%FIBONACCI%%'", payload
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/fibonacci/analysis/{symbol:path}")
async def getFibonacciAnalysis(
    symbol: str, timeframe: str = "1h", days: int = 180, idCuenta: Optional[int] = None,
    pivotLen: int = 5, minImpAtr: float = 2.5, minAdx: float = 18.0, tpMode: str = "swing0",
    minRr: float = 1.3, usarBreakEven: bool = True, usarTSL: bool = False,
    db: Session = Depends(get_db),
):
    from backend.services.microVwap import fetchVwapCandlesHistory
    from backend.services.microFibonacci import calculateFibonacciAnalysis
    tf_lower = (timeframe or "1h").strip().lower()
    df = await asyncio.to_thread(fetchVwapCandlesHistory, symbol=symbol, timeframe=tf_lower, days=max(90, int(days or 180)), limit=3000)
    if df is None or df.empty:
        return {"status": "error", "message": f"Sin velas para {symbol} ({tf_lower})"}
    cap = _get_strategy_allocated_capital(db, idCuenta, "FIBONACCI", 1000.0)
    calc_res = await asyncio.to_thread(
        calculateFibonacciAnalysis, df=df, symbol=symbol, timeframe=tf_lower,
        pivotLen=pivotLen, minImpAtr=minImpAtr, minAdx=minAdx, tpMode=tpMode,
        minRr=minRr, usarBreakEven=usarBreakEven, usarTSL=usarTSL, initialCapital=cap, riskPct=1.0,
    )
    return _build_strategy_analysis_payload(db, idCuenta, symbol, tf_lower, "FIBONACCI", df, calc_res, ["ema50", "fib50", "fib618", "fib786", "atr14"])



# ==============================================================================
# MATRIZ DE RENDIMIENTO (ACTIVOS x ESTRATEGIAS) POR PERIODO
# ==============================================================================
PERF_MATRIX_STRATEGIES = [
    "RATIO",
    "RIDER",
    "SILVERBULLET",
    "QTREND",
    "ICHIMOKU",
    "VWAP",
    "PATRON4H",
    "SWING4H",
    "PENDULUM",
    "FIBONACCI",
    "SNIPER",
    "SPEEDBOT",
    "SWEEP",
    "BREAKOUT",
]


@router.get("/analytics/performance-matrix")
def get_performance_matrix(
    idCuenta: Optional[int] = None,
    startDate: Optional[str] = None,
    endDate: Optional[str] = None,
    mode: str = "acumulado",
    db: Session = Depends(get_db),
):
    """
    Devuelve la matriz Activos (filas) x Estrategias (columnas, en el mismo orden
    que los botones del dashboard) con el PnL realizado ($) excluyendo cualquier
    operación con temporalidad <= 5 min (1m, 2m, 3m, 5m).
    Modos soportados:
      - acumulado (default): suma directa en el periodo [startDate, endDate].
      - ponderado: ponderación por recencia de 3 semanas anclada en endDate:
        50% semana actual (S0) + 30% semana anterior (S-1) + 20% hace 2 semanas (S-2).
    """
    now = datetime.now()
    days_since_sunday = (now.weekday() + 1) % 7
    default_start = (now - timedelta(days=days_since_sunday)).strftime("%Y-%m-%d")
    default_end = now.strftime("%Y-%m-%d")

    mode_norm = "ponderado" if str(mode or "").strip().lower() in ("ponderado", "weighted", "true", "1") else "acumulado"

    s_date = (startDate or "").strip() or default_start
    e_date = (endDate or "").strip() or default_end
    try:
        dt_start = datetime.strptime(s_date, "%Y-%m-%d")
    except Exception:
        s_date = default_start
        dt_start = datetime.strptime(s_date, "%Y-%m-%d")
    try:
        dt_end = datetime.strptime(e_date, "%Y-%m-%d")
    except Exception:
        e_date = default_end
        dt_end = datetime.strptime(e_date, "%Y-%m-%d")
    if dt_end < dt_start:
        dt_start, dt_end = dt_end, dt_start
        s_date, e_date = dt_start.strftime("%Y-%m-%d"), dt_end.strftime("%Y-%m-%d")

    dt_end_inclusive = dt_end.replace(hour=23, minute=59, second=59)

    account_name = "Todas las Cuentas"
    where_acc = ""
    loss_limit_usd = 0.0
    pct_perdida_acc = 1.5
    params: Dict[str, Any] = {"dt_end": dt_end_inclusive}
    if idCuenta and int(idCuenta) > 0:
        where_acc = "AND t.idCuenta = :idc"
        params["idc"] = int(idCuenta)
        arow = db.execute(
            text("SELECT Nombre, COALESCE(Capital, 0), COALESCE(porcentajePerdida, 1.5) FROM cuenta WHERE idCuenta = :idc LIMIT 1"),
            {"idc": int(idCuenta)},
        ).fetchone()
        if arow:
            if arow[0]:
                account_name = str(arow[0])
            free_c = float(arow[1] or 0.0)
            pct_perdida_acc = float(arow[2] or 1.5)
            mrg_open = float(
                db.execute(
                    text("SELECT COALESCE(SUM(COALESCE(margin_used, 0)), 0) FROM trades WHERE idCuenta = :idc AND status = 'OPEN'"),
                    {"idc": int(idCuenta)},
                ).scalar() or 0.0
            )
            base_c = free_c + mrg_open
            if base_c > 0 and pct_perdida_acc > 0:
                loss_limit_usd = round(base_c * (pct_perdida_acc / 100.0), 2)

    tf_filter = "AND LOWER(TRIM(COALESCE(t.intervalo, ''))) NOT IN ('1m', '1min', '2m', '2min', '3m', '3min', '5m', '5min')"

    if mode_norm == "ponderado":
        end_days_sun = (dt_end.weekday() + 1) % 7
        w0_start = (dt_end - timedelta(days=end_days_sun)).replace(hour=0, minute=0, second=0, microsecond=0)
        w1_start = w0_start - timedelta(days=7)
        w2_start = w0_start - timedelta(days=14)
        s_date = w2_start.strftime("%Y-%m-%d")
        params.update({"w0": w0_start, "w1": w1_start, "w2": w2_start})
        sql = text(f"""
            SELECT
                UPPER(TRIM(COALESCE(t.symbol, ''))) AS sym,
                UPPER(TRIM(COALESCE(t.strategy, ''))) AS strat,
                COUNT(*) AS ops,
                SUM(CASE WHEN COALESCE(t.pnl, 0) > 0 THEN 1 ELSE 0 END) AS wins,
                ROUND(SUM(CASE WHEN t.closeTime >= :w0 THEN COALESCE(t.pnl, 0) ELSE 0 END), 2) AS p0,
                ROUND(SUM(CASE WHEN t.closeTime >= :w1 AND t.closeTime < :w0 THEN COALESCE(t.pnl, 0) ELSE 0 END), 2) AS p1,
                ROUND(SUM(CASE WHEN t.closeTime >= :w2 AND t.closeTime < :w1 THEN COALESCE(t.pnl, 0) ELSE 0 END), 2) AS p2,
                ROUND(SUM(CASE WHEN COALESCE(t.pnl, 0) > 0 THEN t.pnl ELSE 0 END), 2) AS g_win,
                ROUND(SUM(CASE WHEN COALESCE(t.pnl, 0) < 0 THEN ABS(t.pnl) ELSE 0 END), 2) AS g_loss
            FROM trades t
            WHERE t.status = 'CLOSED'
              AND t.closeTime >= :w2
              AND t.closeTime <= :dt_end
              AND COALESCE(t.symbol, '') != ''
              AND UPPER(TRIM(COALESCE(t.strategy, ''))) NOT IN ('DEPÓSITO', 'DEPOSITO', 'RETIRO', 'CONCILIACION', 'COBERTURA', 'COBERTURA INICIAL')
              {tf_filter}
              {where_acc}
            GROUP BY UPPER(TRIM(COALESCE(t.symbol, ''))), UPPER(TRIM(COALESCE(t.strategy, '')))
        """)
    else:
        params["dt_start"] = dt_start
        sql = text(f"""
            SELECT
                UPPER(TRIM(COALESCE(t.symbol, ''))) AS sym,
                UPPER(TRIM(COALESCE(t.strategy, ''))) AS strat,
                COUNT(*) AS ops,
                SUM(CASE WHEN COALESCE(t.pnl, 0) > 0 THEN 1 ELSE 0 END) AS wins,
                ROUND(SUM(COALESCE(t.pnl, 0)), 2) AS total_pnl,
                ROUND(SUM(CASE WHEN COALESCE(t.pnl, 0) > 0 THEN t.pnl ELSE 0 END), 2) AS g_win,
                ROUND(SUM(CASE WHEN COALESCE(t.pnl, 0) < 0 THEN ABS(t.pnl) ELSE 0 END), 2) AS g_loss
            FROM trades t
            WHERE t.status = 'CLOSED'
              AND t.closeTime >= :dt_start
              AND t.closeTime <= :dt_end
              AND COALESCE(t.symbol, '') != ''
              AND UPPER(TRIM(COALESCE(t.strategy, ''))) NOT IN ('DEPÓSITO', 'DEPOSITO', 'RETIRO', 'CONCILIACION', 'COBERTURA', 'COBERTURA INICIAL')
              {tf_filter}
              {where_acc}
            GROUP BY UPPER(TRIM(COALESCE(t.symbol, ''))), UPPER(TRIM(COALESCE(t.strategy, '')))
        """)

    db_rows = db.execute(sql, params).fetchall()

    strat_alias = {
        "RATIOS": "RATIO",
        "RATIO": "RATIO",
        "CART": "RIDER",
        "RIDER": "RIDER",
        "SILVERBULLET": "SILVERBULLET",
        "SILVER BULLET": "SILVERBULLET",
        "QTREND": "QTREND",
        "ICHIMOKU": "ICHIMOKU",
        "VWAP": "VWAP",
        "PATRON4H": "PATRON4H",
        "SWING4H": "SWING4H",
        "PENDULUM": "PENDULUM",
        "SNIPER": "SNIPER",
        "SPEEDBOT": "SPEEDBOT",
        "SWEEP": "SWEEP",
        "FIBONACCI": "FIBONACCI",
        "BREAKOUT": "BREAKOUT",
    }

    matrix: Dict[str, Dict[str, Dict[str, Any]]] = {}
    strat_totals: Dict[str, Dict[str, Any]] = {
        st: {"pnl": 0.0, "ops": 0, "wins": 0, "grossWin": 0.0, "grossLoss": 0.0} for st in PERF_MATRIX_STRATEGIES
    }

    for r in db_rows:
        sym = str(r[0] or "").strip()
        raw_st = str(r[1] or "").strip().upper()
        st = strat_alias.get(raw_st)
        if not sym or st not in strat_totals:
            continue
        ops = int(r[2] or 0)
        wins = int(r[3] or 0)
        if mode_norm == "ponderado":
            p0 = float(r[4] or 0.0)
            p1 = float(r[5] or 0.0)
            p2 = float(r[6] or 0.0)
            g_win = float(r[7] or 0.0)
            g_loss = float(r[8] or 0.0)
            pnl = round(0.50 * p0 + 0.30 * p1 + 0.20 * p2, 2)
        else:
            p0 = p1 = p2 = 0.0
            pnl = float(r[4] or 0.0)
            g_win = float(r[5] or 0.0)
            g_loss = float(r[6] or 0.0)
        sym_cells = matrix.setdefault(sym, {})
        cell = sym_cells.setdefault(st, {"pnl": 0.0, "ops": 0, "wins": 0, "grossWin": 0.0, "grossLoss": 0.0, "w0": 0.0, "w1": 0.0, "w2": 0.0})
        cell["pnl"] = round(cell["pnl"] + pnl, 2)
        cell["ops"] += ops
        cell["wins"] += wins
        cell["grossWin"] = round(cell["grossWin"] + g_win, 2)
        cell["grossLoss"] = round(cell["grossLoss"] + g_loss, 2)
        if mode_norm == "ponderado":
            cell["w0"] = round(cell["w0"] + p0, 2)
            cell["w1"] = round(cell["w1"] + p1, 2)
            cell["w2"] = round(cell["w2"] + p2, 2)
        strat_totals[st]["pnl"] = round(strat_totals[st]["pnl"] + pnl, 2)
        strat_totals[st]["ops"] += ops
        strat_totals[st]["wins"] += wins
        strat_totals[st]["grossWin"] = round(strat_totals[st]["grossWin"] + g_win, 2)
        strat_totals[st]["grossLoss"] = round(strat_totals[st]["grossLoss"] + g_loss, 2)

    rows_out = []
    grand_pnl = 0.0
    grand_ops = 0
    grand_wins = 0
    grand_gw = 0.0
    grand_gl = 0.0
    for sym, cells in matrix.items():
        # Evaluar reglas de desactivación automática por celda (excluyendo RATIO para reglas no-ratio)
        for st_k, c in cells.items():
            c_ops = int(c["ops"])
            c_wins = int(c["wins"])
            c_losses = max(0, c_ops - c_wins)
            c_pnl = float(c["pnl"])
            c_wr = round((c_wins / c_ops) * 100.0, 1) if c_ops > 0 else 0.0
            c_gw = float(c.get("grossWin") or 0.0)
            c_gl = float(c.get("grossLoss") or 0.0)
            c_pf = round(c_gw / c_gl, 2) if c_gl > 0 else (99.0 if c_gw > 0 else 0.0)
            reasons = []
            if c_pnl < -0.004:
                # 1) Matriz base: PnL <= -$50 o >=5 ops con PnL <= -$20
                if c_pnl <= -50.0:
                    reasons.append("Pérdida <= -$50")
                elif c_ops >= 5 and c_pnl <= -20.0:
                    reasons.append(f"Sangrado repetitivo ({c_ops} ops, <= -$20)")
                if st_k != "RATIO":
                    # 2) Límite % pérdida de la cuenta (columna $ rojo intenso)
                    if loss_limit_usd > 0.0 and c_pnl <= -loss_limit_usd:
                        reasons.append(f"Excede {pct_perdida_acc:g}% capital (-${loss_limit_usd:,.2f})")
                    # 3) Sangrado severo: >=10 ops con WR<=25% o >=5 perdidas con 0% WR
                    if c_ops >= 10 and c_wr <= 25.0:
                        reasons.append(f"Muestra alta WR bajo ({c_ops} ops, WR {c_wr:.0f}%)")
                    if c_losses >= 5 and c_wins == 0:
                        reasons.append(f"0% WR ({c_losses} perdidas sin ganar)")
                    # 4) Regla 5: >=5 ops perdiendo con PF < 1.0 y WR bajo equilibrio (<40% aprox)
                    if c_ops >= 5 and c_pf < 1.0 and c_wr < 40.0:
                        reasons.append(f"Bajo equilibrio (PF {c_pf:.2f}, WR {c_wr:.0f}%)")
            c["losses"] = c_losses
            c["pf"] = c_pf
            c["wrUsd"] = round((c_gw / (c_gw + c_gl)) * 100.0, 1) if (c_gw + c_gl) > 0 else 0.0
            c["redAlert"] = len(reasons) > 0
            c["redReasons"] = reasons

        row_pnl = round(sum(c["pnl"] for c in cells.values()), 2)
        row_ops = sum(c["ops"] for c in cells.values())
        row_wins = sum(c["wins"] for c in cells.values())
        row_gw = round(sum(float(c.get("grossWin") or 0.0) for c in cells.values()), 2)
        row_gl = round(sum(float(c.get("grossLoss") or 0.0) for c in cells.values()), 2)
        row_wr_usd = round((row_gw / (row_gw + row_gl)) * 100.0, 1) if (row_gw + row_gl) > 0 else 0.0
        grand_pnl = round(grand_pnl + row_pnl, 2)
        grand_ops += row_ops
        grand_wins += row_wins
        grand_gw = round(grand_gw + row_gw, 2)
        grand_gl = round(grand_gl + row_gl, 2)
        rows_out.append({
            "symbol": sym,
            "cells": cells,
            "totalPnl": row_pnl,
            "totalOps": row_ops,
            "totalWrUsd": row_wr_usd,
            "totalWins": row_wins,
        })

    rows_out.sort(key=lambda x: (-x["totalPnl"], x["symbol"]))

    for st_obj in strat_totals.values():
        _sgw = float(st_obj.get("grossWin") or 0.0)
        _sgl = float(st_obj.get("grossLoss") or 0.0)
        st_obj["wrUsd"] = round((_sgw / (_sgw + _sgl)) * 100.0, 1) if (_sgw + _sgl) > 0 else 0.0
    grand_wr_usd = round((grand_gw / (grand_gw + grand_gl)) * 100.0, 1) if (grand_gw + grand_gl) > 0 else 0.0

    return {
        "status": "success",
        "idCuenta": idCuenta,
        "accountName": account_name,
        "lossLimitUsd": loss_limit_usd,
        "porcentajePerdida": pct_perdida_acc,
        "mode": mode_norm,
        "weightsLabel": "50% S0 · 30% S-1 · 20% S-2 (sin ≤5m)" if mode_norm == "ponderado" else "Acumulado (sin ≤5m)",
        "startDate": s_date,
        "endDate": e_date,
        "strategies": PERF_MATRIX_STRATEGIES,
        "rows": rows_out,
        "strategyTotals": strat_totals,
        "grandTotalPnl": grand_pnl,
        "grandTotalOps": grand_ops,
        "grandTotalWins": grand_wins,
        "grandWrUsd": grand_wr_usd,
    }


# =============================================================================
# VISTA POR EMISORA (TODAS LAS ESTRATEGIAS EN UN SOLO PANEL + GRÁFICA UNIFICADA)
# =============================================================================
@router.get("/emisora/symbols")
def getEmisoraDashboardSymbols(
    idCuenta: Optional[int] = None,
    startDate: Optional[str] = None,
    endDate: Optional[str] = None,
    db: Session = Depends(get_db),
):
    """Lista las emisoras de la cuenta con conteo de posiciones abiertas y PnL cerrado del periodo."""
    try:
        from datetime import datetime, timedelta
        now = datetime.now()
        days_since_sun = (now.weekday() + 1) % 7
        def_start = (now - timedelta(days=days_since_sun)).strftime("%Y-%m-%d")
        def_end = now.strftime("%Y-%m-%d")
        s_str = (startDate or "").strip() or def_start
        e_str = (endDate or "").strip() or def_end
        dt_start = f"{s_str} 00:00:00"
        dt_end = f"{e_str} 23:59:59"

        acc_filter = "AND idCuenta = :idc" if (idCuenta and int(idCuenta) > 0) else ""
        params = {"dt_s": dt_start, "dt_e": dt_end}
        if idCuenta and int(idCuenta) > 0:
            params["idc"] = int(idCuenta)

        sym_map: Dict[str, Dict[str, Any]] = {}

        # 0. Capital actual de la cuenta
        account_capital = 0.0
        if idCuenta and int(idCuenta) > 0:
            r_cap = db.execute(text("SELECT COALESCE(Capital, 0) FROM cuenta WHERE idCuenta = :idc LIMIT 1"), {"idc": int(idCuenta)}).fetchone()
            if r_cap and r_cap[0] is not None:
                account_capital = round(float(r_cap[0]), 2)

        # 1. Posiciones abiertas actuales por emisora (con PnL flotante real en vivo)
        open_rows = db.execute(text(f"""
            SELECT symbol, strategy, direction, entryPrice, size
            FROM trades
            WHERE status = 'OPEN'
              AND UPPER(COALESCE(strategy, '')) NOT IN ('DEPÓSITO', 'RETIRO', 'DEPOSITO', 'CONCILIACION')
              AND UPPER(TRIM(COALESCE(symbol, ''))) != 'CASH'
              {acc_filter}
        """), params).fetchall()
        px_cache: Dict[str, float] = {}
        pip_cache: Dict[str, float] = {}
        total_open_pnl = 0.0
        open_pnl_by_bucket = {"ratio": 0.0, "conservador": 0.0, "media": 0.0, "agresiva": 0.0}
        for sym, st, d_raw, ep_raw, sz_raw in open_rows:
            su = str(sym or "").strip()
            if not su:
                continue
            clean_s = su.replace("/", "").replace("_", "").upper()
            if clean_s not in px_cache:
                rc = db.execute(text("SELECT close FROM candles WHERE UPPER(REPLACE(symbol, '/', '')) = :s AND timeframe = '1min' ORDER BY timestamp DESC LIMIT 1"), {"s": clean_s}).fetchone()
                px_cache[clean_s] = float(rc[0]) if (rc and rc[0]) else float(ep_raw or 0.0)
            if clean_s not in pip_cache:
                rp = db.execute(text("SELECT COALESCE(pip, 0.0001) FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = :s LIMIT 1"), {"s": clean_s}).fetchone()
                pip_cache[clean_s] = float(rp[0]) if (rp and rp[0] and float(rp[0]) > 0) else 0.0001
            cur_p = px_cache[clean_s] or float(ep_raw or 0.0)
            lp, _, _, _ = calculate_unrealized_pnl(
                symbol=su, direction=str(d_raw or "LARGO"),
                entry_price=float(ep_raw or 0.0), current_price=cur_p,
                size=float(sz_raw or 0.0), pip_size=pip_cache[clean_s]
            )
            lp_r = round(float(lp or 0.0), 2)
            total_open_pnl = round(total_open_pnl + lp_r, 2)
            _st_b = str(st or "").strip().upper()
            if "RATIO" in _st_b or "COBERTURA" in _st_b:
                open_pnl_by_bucket["ratio"] = round(open_pnl_by_bucket["ratio"] + lp_r, 2)
            elif any(k in _st_b for k in ("SNIPER", "BREAKOUT", "SPEEDBOT", "SWEEP")):
                open_pnl_by_bucket["agresiva"] = round(open_pnl_by_bucket["agresiva"] + lp_r, 2)
            elif any(k in _st_b for k in ("RIDER", "CART", "SILVER", "QTREND", "ICHIMOKU", "VWAP", "PATRON", "SWING", "PENDULUM")):
                open_pnl_by_bucket["media"] = round(open_pnl_by_bucket["media"] + lp_r, 2)
            else:
                open_pnl_by_bucket["conservador"] = round(open_pnl_by_bucket["conservador"] + lp_r, 2)
            item = sym_map.setdefault(su, {"symbol": su, "openCount": 0, "openPnl": 0.0, "openStrategies": [], "closedCount": 0, "closedWins": 0, "closedPnl": 0.0, "configuredCount": 0})
            item["openCount"] += 1
            item["openPnl"] = round(float(item.get("openPnl", 0.0)) + lp_r, 2)
            st_u = str(st or "").strip().upper()
            if st_u == "CART":
                st_u = "RIDER"
            if st_u and st_u not in item["openStrategies"]:
                item["openStrategies"].append(st_u)

        # 2. Operaciones cerradas en el periodo [startDate, endDate]
        closed_rows = db.execute(text(f"""
            SELECT symbol, COUNT(*) AS ops,
                   SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END) AS wins,
                   ROUND(SUM(COALESCE(pnl, 0)), 2) AS net_pnl,
                   ROUND(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN pnl ELSE 0 END), 2) AS g_win,
                   ROUND(SUM(CASE WHEN COALESCE(pnl, 0) < 0 THEN ABS(pnl) ELSE 0 END), 2) AS g_loss
            FROM trades
            WHERE status = 'CLOSED'
              AND closeTime >= :dt_s AND closeTime <= :dt_e
              AND UPPER(COALESCE(strategy, '')) NOT IN ('DEPÓSITO', 'RETIRO', 'DEPOSITO', 'CONCILIACION')
              AND UPPER(TRIM(COALESCE(symbol, ''))) != 'CASH'
              {acc_filter}
            GROUP BY symbol
        """), params).fetchall()
        for sym, ops, wins, net_pnl, g_win, g_loss in closed_rows:
            su = str(sym or "").strip()
            if not su:
                continue
            item = sym_map.setdefault(su, {"symbol": su, "openCount": 0, "openPnl": 0.0, "openStrategies": [], "closedCount": 0, "closedWins": 0, "closedPnl": 0.0, "closedGrossWin": 0.0, "closedGrossLoss": 0.0, "configuredCount": 0})
            item["closedCount"] += int(ops or 0)
            item["closedWins"] += int(wins or 0)
            item["closedPnl"] = round(item["closedPnl"] + float(net_pnl or 0.0), 2)
            item["closedGrossWin"] = round(float(item.get("closedGrossWin", 0.0)) + float(g_win or 0.0), 2)
            item["closedGrossLoss"] = round(float(item.get("closedGrossLoss", 0.0)) + float(g_loss or 0.0), 2)

        # 3. Emisoras configuradas en la cuenta (para que también aparezcan si aún no han cerrado hoy)
        if idCuenta and int(idCuenta) > 0:
            cfg_tables = (
                "userCART", "userSNIPER", "userBREAKOUT", "userSILVERBULLET",
                "userQTREND", "userICHIMOKU", "userVWAP", "userPATRON4H", "userSPEEDBOT", "userSWING4H", "userPENDULUM", "userSWEEP", "userFIBONACCI"
            )
            for tbl in cfg_tables:
                try:
                    c_rows = db.execute(
                        text(f"SELECT DISTINCT symbol FROM `{tbl}` WHERE idCuenta = :idc AND COALESCE(borrado, 0) = 0"),
                        {"idc": int(idCuenta)},
                    ).fetchall()
                    for (sym,) in c_rows:
                        su = str(sym or "").strip()
                        if not su:
                            continue
                        item = sym_map.setdefault(su, {"symbol": su, "openCount": 0, "openPnl": 0.0, "openStrategies": [], "closedCount": 0, "closedWins": 0, "closedPnl": 0.0, "configuredCount": 0})
                        item["configuredCount"] += 1
                except Exception:
                    pass

        for v in sym_map.values():
            gw_v = float(v.get("closedGrossWin") or 0.0)
            gl_v = float(v.get("closedGrossLoss") or 0.0)
            v["closedWrUsd"] = round((gw_v / (gw_v + gl_v)) * 100.0, 1) if (gw_v + gl_v) > 0 else None
        items = sorted(
            [
                v for v in sym_map.values()
                if str(v.get("symbol", "")).strip().upper() != "CASH"
                and (int(v.get("closedCount", 0) or 0) > 0 or int(v.get("openCount", 0) or 0) > 0)
            ],
            key=lambda x: (-float(x["closedPnl"]), -float(x.get("openPnl", 0.0)), str(x["symbol"]).upper()),
        )
        return {
            "status": "success",
            "startDate": s_str,
            "endDate": e_str,
            "accountCapital": account_capital,
            "totalOpenPnl": total_open_pnl,
            "openPnlByBucket": open_pnl_by_bucket,
            "count": len(items),
            "symbols": items,
        }
    except Exception as e:
        logger.error(f"Error en /emisora/symbols: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/emisora/overview")
@router.get("/emisora/overview/{symbol:path}")
def getEmisoraDashboardOverview(
    symbol: str = "",
    idCuenta: Optional[int] = None,
    startDate: Optional[str] = None,
    endDate: Optional[str] = None,
    timeframe: str = "auto",
    db: Session = Depends(get_db),
):
    """
    Devuelve la vista consolidada de una emisora para una cuenta y periodo:
      - history: velas OHLCV exactas del periodo [startDate, endDate]
      - openTrades: todas las posiciones OPEN de esa emisora en todas las estrategias (con tpPnlUsd, slPnlUsd, pnl en vivo)
      - closedTrades: todas las posiciones CLOSED de esa emisora en el periodo (con estrategia, entrada, salida, PnL)
      - strategySummary: resumen de cerradas por estrategia en el periodo
    """
    try:
        from datetime import datetime, timedelta
        import pytz

        sym = unquote(unquote(str(symbol or ""))).strip()
        if not sym:
            raise HTTPException(status_code=400, detail="symbol es obligatorio")

        now = datetime.now()
        days_since_sun = (now.weekday() + 1) % 7
        def_start = (now - timedelta(days=days_since_sun)).strftime("%Y-%m-%d")
        def_end = now.strftime("%Y-%m-%d")
        s_str = (startDate or "").strip() or def_start
        e_str = (endDate or "").strip() or def_end

        dt_s_obj = datetime.strptime(s_str, "%Y-%m-%d")
        dt_e_obj = datetime.strptime(e_str, "%Y-%m-%d")
        if dt_e_obj < dt_s_obj:
            dt_s_obj, dt_e_obj = dt_e_obj, dt_s_obj
            s_str, e_str = dt_s_obj.strftime("%Y-%m-%d"), dt_e_obj.strftime("%Y-%m-%d")
        span_days = max(1, (dt_e_obj - dt_s_obj).days + 1)

        tf_req = str(timeframe or "auto").strip().lower()
        if tf_req == "auto":
            if span_days <= 2:
                eff_tf = "15min"
            elif span_days <= 9:
                eff_tf = "15min"
            elif span_days <= 18:
                eff_tf = "30min"
            else:
                eff_tf = "1h"
        else:
            eff_tf = tf_req if tf_req in ("5min", "15min", "30min", "1h", "4h", "1d") else "15min"

        dt_start_sql = f"{s_str} 00:00:00"
        dt_end_sql = f"{e_str} 23:59:59"

        # 1. Velas OHLCV del periodo exacto [startDate, endDate]
        candle_rows = db.execute(text("""
            SELECT timestamp, open, high, low, close, COALESCE(volume, 0) AS volume
            FROM candles
            WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
              AND timeframe = :tf
              AND timestamp >= :dt_s AND timestamp <= :dt_e
            ORDER BY timestamp ASC
        """), {"sym": sym, "tf": eff_tf, "dt_s": dt_start_sql, "dt_e": dt_end_sql}).fetchall()

        # Fallback a 15min si la temporalidad elegida no tiene velas en ese rango
        if len(candle_rows) < 5 and eff_tf != "15min":
            candle_rows = db.execute(text("""
                SELECT timestamp, open, high, low, close, COALESCE(volume, 0) AS volume
                FROM candles
                WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                  AND timeframe = '15min'
                  AND timestamp >= :dt_s AND timestamp <= :dt_e
                ORDER BY timestamp ASC
            """), {"sym": sym, "dt_s": dt_start_sql, "dt_e": dt_end_sql}).fetchall()
            if candle_rows:
                eff_tf = "15min"

        # Fallback para fines de semana / festivos / inicio de semana sin velas nuevas en [dt_s, dt_e]:
        # devolver las últimas 120 velas disponibles <= dt_e para que siempre dibuje el precio y cajones TP/SL.
        if not candle_rows:
            recent_rows = db.execute(text("""
                SELECT timestamp, open, high, low, close, COALESCE(volume, 0) AS volume
                FROM candles
                WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                  AND timeframe = :tf
                  AND timestamp <= :dt_e
                ORDER BY timestamp DESC
                LIMIT 120
            """), {"sym": sym, "tf": eff_tf, "dt_e": dt_end_sql}).fetchall()
            if not recent_rows and eff_tf != "15min":
                recent_rows = db.execute(text("""
                    SELECT timestamp, open, high, low, close, COALESCE(volume, 0) AS volume
                    FROM candles
                    WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                      AND timeframe = '15min'
                      AND timestamp <= :dt_e
                    ORDER BY timestamp DESC
                    LIMIT 120
                """), {"sym": sym, "dt_e": dt_end_sql}).fetchall()
                if recent_rows:
                    eff_tf = "15min"
            if recent_rows:
                candle_rows = list(reversed(recent_rows))

        # Prepend 2 velas inmediatamente anteriores al inicio del periodo (evitando saltos de fin de semana)
        if candle_rows:
            first_ts = candle_rows[0][0]
            tf_mins = {"5min": 5, "15min": 15, "30min": 30, "1h": 60, "4h": 240, "1d": 1440}.get(eff_tf, 15)
            max_gap = timedelta(minutes=max(120, tf_mins * 6))
            prev_rows = db.execute(text("""
                SELECT timestamp, open, high, low, close, COALESCE(volume, 0) AS volume
                FROM candles
                WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                  AND timeframe = :tf
                  AND timestamp < :first_ts
                ORDER BY timestamp DESC
                LIMIT 2
            """), {"sym": sym, "tf": eff_tf, "first_ts": first_ts}).fetchall()
            kept_prev = []
            ref_ts = first_ts
            for pr in prev_rows:
                pr_ts = pr[0]
                if hasattr(ref_ts, "year") and hasattr(pr_ts, "year"):
                    if (ref_ts - pr_ts) <= max_gap:
                        kept_prev.append(pr)
                        ref_ts = pr_ts
                    else:
                        break
            if kept_prev:
                candle_rows = list(reversed(kept_prev)) + list(candle_rows)

        tz_cst = pytz.timezone("America/Mexico_City")
        history = []
        for ts_v, op_v, hi_v, lo_v, cl_v, vol_v in candle_rows:
            if cl_v is None:
                continue
            if hasattr(ts_v, "tzinfo"):
                dt_loc = tz_cst.localize(ts_v) if ts_v.tzinfo is None else ts_v.astimezone(tz_cst)
                t_ms = int(dt_loc.timestamp() * 1000)
                dt_txt = dt_loc.strftime("%Y-%m-%d %H:%M")
            else:
                dt_txt = str(ts_v)
                t_ms = 0
            history.append({
                "datetime": dt_txt,
                "timeMs": t_ms,
                "open": float(op_v or cl_v),
                "high": float(hi_v or cl_v),
                "low": float(lo_v or cl_v),
                "close": float(cl_v),
                "volume": float(vol_v or 0.0),
            })

        # Precio actual (última vela o última vela 1min)
        current_px = history[-1]["close"] if history else 0.0
        r_last = db.execute(text("""
            SELECT close FROM candles
            WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
              AND timeframe = '1min'
            ORDER BY timestamp DESC LIMIT 1
        """), {"sym": sym}).fetchone()
        if r_last and r_last[0]:
            current_px = float(r_last[0])

        # pip_size
        r_sym = db.execute(text("""
            SELECT COALESCE(pip, 0.0001) FROM symbols
            WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
            LIMIT 1
        """), {"sym": sym}).fetchone()
        pip_size = float(r_sym[0]) if (r_sym and r_sym[0] and float(r_sym[0]) > 0) else 0.0001

        acc_filter = "AND idCuenta = :idc" if (idCuenta and int(idCuenta) > 0) else ""
        q_params = {"sym": sym, "dt_s": dt_start_sql, "dt_e": dt_end_sql}
        if idCuenta and int(idCuenta) > 0:
            q_params["idc"] = int(idCuenta)

        # 1b. Mapa de IDs de configuración por estrategia para esta (idCuenta, symbol)
        cfg_id_map: Dict[str, Optional[int]] = {}
        if idCuenta and int(idCuenta) > 0:
            _tbl_map = {
                "RIDER": "userCART",
                "SNIPER": "userSNIPER",
                "BREAKOUT": "userBREAKOUT",
                "SILVERBULLET": "userSILVERBULLET",
                "QTREND": "userQTREND",
                "ICHIMOKU": "userICHIMOKU",
                "VWAP": "userVWAP",
                "PATRON4H": "userPATRON4H",
                "SPEEDBOT": "userSPEEDBOT",
                "SWING4H": "userSWING4H",
                "PENDULUM": "userPENDULUM",
                "SWEEP": "userSWEEP",
                "FIBONACCI": "userFIBONACCI",
            }
            for _st_k, _tbl in _tbl_map.items():
                try:
                    _rid = db.execute(text(f"""
                        SELECT id FROM `{_tbl}`
                        WHERE idCuenta = :idc
                          AND UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                        ORDER BY COALESCE(borrado, 0) ASC, operar DESC, id DESC
                        LIMIT 1
                    """), {"idc": int(idCuenta), "sym": sym}).scalar()
                    if _rid is not None:
                        cfg_id_map[_st_k] = int(_rid)
                except Exception:
                    pass
        ratio_setup_id_map: Dict[str, int] = {}
        if idCuenta and int(idCuenta) > 0:
            try:
                _r_rows = db.execute(text("""
                    SELECT id, numerador, denominador FROM user_ratios
                    WHERE idCuenta = :idc
                      AND (UPPER(REPLACE(numerador, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
                           OR UPPER(REPLACE(denominador, '/', '')) = UPPER(REPLACE(:sym, '/', '')))
                    ORDER BY COALESCE(borrado, 0) ASC, operar DESC, id ASC
                """), {"idc": int(idCuenta), "sym": sym}).fetchall()
                for _rid_r, _num_r, _den_r in _r_rows:
                    _k1 = f"{str(_num_r or '').strip().upper()}-{str(_den_r or '').strip().upper()}"
                    _k2 = f"{str(_den_r or '').strip().upper()}-{str(_num_r or '').strip().upper()}"
                    ratio_setup_id_map[_k1] = int(_rid_r)
                    ratio_setup_id_map.setdefault(_k2, int(_rid_r))
                    cfg_id_map.setdefault("RATIO", int(_rid_r))
            except Exception:
                pass

        def _resolve_cfg_id(st_key: str, setup_raw: Any = None) -> Optional[int]:
            if st_key == "RATIO" and setup_raw:
                _sn = "-".join(p.strip().upper() for p in str(setup_raw).split("-") if p.strip())
                if _sn in ratio_setup_id_map:
                    return ratio_setup_id_map[_sn]
            return cfg_id_map.get(st_key)

        # 2. Posiciones OPEN de esta emisora en todas las estrategias
        open_db = db.execute(text(f"""
            SELECT idTrade, idCuenta, strategy, setup, symbol, direction, intervalo, size, entryPrice,
                   stopLoss, takeProfit, isBreakEven, margin_used, ticketId, openTime, candleTime
            FROM trades
            WHERE status = 'OPEN'
              AND UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
              AND UPPER(COALESCE(strategy, '')) NOT IN ('DEPÓSITO', 'RETIRO', 'DEPOSITO')
              {acc_filter}
            ORDER BY openTime ASC
        """), q_params).mappings().all()

        open_trades = []
        for r in open_db:
            st_u = str(r["strategy"] or "").strip().upper()
            if st_u == "CART":
                st_u = "RIDER"
            elif st_u in ("RATIOS", "COBERTURA", "COBERTURA INICIAL"):
                st_u = "RATIO"
            d_str = str(r["direction"] or "LARGO").upper()
            is_long = ("LARG" in d_str or "BUY" in d_str or "COMP" in d_str)
            ep = float(r["entryPrice"] or 0.0)
            sz = float(r["size"] or 0.0)
            sl = float(r["stopLoss"]) if r["stopLoss"] is not None else None
            tp = float(r["takeProfit"]) if r["takeProfit"] is not None else None
            eval_px = current_px if current_px > 0 else ep
            live_pnl, live_pips, _, _ = calculate_unrealized_pnl(
                symbol=sym, direction=d_str, entry_price=ep, current_price=eval_px, size=sz, pip_size=pip_size
            )
            tp_usd = _calc_target_pnl_usd(sym, d_str, ep, tp, sz, pip_size)
            sl_usd = _calc_target_pnl_usd(sym, d_str, ep, sl, sz, pip_size)
            prog = 0.0
            if ep > 0:
                diff = (eval_px - ep) if is_long else (ep - eval_px)
                if diff >= 0 and tp is not None and abs(tp - ep) > 1e-9:
                    prog = round(min(150.0, (diff / abs(tp - ep)) * 100.0), 1)
                elif diff < 0 and sl is not None and abs(ep - sl) > 1e-9:
                    prog = round(max(-150.0, (diff / abs(ep - sl)) * 100.0), 1)
            dt_o = r["openTime"] or r["candleTime"]
            open_ms = 0
            open_txt = ""
            if dt_o is not None and hasattr(dt_o, "tzinfo"):
                dt_ol = tz_cst.localize(dt_o) if dt_o.tzinfo is None else dt_o.astimezone(tz_cst)
                open_ms = int(dt_ol.timestamp() * 1000)
                open_txt = dt_ol.strftime("%Y-%m-%d %H:%M")
            elif dt_o:
                open_txt = str(dt_o)

            open_trades.append({
                "idTrade": int(r["idTrade"]),
                "strategy": st_u,
                "strategyConfigId": _resolve_cfg_id(st_u, r.get("setup")),
                "timeframe": str(r.get("intervalo") or "").strip(),
                "symbol": sym,
                "direction": "LARGO" if is_long else "CORTO",
                "isLong": is_long,
                "size": sz,
                "entryPrice": ep,
                "currentPrice": round(eval_px, 5),
                "stopLoss": sl,
                "takeProfit": tp,
                "isBreakEven": bool(r.get("isBreakEven", 0)),
                "margin": round(float(r.get("margin_used") or 0.0), 2),
                "pnl": round(float(live_pnl), 2),
                "pips": round(float(live_pips), 1),
                "tpPnlUsd": tp_usd,
                "slPnlUsd": sl_usd,
                "progressPct": prog,
                "ticketId": str(r.get("ticketId") or r["idTrade"]),
                "openTime": open_txt,
                "openTimeMs": open_ms,
            })

        open_trades.sort(key=lambda x: (-float(x["pnl"]), str(x["strategy"]).upper(), str(x["symbol"]).upper()))

        # 3. Operaciones CLOSED de esta emisora en el periodo [startDate, endDate]
        closed_db = db.execute(text(f"""
            SELECT idTrade, strategy, setup, symbol, direction, size, entryPrice, exitPrice,
                   COALESCE(pnl, 0) AS pnl, ticketId, openTime, closeTime
            FROM trades
            WHERE status = 'CLOSED'
              AND UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', ''))
              AND closeTime >= :dt_s AND closeTime <= :dt_e
              AND UPPER(COALESCE(strategy, '')) NOT IN ('DEPÓSITO', 'RETIRO', 'DEPOSITO')
              {acc_filter}
            ORDER BY closeTime ASC
        """), q_params).mappings().all()

        closed_trades = []
        strat_sum: Dict[str, Dict[str, Any]] = {}
        for r in closed_db:
            st_u = str(r["strategy"] or "").strip().upper()
            if st_u == "CART":
                st_u = "RIDER"
            elif st_u in ("RATIOS", "COBERTURA", "COBERTURA INICIAL"):
                st_u = "RATIO"
            d_str = str(r["direction"] or "LARGO").upper()
            is_long = ("LARG" in d_str or "BUY" in d_str or "COMP" in d_str)
            pnl_v = round(float(r["pnl"] or 0.0), 2)
            ep = float(r["entryPrice"] or 0.0)
            xp = float(r["exitPrice"]) if r["exitPrice"] is not None else ep
            dt_o, dt_c = r["openTime"], r["closeTime"]
            o_ms, o_txt, c_ms, c_txt = 0, "", 0, ""
            if dt_o is not None and hasattr(dt_o, "tzinfo"):
                d_ol = tz_cst.localize(dt_o) if dt_o.tzinfo is None else dt_o.astimezone(tz_cst)
                o_ms = int(d_ol.timestamp() * 1000)
                o_txt = d_ol.strftime("%Y-%m-%d %H:%M")
            if dt_c is not None and hasattr(dt_c, "tzinfo"):
                d_cl = tz_cst.localize(dt_c) if dt_c.tzinfo is None else dt_c.astimezone(tz_cst)
                c_ms = int(d_cl.timestamp() * 1000)
                c_txt = d_cl.strftime("%Y-%m-%d %H:%M")
            closed_trades.append({
                "idTrade": int(r["idTrade"]),
                "ticketId": str(r.get("ticketId") or r["idTrade"]),
                "strategy": st_u,
                "direction": "LARGO" if is_long else "CORTO",
                "isLong": is_long,
                "size": float(r["size"] or 0.0),
                "entryPrice": ep,
                "exitPrice": xp,
                "pnl": pnl_v,
                "isWin": pnl_v >= 0.0,
                "openTime": o_txt,
                "openTimeMs": o_ms,
                "closeTime": c_txt,
                "closeTimeMs": c_ms,
            })
            _c_id = _resolve_cfg_id(st_u, r.get("setup"))
            _ss_key = f"{st_u}:{_c_id}" if (st_u == "RATIO" and _c_id) else st_u
            ss = strat_sum.setdefault(_ss_key, {"strategy": st_u, "strategyConfigId": _c_id, "ops": 0, "wins": 0, "grossWin": 0.0, "grossLoss": 0.0, "pnl": 0.0})
            ss["ops"] += 1
            if pnl_v > 0:
                ss["wins"] += 1
                ss["grossWin"] = round(ss["grossWin"] + pnl_v, 2)
            elif pnl_v < 0:
                ss["grossLoss"] = round(ss["grossLoss"] + abs(pnl_v), 2)
            ss["pnl"] = round(ss["pnl"] + pnl_v, 2)

        summary_list = []
        for ss in sorted(strat_sum.values(), key=lambda x: (-float(x["pnl"]), str(x["strategy"]).upper())):
            gw_s, gl_s = float(ss["grossWin"]), float(ss["grossLoss"])
            ss["wrCount"] = round((ss["wins"] / ss["ops"]) * 100.0, 1) if ss["ops"] > 0 else 0.0
            ss["wr"] = round((gw_s / (gw_s + gl_s)) * 100.0, 1) if (gw_s + gl_s) > 0 else 0.0
            if ss.get("strategyConfigId") is None:
                ss["strategyConfigId"] = cfg_id_map.get(ss["strategy"])
            summary_list.append(ss)

        return {
            "status": "success",
            "symbol": sym,
            "idCuenta": idCuenta,
            "startDate": s_str,
            "endDate": e_str,
            "timeframe": eff_tf,
            "currentPrice": round(current_px, 5),
            "history": history,
            "openTrades": open_trades,
            "closedTrades": closed_trades,
            "strategySummary": summary_list,
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en /emisora/overview/{symbol}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/emisora/close-trade")
def closeEmisoraOpenTrade(
    payload: Dict[str, Any] = Body(...),
    db: Session = Depends(get_db),
):
    """
    Cierra una posición OPEN individual por idTrade (cualquier estrategia, incluyendo CONCILIACION)
    desde la Vista por Emisora, despachando el cierre al bróker y actualizando BD + capital.
    """
    try:
        from backend.services.trade_executor import execute_single_asset_close

        id_trade = int(payload.get("idTrade") or 0)
        req_cuenta = payload.get("idCuenta")
        if id_trade <= 0:
            raise HTTPException(status_code=400, detail="idTrade inválido")

        row = db.execute(text("""
            SELECT * FROM trades
            WHERE idTrade = :idt AND status = 'OPEN'
            LIMIT 1
        """), {"idt": id_trade}).mappings().first()

        if not row:
            raise HTTPException(status_code=404, detail=f"Trade #{id_trade} no encontrado o ya está cerrado.")

        tr = dict(row)
        idc = int(tr["idCuenta"])
        if req_cuenta is not None and str(req_cuenta).strip() != "" and int(req_cuenta) != idc:
            raise HTTPException(status_code=403, detail=f"Trade #{id_trade} no pertenece a la cuenta #{req_cuenta}.")

        sym = str(tr.get("symbol") or "").strip()
        strat = str(tr.get("strategy") or "CONCILIACION").strip()

        # Obtener precio de salida actual (bróker en vivo -> última vela -> entryPrice)
        exit_px = 0.0
        try:
            px_live = _get_live_price_for_symbol(db, sym, idCuenta=idc)
            if px_live and float(px_live) > 0:
                exit_px = float(px_live)
        except Exception:
            pass
        if exit_px <= 0:
            crow = db.execute(text("""
                SELECT close FROM candles
                WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:s, '/', ''))
                ORDER BY timestamp DESC LIMIT 1
            """), {"s": sym}).first()
            if crow and crow[0]:
                exit_px = float(crow[0])
        if exit_px <= 0:
            exit_px = float(tr.get("entryPrice") or 0.0)

        res = execute_single_asset_close(
            dbSession=db,
            idCuenta=idc,
            tradeRow=tr,
            strategy=strat,
            exitPrice=exit_px,
            closeReason="Cierre Manual (Vista Emisora)",
        )
        if not res.get("success"):
            raise HTTPException(status_code=400, detail=str(res.get("error") or "No se pudo cerrar la posición en el bróker."))

        return {
            "status": "success",
            "idTrade": id_trade,
            "symbol": sym,
            "strategy": strat,
            "exitPrice": res.get("exitPrice", exit_px),
            "pnl": res.get("pnl", 0.0),
            "message": f"Posición #{id_trade} ({strat} {sym}) cerrada correctamente.",
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en /emisora/close-trade: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))
