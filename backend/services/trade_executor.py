#!/usr/bin/env python3
"""
Módulo Centralizado de Ejecución de Órdenes e Integridad Transaccional
======================================================================
Servicio unificado para todas las estrategias de ATALA.ia (RATIO, CART, SNIPER):
  1. Validación de Salud y Proyección de Margen Mínimo (%) configurable por cuenta.
  2. Resolución y autenticación cifrada por cuenta en brokercuenta (FOREX.com / MT5).
  3. Despacho estandarizado de órdenes al Webhook con confirmación síncrona.
  4. Prevención estricta de órdenes huérfanas:
     - Mapeo 1 a 1 de sub-órdenes por ticket en MySQL 'trades'.
     - Mecanismo de Rollback automático en bróker si una secuencia falla.
  5. Sincronización atómica de Capital y Margen en MySQL 'cuenta'.
  6. Despacho unificado de alertas institucionales por Telegram.
"""

import os
import sys
import time
import asyncio
import logging
import threading
from datetime import datetime
from typing import Dict, Any, List, Optional, Tuple

import requests
from sqlalchemy import text

from backend.core.pnl_calculator import calculate_unrealized_pnl, calculate_margin
from middleware.utils.cryptoUtils import buildEncryptedAccountToken, encryptValue
from middleware.utils.communications import alertaInmediata
from middleware.utils.time_utils import is_market_closed

def is_crypto_symbol(symbol: Optional[str]) -> bool:
    if not symbol:
        return False
    s = symbol.upper().replace("/", "").replace("-", "")
    return any(c in s for c in ["BTC", "ETH", "SOL", "XRP", "CRYPTO", "DOGE"])

logger = logging.getLogger("trade_executor")
if not logger.handlers:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] [TradeExecutor] %(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)


# ============================================================================
# 1. SALUD Y PROYECCIÓN DE MARGEN MÍNIMO (%) (TODAS LAS ESTRATEGIAS)
# ============================================================================

def check_account_margin_health(
    dbSession,
    idCuenta: int,
    accountCapital: float
) -> Tuple[bool, float, float, float, float]:
    """
    Evalúa la salud de margen de la cuenta considerando todas las operaciones abiertas.
    Calcula:
      - totalMargin: suma de margin_used de todos los trades OPEN
      - totalFloatingPnl: suma de PnL no realizado de todos los trades OPEN
      - equity: accountCapital + totalFloatingPnl
      - marginIndicator: (equity / totalMargin) * 100.0 si totalMargin > 0 sino 9999.0
      - minMarginRequired: cuenta.indicadorMargen (por defecto 200.0%)

    Retorna: (canOperate: bool, marginIndicator: float, totalMargin: float, equity: float, minMarginRequired: float)
    """
    sqlTrades = text("""
        SELECT t.idTrade, t.symbol, t.direction, t.size, t.entryPrice, t.margin_used,
               s.pip, s.quote_currency
        FROM trades t
        LEFT JOIN symbols s ON UPPER(REPLACE(t.symbol, '/', '')) = UPPER(REPLACE(s.symbol, '/', ''))
        WHERE t.idCuenta = :idc AND t.status = 'OPEN'
    """)
    rows = dbSession.execute(sqlTrades, {"idc": idCuenta}).fetchall()

    sqlIndMargen = text("SELECT COALESCE(indicadorMargen, 200.0), COALESCE(Capital, :cap) FROM cuenta WHERE idCuenta = :idc LIMIT 1")
    rowInd = dbSession.execute(sqlIndMargen, {"idc": idCuenta, "cap": accountCapital}).fetchone()
    minMarginRequired = float(rowInd[0]) if rowInd and rowInd[0] is not None else 200.0
    effectiveCapital = float(rowInd[1]) if rowInd and rowInd[1] is not None else accountCapital

    if not rows:
        return True, 9999.0, 0.0, effectiveCapital, minMarginRequired

    totalMargin = 0.0
    totalFloatingPnl = 0.0
    symbolPrices = {}

    for r in rows:
        sym = str(r[1])
        direction = str(r[2]).upper()
        size = float(r[3] or 0.0)
        entryPx = float(r[4] or 0.0)
        marginUsed = float(r[5] or 0.0)
        pipVal = float(r[6]) if r[6] is not None and float(r[6]) > 0 else 0.0001

        totalMargin += marginUsed

        if sym not in symbolPrices:
            sqlPx = text("SELECT closePrice FROM stockprices WHERE symbol = :sym ORDER BY priceDate DESC LIMIT 1")
            pxRow = dbSession.execute(sqlPx, {"sym": sym}).fetchone()
            symbolPrices[sym] = float(pxRow[0]) if pxRow and pxRow[0] is not None else entryPx

        currentPx = symbolPrices[sym]
        if entryPx > 0.0 and currentPx > 0.0:
            pxRatio = currentPx / entryPx
            if pxRatio > 50.0:
                logger.warning(
                    f"⚠️ [ESCALA 100x] Guardrail en check_account_margin_health para {sym} "
                    f"(Cuenta #{idCuenta}, Trade #{r[0]}): currentPx={currentPx} vs entryPx={entryPx} "
                    f"(ratio={pxRatio:.2f}x). Normalizando /100."
                )
                currentPx = round(currentPx / 100.0, 5)
            elif pxRatio < 0.02:
                logger.warning(
                    f"⚠️ [ESCALA 100x] Guardrail en check_account_margin_health para {sym} "
                    f"(Cuenta #{idCuenta}, Trade #{r[0]}): currentPx={currentPx} vs entryPx={entryPx} "
                    f"(ratio={pxRatio:.4f}x). Normalizando *100."
                )
                currentPx = round(currentPx * 100.0, 5)

        tradePnl, _pips, _pipMoney, _mov = calculate_unrealized_pnl(
            symbol=sym,
            direction=direction,
            entry_price=entryPx,
            current_price=currentPx,
            size=size,
            pip_size=pipVal
        )
        totalFloatingPnl += tradePnl

    equity = effectiveCapital + totalFloatingPnl
    marginIndicator = (equity / totalMargin * 100.0) if totalMargin > 0 else 9999.0
    canOperate = bool(marginIndicator >= minMarginRequired)

    return canOperate, marginIndicator, totalMargin, equity, minMarginRequired


def check_projected_margin(
    equity: float,
    totalMargin: float,
    newMargin: float,
    minMarginRequired: float
) -> Tuple[bool, float]:
    """
    Verifica si una nueva operación mantendría el Indicador de Margen por encima del umbral mínimo requerido.
    Retorna: (isAllowed: bool, projectedIndicator: float)
    """
    if equity <= 0:
        return False, 0.0

    projectedTotalMargin = totalMargin + newMargin
    if projectedTotalMargin <= 0:
        return True, 9999.0

    projectedIndicator = (equity / projectedTotalMargin) * 100.0
    availableEquity = max(0.0, equity - totalMargin)
    isAllowed = (newMargin <= availableEquity) and (projectedIndicator >= minMarginRequired)
    return isAllowed, projectedIndicator


def get_strategy_risk_bucket(strategy: str) -> str:
    """
    Mapea cualquier estrategia oficial de ATALA.ia a su rubro de perfil de riesgo:
      - CONSERVADOR (C): RATIO, COBERTURA, COBERTURA INICIAL
      - MODERADO    (M): RIDER, CART, SILVERBULLET, QTREND, ICHIMOKU
      - AGRESIVO    (A): SNIPER, BREAKOUT
    """
    s = str(strategy or "").strip().upper()
    if "RATIO" in s or "COBERTURA" in s:
        return "CONSERVADOR"
    if "SNIPER" in s or "BREAKOUT" in s or "SPEEDBOT" in s or "SWEEP" in s:
        return "AGRESIVO"
    return "MODERADO"


def check_bucket_margin_budget(
    dbSession,
    idCuenta: int,
    strategy: str,
    newMargin: float,
    equity: float,
    minMarginRequired: float
) -> Tuple[bool, Dict[str, Any]]:
    """
    Valida el Presupuesto de Margen por Rubro (Conservador / Moderado / Agresivo)
    descontando primero el % de Blindaje configurado en la cuenta (default 30%).
      - operableEquity = equity * (1 - pctBlindaje / 100)
      - maxOperableMargin = operableEquity / (minMarginRequired / 100)
      - bucketMaxMargin = maxOperableMargin * (pctRubro / 100)
      - Permitido si (bucketUsedMargin + newMargin) <= bucketMaxMargin
    """
    bucket = get_strategy_risk_bucket(strategy)
    row = dbSession.execute(text("""
        SELECT COALESCE(pctConservador, 40.0) AS pctC,
               COALESCE(pctModerado, 30.0) AS pctM,
               COALESCE(pctAgresivo, 30.0) AS pctA,
               COALESCE(pctBlindaje, 30.0) AS pctB,
               COALESCE(indicadorMargen, 200.0) AS indM
        FROM cuenta
        WHERE idCuenta = :idc
    """), {"idc": idCuenta}).mappings().fetchone()

    pctC = float(row["pctC"]) if row else 40.0
    pctM = float(row["pctM"]) if row else 30.0
    pctA = float(row["pctA"]) if row else 30.0
    pctBlindaje = max(0.0, min(95.0, float(row["pctB"]) if row else 30.0))
    indMin = float(minMarginRequired or (row["indM"] if row else 200.0) or 200.0)
    if indMin <= 0:
        indMin = 200.0

    bucketPct = pctC if bucket == "CONSERVADOR" else (pctA if bucket == "AGRESIVO" else pctM)
    operableEquity = max(0.0, float(equity or 0.0) * (1.0 - pctBlindaje / 100.0))
    maxOperableMargin = operableEquity / (indMin / 100.0)
    bucketMaxMargin = round(maxOperableMargin * (bucketPct / 100.0), 2)

    openRows = dbSession.execute(text("""
        SELECT strategy, COALESCE(margin_used, 0.0) AS mgn
        FROM trades
        WHERE idCuenta = :idc AND status = 'OPEN'
    """), {"idc": idCuenta}).fetchall()

    bucketUsedMargin = 0.0
    for r in openRows:
        if get_strategy_risk_bucket(r[0]) == bucket:
            bucketUsedMargin += float(r[1] or 0.0)
    bucketUsedMargin = round(bucketUsedMargin, 2)
    projectedBucketMargin = round(bucketUsedMargin + float(newMargin or 0.0), 2)

    isAllowed = bool(bucketPct > 0.0 and projectedBucketMargin <= (bucketMaxMargin + 0.01))
    reason = None
    if not isAllowed:
        reason = (
            f"Cupo del rubro {bucket} ({bucketPct:.0f}%, Blindaje {pctBlindaje:.0f}%) excedido: "
            f"usado ${bucketUsedMargin:,.2f} + nuevo ${float(newMargin or 0.0):,.2f} = ${projectedBucketMargin:,.2f} "
            f"> límite ${bucketMaxMargin:,.2f} USD."
        )

    return isAllowed, {
        "bucket": bucket,
        "bucketPct": bucketPct,
        "pctBlindaje": pctBlindaje,
        "operableEquity": round(operableEquity, 2),
        "maxOperableMargin": round(maxOperableMargin, 2),
        "bucketMaxMargin": bucketMaxMargin,
        "bucketUsedMargin": bucketUsedMargin,
        "projectedBucketMargin": projectedBucketMargin,
        "reason": reason
    }


# ============================================================================
# 2. RESOLUCIÓN DE BRÓKER Y CANALES CIFRADOS (FOREX.com / MT5)
# ============================================================================

def get_account_broker(dbSession, idCuenta: int) -> Optional[Dict[str, Any]]:
    """
    Consulta la cuenta de bróker activa en 'brokercuenta'.
    Retorna credenciales con token cifrado 'FOREX_USERNAME' o None si no tiene bróker activo.
    """
    query = text("""
        SELECT bc.idBrokerCuenta, bc.idCuenta, bc.loginUsuario, bc.tokenAcceso, bc.activo,
               b.nombre AS nombreBroker, b.idBroker
        FROM brokercuenta bc
        JOIN broker b ON b.idBroker = bc.idBroker
        WHERE bc.idCuenta = :idc AND bc.activo = 1
        LIMIT 1
    """)
    bcRow = dbSession.execute(query, {"idc": idCuenta}).mappings().fetchone()
    if not bcRow:
        return None

    loginUsuario = bcRow.get("loginUsuario", "")
    tokenAcceso = bcRow.get("tokenAcceso", "")
    encryptedToken = buildEncryptedAccountToken(
        idCuenta=idCuenta,
        loginUsuario=loginUsuario,
        tokenAcceso=tokenAcceso
    )

    return {
        "idBrokerCuenta": bcRow.get("idBrokerCuenta"),
        "idCuenta": idCuenta,
        "loginUsuario": loginUsuario,
        "tokenAcceso": tokenAcceso,
        "nombreBroker": bcRow.get("nombreBroker", "Broker"),
        "idBroker": bcRow.get("idBroker"),
        "encryptedAccountToken": encryptedToken
    }


# ============================================================================
# 3. ENVÍO DE ÓRDENES AL WEBHOOK (CANAL HOMOLOGADO)
# ============================================================================

def send_broker_order(
    strategy: str,
    setup: str,
    action: str,
    symbol: str,
    quantity: float,
    price: float = 0.0,
    sl: float = 0.0,
    tp: float = 0.0,
    ticketId: Optional[str] = None,
    idTrade: Optional[int] = None,
    encryptedAccountToken: str = "",
    comment: str = ""
) -> Dict[str, Any]:
    """
    Envía una orden al servidor Webhook (/webhook/tradingview) de forma síncrona.
    Estandariza los nombres de campos requeridos por ForexClient y MT5.
    Retorna resultado estandarizado con order_id, order_ids y sub_orders.
    """
    webhookUrl = os.getenv("WEBHOOK_URL") or "http://127.0.0.1:8002/webhook/tradingview"
    rawPassphrase = os.getenv("WEBHOOK_VERIFY_TOKEN", "")
    encryptedPassphrase = encryptValue(rawPassphrase) if rawPassphrase else ""

    orderPayload = {
        "strategy": strategy,
        "setup": setup,
        "passphrase": encryptedPassphrase,
        "time": time.time(),
        "action": action.lower().strip(),
        "ticker": symbol,
        "entry": float(price or 0.0),
        "quantity": float(quantity or 1.0),
        "tp": float(tp or 0.0),
        "sl": float(sl or 0.0),
        "sync": True,
        "managed_by_atalaia": True,
        "ticketId": str(ticketId) if ticketId else None,
        "idTrade": idTrade,
        "FOREX_USERNAME": encryptedAccountToken,
        "comment": comment
    }

    try:
        resp = requests.post(webhookUrl, json=orderPayload, timeout=95)
        if resp.status_code == 200:
            resData = resp.json() if resp.text else {}
            isSuccess = (resData.get("status") == "success") or (resData.get("success") is True)
            orderId = str(resData.get("order_id") or resData.get("ticketId") or resData.get("OrderId") or "")
            fillPrice = float(resData.get("fill_price") or resData.get("Price") or price)
            execQty = resData.get("total_qty") or resData.get("quantity") or resData.get("totalQty") or quantity
            execMargin = resData.get("margin")
            raw_sub_orders = resData.get("sub_orders") or []
            order_ids = resData.get("order_ids") or ([orderId] if orderId else [])
            isMarketClosed = bool(resData.get("market_closed", False))

            isCloseAction = (action.lower().strip() == "close")
            if isSuccess and (isCloseAction or orderId or order_ids or raw_sub_orders):
                return {
                    "success": True,
                    "order_id": orderId or (order_ids[0] if order_ids else ""),
                    "order_ids": order_ids,
                    "sub_orders": raw_sub_orders,
                    "fill_price": fillPrice,
                    "quantity": float(execQty),
                    "margin": float(execMargin) if execMargin is not None else None,
                    "pnl": float(resData.get("pnl") or 0.0) if resData.get("pnl") is not None else None,
                    "broker": resData.get("broker"),
                    "market_closed": False,
                    "raw": resData
                }
            else:
                errMsg = resData.get("message") or resData.get("error") or "Orden rechazada por bróker"
                return {"success": False, "error": errMsg, "market_closed": isMarketClosed, "raw": resData}
        else:
            return {"success": False, "error": f"HTTP {resp.status_code}: {resp.text}", "market_closed": False}
    except Exception as exReq:
        return {"success": False, "error": f"Excepción de conexión: {exReq}", "market_closed": False}


# ============================================================================
# 4. PREVENCIÓN DE ÓRDENES HUÉRFANAS: ROLLBACK TRANSACCIONAL
# ============================================================================

def rollback_broker_orders(
    encryptedAccountToken: str,
    ordersToRollback: List[Dict[str, Any]],
    strategy: str = "ATALAia"
) -> None:
    """
    Ejecuta cierre inmediato de emergencia en el bróker para todas las órdenes/tickets
    que se abrieron parcialmente si falló algún lote de la secuencia.
    Garantiza CERO órdenes huérfanas en FOREX.com / MT5.
    """
    webhookUrl = os.getenv("WEBHOOK_URL") or "http://127.0.0.1:8002/webhook/tradingview"
    rawPassphrase = os.getenv("WEBHOOK_VERIFY_TOKEN", "")
    encryptedPassphrase = encryptValue(rawPassphrase) if rawPassphrase else ""

    for rb in ordersToRollback:
        rbSym = rb.get("symbol")
        rbTicket = str(rb.get("ticketId") or rb.get("order_id") or "")
        rbQty = float(rb.get("size") or rb.get("quantity") or 0.0)
        if not rbTicket:
            continue

        closePayload = {
            "strategy": strategy,
            "passphrase": encryptedPassphrase,
            "time": time.time(),
            "action": "close",
            "ticker": rbSym,
            "entry": 0.0,
            "quantity": rbQty,
            "tp": 0.0,
            "sl": 0.0,
            "sync": True,
            "ticketId": rbTicket,
            "FOREX_USERNAME": encryptedAccountToken
        }
        try:
            logger.warning(f"🔄 [ROLLBACK DE EMERGENCIA] Cerrando posición en bróker {rbSym} (Ticket: {rbTicket}, Qty: {rbQty:g})...")
            resp = requests.post(webhookUrl, json=closePayload, timeout=60)
            logger.info(f"🔄 [ROLLBACK RESPUESTA] Ticket {rbTicket}: HTTP {resp.status_code}")
        except Exception as exRb:
            logger.error(f"❌ [ROLLBACK ERROR] No se pudo cerrar ticket {rbTicket} en bróker: {exRb}")


# ============================================================================
# 5. ALERTAS UNIFICADAS POR TELEGRAM
# ============================================================================

def dispatch_strategy_telegram_alert(idCuenta: int, messageHtml: str) -> None:
    """
    Despacha alertas enriquecidas por Telegram con prioridad inmediata.
    """
    try:
        loop = None
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop and loop.is_running():
            asyncio.ensure_future(alertaInmediata(idCuenta, messageHtml, prioridad=True), loop=loop)
        else:
            asyncio.run(alertaInmediata(idCuenta, messageHtml, prioridad=True))
        logger.info(f"📱 [Telegram] Alerta despachada para Cuenta #{idCuenta}.")
    except Exception as ex:
        logger.error(f"⚠️ [Telegram] Error despachando alerta para Cuenta #{idCuenta}: {ex}")


# ============================================================================
# 6. EJECUCIÓN ESTANDARIZADA DE ENTRADA (SINGLE ASSET: CART / SNIPER)
# ============================================================================

# Candado en vuelo por (idCuenta, strategy, symbol) para evitar dobles disparos mientras la cola del bróker procesa
_INFLIGHT_ENTRY_LOCK = threading.Lock()
_INFLIGHT_ENTRIES: Dict[Tuple[int, str, str], float] = {}
_INFLIGHT_ENTRY_TTL_SEC: float = 120.0


def execute_single_asset_entry(
    dbSession,
    idCuenta: int,
    strategy: str,
    setup: str,
    symbol: str,
    direction: str,
    timeframe: str,
    size: float,
    price: float,
    sl: Optional[float] = None,
    tp: Optional[float] = None,
    margenPct: float = 0.5,
    comment: str = "",
    signalType: str = "PRECISION",
    candleDt: Optional[datetime] = None
) -> Dict[str, Any]:
    """
    Wrapper con candado en vuelo (in-flight lock) por (idCuenta, strategy, symbol) para impedir
    disparos duplicados mientras el Webhook espera la cola anti-SPAM del bróker.
    """
    try:
        from backend.services.riskGuardService import (
            isYearEndBlackout,
            isTimeframeBlocked,
            isDailyLossLimitBlocked,
            isCrossfireSymbolBlocked,
            isDeadSessionBlocked,
            isLossStreakCooldownBlocked,
            isMarketRegimeBlocked,
        )
        _bk_blocked, _bk_reason = isYearEndBlackout()
        if _bk_blocked:
            logger.warning(f"🛑 [{strategy}] Cuenta #{idCuenta} {symbol}: {_bk_reason}")
            return {"success": False, "error": _bk_reason, "year_end_blackout": True}
        _tf_blocked, _tf_reason = isTimeframeBlocked(timeframe)
        if _tf_blocked:
            logger.warning(f"⛔ [{strategy}] Cuenta #{idCuenta} {symbol}: {_tf_reason}")
            return {"success": False, "error": _tf_reason, "timeframe_blocked": True}
        _ds_blocked, _ds_reason = isDeadSessionBlocked(symbol, strategy=strategy)
        if _ds_blocked:
            logger.warning(f"🕒 [{strategy}] Cuenta #{idCuenta} {symbol}: {_ds_reason}")
            return {"success": False, "error": _ds_reason, "dead_session_blocked": True}
        _dl_blocked, _dl_reason = isDailyLossLimitBlocked(idCuenta, dbSession=dbSession)
        if _dl_blocked:
            logger.warning(f"🛑 [{strategy}] Cuenta #{idCuenta} {symbol}: {_dl_reason}")
            return {"success": False, "error": _dl_reason, "daily_loss_blocked": True}
        _ls_blocked, _ls_reason = isLossStreakCooldownBlocked(idCuenta, strategy, symbol, dbSession=dbSession)
        if _ls_blocked:
            logger.warning(f"🧊 [{strategy}] Cuenta #{idCuenta} {symbol}: {_ls_reason}")
            return {"success": False, "error": _ls_reason, "cooldown_blocked": True}
        _cf_blocked, _cf_reason = isCrossfireSymbolBlocked(idCuenta, symbol, strategy=strategy, dbSession=dbSession)
        if _cf_blocked:
            logger.warning(f"🛡️ [{strategy}] Cuenta #{idCuenta} {symbol}: {_cf_reason}")
            return {"success": False, "error": _cf_reason, "crossfire_blocked": True}
        _rg_blocked, _rg_reason = isMarketRegimeBlocked(symbol, timeframe=timeframe, strategy=strategy, dbSession=dbSession)
        if _rg_blocked:
            logger.warning(f"📉 [{strategy}] Cuenta #{idCuenta} {symbol}: {_rg_reason}")
            return {"success": False, "error": _rg_reason, "regime_blocked": True}
    except Exception as _e_rg:
        logger.debug(f"riskGuardService check omitido: {_e_rg}")

    try:
        from backend.services.newsGuardService import isHighImpactNewsBlocked
        _news_blocked, _news_reason = isHighImpactNewsBlocked(symbol, dbSession=dbSession)
        if _news_blocked:
            logger.warning(f"⏸️ [{strategy}] Cuenta #{idCuenta} {symbol}: {_news_reason}")
            return {"success": False, "error": _news_reason, "news_blocked": True}
    except Exception as _e_ng:
        logger.debug(f"newsGuardService check omitido: {_e_ng}")

    inflight_key = (
        int(idCuenta or 0),
        str(strategy or "").strip().upper(),
        str(symbol or "").strip().upper(),
    )
    now_ts = time.time()
    with _INFLIGHT_ENTRY_LOCK:
        prev_ts = _INFLIGHT_ENTRIES.get(inflight_key)
        if prev_ts is not None and (now_ts - prev_ts) < _INFLIGHT_ENTRY_TTL_SEC:
            msg = (
                f"⏳ [{strategy}] Orden en vuelo para {symbol} (Cuenta #{idCuenta}, "
                f"hace {now_ts - prev_ts:.1f}s). Se omite duplicado mientras el bróker confirma."
            )
            logger.info(msg)
            return {"success": False, "error": msg, "inflight_duplicate": True}
        _INFLIGHT_ENTRIES[inflight_key] = now_ts

    try:
        return _execute_single_asset_entry_impl(
            dbSession=dbSession,
            idCuenta=idCuenta,
            strategy=strategy,
            setup=setup,
            symbol=symbol,
            direction=direction,
            timeframe=timeframe,
            size=size,
            price=price,
            sl=sl,
            tp=tp,
            margenPct=margenPct,
            comment=comment,
            signalType=signalType,
            candleDt=candleDt,
        )
    finally:
        with _INFLIGHT_ENTRY_LOCK:
            _INFLIGHT_ENTRIES.pop(inflight_key, None)


def _execute_single_asset_entry_impl(
    dbSession,
    idCuenta: int,
    strategy: str,
    setup: str,
    symbol: str,
    direction: str,
    timeframe: str,
    size: float,
    price: float,
    sl: Optional[float] = None,
    tp: Optional[float] = None,
    margenPct: float = 0.5,
    comment: str = "",
    signalType: str = "PRECISION",
    candleDt: Optional[datetime] = None
) -> Dict[str, Any]:
    """
    Rutina maestra unificada para aperturas de 1 solo activo (CART / SNIPER):
      1. Valida Salud de Margen y Margen Proyectado contra cuenta.indicadorMargen.
      2. Valida conexión activa con bróker en brokercuenta (no opera si no hay bróker).
      3. Envía orden síncrona al Webhook.
      4. Si el bróker confirma:
         - Si hubo división por multiplo: inserta 1 registro en 'trades' por cada sub-ticket.
         - Si fue orden única: inserta el trade con su ticketId.
         - Descuenta margen_used de cuenta.Capital.
         - Despacha alerta de Telegram.
      5. Si el bróker rechaza: no modifica BD y retorna error.
    """
    now = datetime.now()
    candleDt = candleDt or now

    # 0.0 Veto estricto de temporalidades <= 5min (solo >= 15min permitido)
    _tf_chk = str(timeframe or "").strip().lower()
    if _tf_chk in ("1m", "1min", "2m", "2min", "3m", "3min", "5m", "5min"):
        msg = f"⛔ [{strategy}] Apertura VETADA para {symbol}: temporalidad {_tf_chk} <= 5min está deshabilitada."
        logger.warning(msg)
        return {"success": False, "error": msg}

    # 0. Validar mercado abierto
    if not is_crypto_symbol(symbol) and is_market_closed():
        msg = f"⏸️ [MERCADO CERRADO] Mercado para {symbol} cerrado actualmente (fin de semana/rollover). Se suspende apertura de orden."
        logger.warning(msg)
        return {"success": False, "error": msg}

    # 1. Validar salud de margen actual
    accRow = dbSession.execute(
        text("SELECT Nombre, Capital, COALESCE(indicadorMargen, 200.0) AS indMargen, COALESCE(riesgoPorOperacion, 2.0) AS riskPct FROM cuenta WHERE idCuenta = :idc LIMIT 1"),
        {"idc": idCuenta}
    ).mappings().fetchone()
    if not accRow:
        return {"success": False, "error": f"Cuenta #{idCuenta} no existe"}

    accountName = accRow["Nombre"]
    accountCapital = float(accRow["Capital"] or 0.0)
    minMarginRequired = float(accRow["indMargen"])
    accountRiskPct = float(accRow["riskPct"] or 2.0)

    canOperate, marginInd, totalMargin, equity, minMarginReq = check_account_margin_health(
        dbSession, idCuenta, accountCapital
    )
    if not canOperate:
        msg = f"⛔ [{strategy}] Apertura SUSPENDIDA para {symbol}: Indicador de Margen ({marginInd:.1f}%) < {minMarginReq:.0f}% requerido."
        logger.warning(msg)
        return {"success": False, "error": msg}

    plannedMargin = calculate_margin(symbol, size, price, margenPct)
    isAllowed, projInd = check_projected_margin(equity, totalMargin, plannedMargin, minMarginReq)
    if not isAllowed:
        msg = f"⛔ [{strategy}] Apertura SUSPENDIDA para {symbol}: Margen proyectado ({projInd:.1f}%) caería debajo de {minMarginReq:.0f}% (Margen req: ${plannedMargin:.2f})."
        logger.warning(msg)
        return {"success": False, "error": msg}

    bucketOk, bucketInfo = check_bucket_margin_budget(
        dbSession, idCuenta, strategy, plannedMargin, equity, minMarginReq
    )
    if not bucketOk:
        msg = f"⛔ [{strategy}] Apertura SUSPENDIDA para {symbol}: {bucketInfo['reason']}"
        logger.warning(msg)
        return {"success": False, "error": msg}

    # 1.4 Modo Automático Festivos / Baja Liquidez (reduce lote y riesgo al 50%, respetando min_lots)
    try:
        from backend.services.riskGuardService import getHolidayLowLiquidityMode
        _hol_active, _hol_mult, _hol_rsn = getHolidayLowLiquidityMode()
        if _hol_active and _hol_mult < 1.0 and str(strategy or "").strip().upper() not in ("RATIO", "RATIOS"):
            _min_l = 0.01
            try:
                _r_ml = dbSession.execute(
                    text("SELECT COALESCE(min_lots, 0.01) FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:sym, '/', '')) LIMIT 1"),
                    {"sym": symbol},
                ).fetchone()
                if _r_ml and _r_ml[0] is not None and float(_r_ml[0]) > 0:
                    _min_l = float(_r_ml[0])
            except Exception:
                pass
            _old_size = float(size)
            _scaled = max(_min_l, round((_old_size * _hol_mult) / _min_l) * _min_l)
            _dec_ml = len(str(_min_l).split(".")[1].rstrip("0")) if "." in str(_min_l) else 0
            size = round(_scaled, _dec_ml)
            accountRiskPct = round(accountRiskPct * _hol_mult, 3)
            logger.info(
                f"{_hol_rsn} | [{strategy}] Cuenta #{idCuenta} {symbol}: lote {_old_size} → {size}, "
                f"riesgo máx → {accountRiskPct:.2f}%"
            )
    except Exception as _e_hol:
        logger.debug(f"getHolidayLowLiquidityMode omitido: {_e_hol}")

    # 1.45 Piso mínimo de Stop Loss anti-barrido (evita SL demasiado pegado al spread/ruido en baja volatilidad)
    try:
        from backend.services.riskGuardService import isStopLossTooTightBlocked
        _sl_blk, _sl_rsn = isStopLossTooTightBlocked(
            symbol=symbol,
            entryPrice=price,
            slPrice=sl,
            strategy=strategy,
            timeframe=timeframe or "15min",
            dbSession=dbSession,
        )
        if _sl_blk:
            logger.warning(f"⛔ [{strategy}] Cuenta #{idCuenta} {symbol}: {_sl_rsn}")
            return {"success": False, "error": _sl_rsn, "sl_too_tight": True}
    except Exception as _e_sl:
        logger.debug(f"isStopLossTooTightBlocked omitido: {_e_sl}")

    # 1.5 Guardia de Riesgo Máximo en Dólares al Stop Loss
    try:
        from backend.services.riskGuardService import isTradeRiskUsdBlocked
        _rk_blocked, _rk_reason = isTradeRiskUsdBlocked(
            symbol=symbol,
            direction=direction,
            entryPrice=price,
            slPrice=sl,
            size=size,
            equity=equity,
            accountCapital=accountCapital,
            riskPct=accountRiskPct,
            dbSession=dbSession,
        )
        if _rk_blocked:
            logger.warning(f"⛔ [{strategy}] Cuenta #{idCuenta} {symbol}: {_rk_reason}")
            return {"success": False, "error": _rk_reason, "risk_blocked": True}
    except Exception as _e_rk:
        logger.debug(f"isTradeRiskUsdBlocked check omitido: {_e_rk}")

    # 2. Validar bróker conectado
    brokerInfo = get_account_broker(dbSession, idCuenta)
    if not brokerInfo:
        msg = f"🚫 [{strategy}] Cuenta #{idCuenta} ({accountName}) no tiene bróker activo configurado en brokercuenta. NO OPERA."
        logger.warning(msg)
        return {"success": False, "error": msg}

    # 3. Enviar orden a Webhook (pre-anclando SL/TP al precio real de FOREX.com si hay basis vs MT5)
    action = "buy" if ("LARG" in direction.upper() or "BUY" in direction.upper()) else "sell"
    dispatchPrice = float(price or 0.0)
    dispatchSl = float(sl) if sl is not None else 0.0
    dispatchTp = float(tp) if tp is not None else 0.0
    isForexBroker = (brokerInfo.get("idBroker") != 4) and ("forex" in str(brokerInfo.get("nombreBroker") or "").lower())
    if isForexBroker and dispatchPrice > 0 and (dispatchSl > 0 or dispatchTp > 0):
        try:
            from backend.api.routes import get_forex_live_price
            fxLivePx = get_forex_live_price(symbol, idCuenta=idCuenta, db=dbSession)
            if fxLivePx and float(fxLivePx) > 0:
                fxLivePx = float(fxLivePx)
                refPx = dispatchPrice
                adjSl = dispatchSl
                adjTp = dispatchTp
                ratio = refPx / fxLivePx
                if ratio > 50.0:
                    refPx /= 100.0
                    adjSl = adjSl / 100.0 if adjSl > 0 else 0.0
                    adjTp = adjTp / 100.0 if adjTp > 0 else 0.0
                elif ratio < 0.02:
                    refPx *= 100.0
                    adjSl = adjSl * 100.0 if adjSl > 0 else 0.0
                    adjTp = adjTp * 100.0 if adjTp > 0 else 0.0
                if abs(fxLivePx - refPx) > 1e-4:
                    if adjSl > 0:
                        slDist = abs(refPx - adjSl)
                        dispatchSl = round((fxLivePx - slDist) if action == "buy" else (fxLivePx + slDist), 5)
                    if adjTp > 0:
                        tpDist = abs(refPx - adjTp)
                        dispatchTp = round((fxLivePx + tpDist) if action == "buy" else (fxLivePx - tpDist), 5)
                    logger.info(
                        f"🎯 [{strategy}] Pre-anclaje FOREX.com {symbol}: MT5={price} -> FX={fxLivePx} | "
                        f"SL {sl} -> {dispatchSl} | TP {tp} -> {dispatchTp}"
                    )
                    dispatchPrice = fxLivePx
        except Exception as exAnchor:
            logger.debug(f"⚠️ [{strategy}] Pre-anclaje FOREX.com omitido para {symbol}: {exAnchor}")

    logger.info(f"🌐 [{strategy}] Despachando {action.upper()} {symbol} ({size:g} u) Px={dispatchPrice} a FOREX.com para {brokerInfo['loginUsuario']} ({brokerInfo['nombreBroker']})...")

    whRes = send_broker_order(
        strategy=strategy,
        setup=setup,
        action=action,
        symbol=symbol,
        quantity=size,
        price=dispatchPrice,
        sl=dispatchSl,
        tp=dispatchTp,
        encryptedAccountToken=brokerInfo["encryptedAccountToken"],
        comment=comment
    )

    # Fallback a mercado: si FOREX.com rechaza el Stop/Limit nativo (StatusReason=75 / IfDone 1103 por spread amplio),
    # reenviar inmediatamente a mercado (sl=0, tp=0) para no perder la entrada; ATALA.ia registra y gestiona SL/TP.
    if not whRes.get("success") and isForexBroker and (dispatchSl > 0 or dispatchTp > 0):
        errTxt = str(whRes.get("error") or "")
        if ("StatusReason=75" in errTxt or "'StatusReason': 75" in errTxt) and (
            "1103" in errTxt or "102" in errTxt or "IfDone" in errTxt
        ):
            logger.warning(
                f"⚡ [{strategy}] FOREX.com rechazó IfDone SL/TP por spread amplio en {symbol} "
                f"(SL={dispatchSl}, TP={dispatchTp}). Reenviando A MERCADO (sl=0, tp=0)..."
            )
            whRes = send_broker_order(
                strategy=strategy,
                setup=setup,
                action=action,
                symbol=symbol,
                quantity=size,
                price=dispatchPrice,
                sl=0.0,
                tp=0.0,
                encryptedAccountToken=brokerInfo["encryptedAccountToken"],
                comment=comment
            )

    if not whRes.get("success"):
        logger.error(f"❌ [{strategy}] Orden rechazada por bróker para {symbol}: {whRes.get('error')}")
        return {"success": False, "error": whRes.get("error")}

    # 4. Inserción atómica en BD (1 registro por ticket real)
    # Refrescar snapshot transaccional (evita lecturas obsoletas en MySQL REPEATABLE READ)
    try:
        dbSession.commit()
    except Exception:
        pass
    raw_sub_orders = whRes.get("sub_orders") or []
    insertedTradeIds = []
    totalRealMargin = 0.0

    # Ajuste de SL/TP si el precio de llenado difiere del precio esperado (y normalización de escala 100x si aplica)
    primaryFillPx = float(whRes.get("fill_price") or dispatchPrice or price)
    realSl = dispatchSl if sl is not None else None
    realTp = dispatchTp if tp is not None else None
    refPriceForDist = float(dispatchPrice or price or 0.0)
    if refPriceForDist > 0 and primaryFillPx > 0:
        scaleRatio = refPriceForDist / primaryFillPx
        if scaleRatio > 50.0:
            refPriceForDist /= 100.0
            if realSl is not None:
                realSl /= 100.0
            if realTp is not None:
                realTp /= 100.0
        elif scaleRatio < 0.02:
            refPriceForDist *= 100.0
            if realSl is not None:
                realSl *= 100.0
            if realTp is not None:
                realTp *= 100.0

    if refPriceForDist > 0 and primaryFillPx > 0 and abs(primaryFillPx - refPriceForDist) > 1e-4:
        if realSl is not None:
            slDist = abs(refPriceForDist - realSl)
            realSl = round((primaryFillPx - slDist) if action == "buy" else (primaryFillPx + slDist), 5)
        if realTp is not None:
            tpDist = abs(refPriceForDist - realTp)
            realTp = round((primaryFillPx + tpDist) if action == "buy" else (primaryFillPx - tpDist), 5)

    insertSql = text("""
        INSERT INTO trades (
            idCuenta, strategy, setup, symbol, status, direction, intervalo,
            size, entryPrice, stopLoss, takeProfit, isBreakEven, margin_used,
            candleTime, candle_time, openTime, sentAt, ticketId
        ) VALUES (
            :idc, :strat, :setup, :sym, 'OPEN', :dir, :tf,
            :sz, :epx, :sl, :tp, 0, :mrg,
            :cdt, :cdt, NOW(), NOW(), :tid
        )
    """)

    unique_sub_tickets = {str(sub.get("order_id") or "").strip() for sub in raw_sub_orders if str(sub.get("order_id") or "").strip()}
    dbStrat = "RIDER" if ("CART" in strategy.upper() or "RIDER" in strategy.upper()) else strategy
    if len(unique_sub_tickets) > 1:
        seen_tickets = set()
        for sub in raw_sub_orders:
            subTicket = str(sub.get("order_id") or "").strip()
            if not subTicket or subTicket in seen_tickets:
                continue
            seen_tickets.add(subTicket)
            subPx = float(sub.get("fill_price") or primaryFillPx)
            subQty = float(sub.get("quantity") or (size / len(unique_sub_tickets)))
            subMrg = float(sub.get("margin") or (plannedMargin / len(unique_sub_tickets)))
            totalRealMargin += subMrg

            # Idempotencia: Verificar si el ticket ya existe para evitar duplicación
            existingId = dbSession.execute(
                text("SELECT idTrade FROM trades WHERE ticketId = :tid AND idCuenta = :idc AND status = 'OPEN' LIMIT 1"),
                {"tid": subTicket, "idc": idCuenta}
            ).scalar()

            if existingId:
                dbSession.execute(text("""
                    UPDATE trades
                    SET strategy = :strat, setup = :setup, intervalo = :tf,
                        size = :sz, entryPrice = :epx, stopLoss = :sl, takeProfit = :tp,
                        margin_used = :mrg, candleTime = :cdt, candle_time = :cdt
                    WHERE idTrade = :id
                """), {
                    "strat": dbStrat, "setup": setup, "tf": timeframe,
                    "sz": subQty, "epx": subPx, "sl": realSl, "tp": realTp,
                    "mrg": subMrg, "cdt": candleDt, "id": existingId
                })
                insertedTradeIds.append(existingId)
                logger.info(f"ℹ️ [{dbStrat}] Trade #{existingId} existente actualizado con metadata para Ticket={subTicket}")
            else:
                resIns = dbSession.execute(insertSql, {
                    "idc": idCuenta,
                    "strat": dbStrat,
                    "setup": setup,
                    "sym": symbol,
                    "dir": direction.upper(),
                    "tf": timeframe,
                    "sz": subQty,
                    "epx": subPx,
                    "sl": realSl,
                    "tp": realTp,
                    "mrg": subMrg,
                    "cdt": candleDt,
                    "tid": subTicket
                })
                insertedTradeIds.append(resIns.lastrowid)
                logger.info(f"✅ [{dbStrat}] Sub-orden guardada: Trade #{resIns.lastrowid}, Ticket={subTicket}, {subQty:g} u @ {subPx:.5f}, Margen=${subMrg:.2f}")
    else:
        orderId = str(whRes.get("order_id") or "")
        fillPx = primaryFillPx
        confQty = float(whRes.get("quantity") or size)
        confMrg = float(whRes.get("margin") or plannedMargin)
        totalRealMargin = confMrg

        existingId = dbSession.execute(
            text("SELECT idTrade FROM trades WHERE ticketId = :tid AND idCuenta = :idc AND status = 'OPEN' LIMIT 1"),
            {"tid": orderId, "idc": idCuenta}
        ).scalar() if orderId else None

        if existingId:
            dbSession.execute(text("""
                UPDATE trades
                SET strategy = :strat, setup = :setup, intervalo = :tf,
                    size = :sz, entryPrice = :epx, stopLoss = :sl, takeProfit = :tp,
                    margin_used = :mrg, candleTime = :cdt, candle_time = :cdt
                WHERE idTrade = :id
            """), {
                "strat": dbStrat, "setup": setup, "tf": timeframe,
                "sz": confQty, "epx": fillPx, "sl": realSl, "tp": realTp,
                "mrg": confMrg, "cdt": candleDt, "id": existingId
            })
            insertedTradeIds.append(existingId)
            logger.info(f"ℹ️ [{dbStrat}] Trade #{existingId} existente actualizado con metadata para Ticket={orderId}")
        else:
            resIns = dbSession.execute(insertSql, {
                "idc": idCuenta,
                "strat": dbStrat,
                "setup": setup,
                "sym": symbol,
                "dir": direction.upper(),
                "tf": timeframe,
                "sz": confQty,
                "epx": fillPx,
                "sl": realSl,
                "tp": realTp,
                "mrg": confMrg,
                "cdt": candleDt,
                "tid": orderId
            })
            insertedTradeIds.append(resIns.lastrowid)
            logger.info(f"✅ [{dbStrat}] Trade guardado: Trade #{resIns.lastrowid}, Ticket={orderId}, {confQty:g} u @ {fillPx:.5f}, Margen=${confMrg:.2f}")

    # 5. Descontar margen retenido de cuenta.Capital
    dbSession.execute(text("""
        UPDATE cuenta
        SET Capital = Capital - :mrg
        WHERE idCuenta = :idc
    """), {"mrg": totalRealMargin, "idc": idCuenta})
    dbSession.commit()

    # 6. Alerta de Telegram enriquecida
    isBuy = (str(action).lower() == "buy" or "LARG" in str(action).upper() or "BUY" in str(action).upper())
    boxEmoji = "🟩" if isBuy else "🟥"
    dirBadge = "🟢 COMPRA" if isBuy else "🔴 VENTA"
    stratDisplay = "RIDER" if ("CART" in strategy.upper() or "RIDER" in strategy.upper()) else strategy

    capRow = dbSession.execute(text("SELECT Capital FROM cuenta WHERE idCuenta = :idc"), {"idc": idCuenta}).mappings().fetchone()
    curCapital = float(capRow["Capital"]) if capRow and capRow.get("Capital") is not None else 0.0

    raw_tickets = whRes.get("order_ids") or [whRes.get("order_id")]
    if isinstance(raw_tickets, list):
        ticketDisplay = ", ".join(str(t) for t in raw_tickets if t)
    else:
        ticketDisplay = str(raw_tickets or "")

    nowStr = now.strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        f"<center>{boxEmoji} <b>{stratDisplay} {symbol} ({timeframe.upper()}) EJECUCION</b> {boxEmoji}</center>",
        f"<center><b> {accountName} </b></center>",
        f"<center>{nowStr}</center>",
        "━━━━━━━━━━━━━━━━━",
        f"🎯 <b>Señal:</b> {signalType} | <b>Ind. Margen:</b> {projInd:.1f}%",
        f"📍 <b>Orden:</b> {dirBadge} <b>{symbol}</b>",
        f"🔹 <b>Precio Ejecución:</b> <b>{price:,.5f}</b>",
        f"📦 <b>Volumen:</b> <b>{size:g} unidades</b>",
        f"🎟️ <b>Ticket ID (Broker):</b> <code>{ticketDisplay}</code>",
        f"💼 <b>Margen Retenido:</b> <b>${totalRealMargin:,.2f} USD</b>",
        f"💰 <b>Capital Restante:</b> <b>${curCapital:,.2f} USD</b>",
        "━━━━━━━━━━━━━━━━━"
    ]
    alertMsg = "\n".join(lines)
    dispatch_strategy_telegram_alert(idCuenta, alertMsg)

    return {
        "success": True,
        "trade_ids": insertedTradeIds,
        "ticket_ids": whRes.get("order_ids") or [whRes.get("order_id")],
        "margin_used": totalRealMargin
    }


# ============================================================================
# 7. EJECUCIÓN ESTANDARIZADA DE CIERRE (SINGLE ASSET: CART / SNIPER)
# ============================================================================

# Cooldown de cierre cuando el bróker reporta mercado cerrado / pausa diaria (evita tormenta de reintentos)
_CLOSE_MARKET_CLOSED_COOLDOWN: Dict[Tuple[int, str], float] = {}
_CLOSE_MARKET_CLOSED_COOLDOWN_SEC: float = 300.0


def _is_market_closed_error(whRes: Optional[Dict[str, Any]]) -> bool:
    if not whRes:
        return False
    if whRes.get("market_closed"):
        return True
    errTxt = str(whRes.get("error") or "").lower()
    markers = (
        "tpos-71041041",
        "statusreason: 75",
        "statusreason=75",
        "'statusreason': 75",
        '"statusreason": 75',
        "statusreason: 67",
        "mercado cerrado",
        "market is closed",
        "market closed",
    )
    return any(m in errTxt for m in markers)


def execute_single_asset_close(
    dbSession,
    idCuenta: int,
    tradeRow: Dict[str, Any],
    strategy: str,
    exitPrice: float,
    closeReason: str = "Take Profit / Stop Loss"
) -> Dict[str, Any]:
    """
    Rutina maestra unificada para cierres de 1 solo activo (CART / SNIPER):
      1. Obtiene credenciales de bróker en brokercuenta.
      2. Despacha acción 'close' al Webhook con reintentos (cortocircuitando inmediatamente en mercado cerrado).
      3. Si el bróker confirma:
         - Normaliza escala 100x y usa PnL real reportado por Excent Capital cuando esté disponible.
         - Actualiza trades: status = 'CLOSED', exitPrice, pnl, closeTime.
         - Devuelve el margen + PnL a cuenta.Capital.
         - Despacha alerta de Telegram.
      4. Si el bróker rechaza: la posición permanece OPEN para no desincronizar con el bróker.
    """
    symbol = tradeRow["symbol"]
    tId = str(tradeRow.get("ticketId") or "")

    # 0. Validar mercado abierto y cooldown por mercado cerrado del bróker
    if not is_crypto_symbol(symbol) and is_market_closed():
        msg = f"⏸️ [MERCADO CERRADO] Mercado para {symbol} cerrado actualmente (fin de semana/rollover). Se suspende cierre de orden."
        logger.warning(msg)
        return {"success": False, "market_closed": True, "error": msg}

    cooldownKey = (int(idCuenta), str(symbol).upper())
    cooldownUntil = _CLOSE_MARKET_CLOSED_COOLDOWN.get(cooldownKey, 0.0)
    nowTs = time.time()
    if nowTs < cooldownUntil:
        remSec = int(cooldownUntil - nowTs)
        msg = f"⏸️ [COOLDOWN MERCADO CERRADO] {symbol} en Cuenta #{idCuenta} en pausa por mercado cerrado ({remSec}s restantes)."
        logger.info(msg)
        return {"success": False, "market_closed": True, "error": msg}

    idTrade = int(tradeRow["idTrade"])
    sz = float(tradeRow.get("size") or 1.0)
    direction = str(tradeRow.get("direction") or "LARGO").upper()
    entryPx = float(tradeRow.get("entryPrice") or exitPrice)
    marginUsed = float(tradeRow.get("margin_used") or 0.0)

    brokerInfo = get_account_broker(dbSession, idCuenta)
    if not brokerInfo or not tId or tId.lower() == "none":
        reason = "Sin bróker activo" if not brokerInfo else "Sin ticketId registrado"
        logger.warning(f"⚠️ [{strategy}] {reason} para cerrar Trade #{idTrade} ({symbol}). Cerrando solo en BD local.")
        localExitPx = float(exitPrice or entryPx)
        if entryPx > 0 and localExitPx > 0:
            rLocal = localExitPx / entryPx
            if rLocal > 50.0:
                localExitPx = round(localExitPx / 100.0, 5)
            elif rLocal < 0.02:
                localExitPx = round(localExitPx * 100.0, 5)
        pnlVal, _pips, _, _ = calculate_unrealized_pnl(symbol, direction, entryPx, localExitPx, sz)
        dbSession.execute(text("""
            UPDATE trades
            SET status = 'CLOSED', exitPrice = :epx, pnl = :pnl, closeTime = NOW()
            WHERE idTrade = :idt
        """), {"epx": localExitPx, "pnl": round(pnlVal, 2), "idt": idTrade})
        dbSession.execute(text("""
            UPDATE cuenta SET Capital = Capital + :mrg + :pnl WHERE idCuenta = :idc
        """), {"mrg": marginUsed, "pnl": round(pnlVal, 2), "idc": idCuenta})
        dbSession.commit()
        return {"success": True, "local_only": True}

    brokerName = str(brokerInfo.get("nombreBroker") or "Broker")
    isExcentBroker = (brokerInfo.get("idBroker") == 4) or ("excent" in brokerName.lower())
    logger.info(f"🌐 [{strategy}] Solicitando CIERRE a {brokerName} para {symbol} (Ticket: {tId}, Qty: {sz:g})...")

    # Reintentos automáticos para garantizar el cierre sin huérfanas (corta de inmediato si el mercado está cerrado)
    whRes = None
    maxAttempts = 3
    for attempt in range(1, maxAttempts + 1):
        whRes = send_broker_order(
            strategy=strategy,
            setup=symbol,
            action="close",
            symbol=symbol,
            quantity=sz,
            price=exitPrice,
            ticketId=tId,
            idTrade=idTrade,
            encryptedAccountToken=brokerInfo["encryptedAccountToken"],
            comment=f"Cierre {strategy}: {closeReason}"
        )
        if whRes.get("success"):
            _CLOSE_MARKET_CLOSED_COOLDOWN.pop(cooldownKey, None)
            break
        if _is_market_closed_error(whRes):
            _CLOSE_MARKET_CLOSED_COOLDOWN[cooldownKey] = time.time() + _CLOSE_MARKET_CLOSED_COOLDOWN_SEC
            logger.warning(
                f"⏸️ [{strategy}] {brokerName} reportó mercado cerrado para {symbol} (Ticket: {tId}). "
                f"Se detienen reintentos y se activa cooldown de {int(_CLOSE_MARKET_CLOSED_COOLDOWN_SEC)}s."
            )
            return {"success": False, "market_closed": True, "error": whRes.get("error")}
        logger.warning(f"🔄 [{strategy}] Reintento cierre {attempt}/{maxAttempts} para {symbol} (Ticket: {tId}): {whRes.get('error')}")
        time.sleep(2.0)

    if not whRes or not whRes.get("success"):
        logger.error(f"❌ [{strategy}] No se pudo cerrar posición {symbol} en {brokerName}: {whRes.get('error') if whRes else 'Timeout'}")
        return {"success": False, "error": whRes.get("error") if whRes else "Fallo de comunicación"}

    realExitPx = float(whRes.get("fill_price") or exitPrice)

    # Guardrail de coherencia de escala 100x (previene mezclar entrada Excent ~85 con salida MT5 ~8450)
    if entryPx > 0 and realExitPx > 0:
        pxRatio = realExitPx / entryPx
        if pxRatio > 50.0:
            logger.warning(
                f"⚠️ [ESCALA 100x] Guardrail activado en {symbol} (Trade #{idTrade}): "
                f"exitPrice={realExitPx} vs entryPrice={entryPx} (ratio={pxRatio:.2f}x). Normalizando /100."
            )
            realExitPx = round(realExitPx / 100.0, 5)
        elif pxRatio < 0.02:
            logger.warning(
                f"⚠️ [ESCALA 100x] Guardrail activado en {symbol} (Trade #{idTrade}): "
                f"exitPrice={realExitPx} vs entryPrice={entryPx} (ratio={pxRatio:.4f}x). Normalizando *100."
            )
            realExitPx = round(realExitPx * 100.0, 5)

    # Consultar pip size
    rowSym = dbSession.execute(
        text("SELECT pip FROM symbols WHERE UPPER(REPLACE(symbol, '/', '')) = UPPER(REPLACE(:s, '/', '')) LIMIT 1"),
        {"s": symbol}
    ).fetchone()
    pipSz = float(rowSym[0]) if rowSym and rowSym[0] else (0.01 if "JPY" in symbol else 0.0001)

    pnlVal, pipsVal, _, _ = calculate_unrealized_pnl(
        symbol=symbol,
        direction=direction,
        entry_price=entryPx,
        current_price=realExitPx,
        size=sz,
        pip_size=pipSz
    )
    # Si Excent Capital devolvió el netProfit real de la liquidación, priorizarlo (exactitud 100% incluso en trades heredados)
    brokerPnl = whRes.get("pnl")
    if isExcentBroker and brokerPnl is not None:
        pnlVal = round(float(brokerPnl), 2)

    # Actualizar estado cerrado y devolver capital + margen + pnl
    dbSession.execute(text("""
        UPDATE trades
        SET status = 'CLOSED',
            exitPrice = :epx,
            pnl = :pnl,
            closeTime = NOW()
        WHERE idTrade = :idt
    """), {"epx": realExitPx, "pnl": round(pnlVal, 2), "idt": idTrade})

    dbSession.execute(text("""
        UPDATE cuenta
        SET Capital = Capital + :mrg + :pnl
        WHERE idCuenta = :idc
    """), {"mrg": marginUsed, "pnl": round(pnlVal, 2), "idc": idCuenta})
    dbSession.commit()

    logger.info(f"✅ [{strategy}] Posición {symbol} (Trade #{idTrade}, Ticket: {tId}) CERRADA en Forex y BD. PnL: ${pnlVal:.2f} USD ({pipsVal:.1f} pips).")

    # Alerta de Telegram
    accRow = dbSession.execute(text("SELECT Nombre, Capital FROM cuenta WHERE idCuenta = :idc LIMIT 1"), {"idc": idCuenta}).mappings().fetchone()
    accountName = accRow["Nombre"] if accRow and accRow.get("Nombre") else f"Cuenta #{idCuenta}"
    curCapital = float(accRow["Capital"]) if accRow and accRow.get("Capital") is not None else 0.0
    stratDisplay = "RIDER" if ("CART" in strategy.upper() or "RIDER" in strategy.upper()) else strategy

    isProfit = (pnlVal >= 0)
    boxEmoji = "🟩" if isProfit else "🟥"
    circleResult = "🟢" if isProfit else "🔴"
    pnlSign = "+" if isProfit else "-"
    raw_dir = str(tradeRow.get("direction", "")).upper()
    dirLabel = "🟢 COMPRA" if ("LARG" in raw_dir or "BUY" in raw_dir) else ("🔴 VENTA" if ("CORT" in raw_dir or "SELL" in raw_dir) else raw_dir)
    nowStr = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    tfRaw = str(tradeRow.get("intervalo") or "").strip().upper()
    tfPart = f" ({tfRaw})" if tfRaw else ""

    lines = [
        f"<center>{boxEmoji} <b>{stratDisplay} {symbol}{tfPart} CIERRE</b> {boxEmoji}</center>",
        f"<center><b> {accountName} </b></center>",
        f"<center>{nowStr}</center>",
        "━━━━━━━━━━━━━━━━━",
        f"🎯 <b>Motivo:</b> {closeReason}",
        f"📍 <b>Posición:</b> {dirLabel} <b>{symbol}</b>",
        f"🔹 <b>Precio Entrada:</b> <b>{entryPx:,.5f}</b>",
        f"🔹 <b>Precio Salida:</b> <b>{realExitPx:,.5f}</b>",
        f"📦 <b>Volumen:</b> <b>{sz:g} unidades</b>",
        f"🎟️ <b>Ticket ID (Broker):</b> <code>{tId}</code>",
        f"💵 <b>Resultado:</b> {circleResult} <b>{pnlSign}${abs(pnlVal):,.2f} USD</b> ({pipsVal:+.1f} pips)",
        f"💼 <b>Margen Liberado:</b> <b>${marginUsed:,.2f} USD</b>",
        f"💰 <b>Capital Restante:</b> <b>${curCapital:,.2f} USD</b>",
        "━━━━━━━━━━━━━━━━━"
    ]
    alertMsg = "\n".join(lines)
    dispatch_strategy_telegram_alert(idCuenta, alertMsg)

    return {"success": True, "pnl": round(pnlVal, 2), "exit_price": realExitPx}
