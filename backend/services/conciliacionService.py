import os
import sys
import logging
import asyncio
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional

# Asegurar que la ruta raíz del Sistema esté en sys.path para importar Webhook
sistema_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if sistema_root not in sys.path:
    sys.path.insert(0, sistema_root)

import httpx
from sqlalchemy import text
from sqlalchemy.orm import Session
from Webhook.services.forex_client import ForexClient
from Webhook.services.excent_client import ExcentClient

logger = logging.getLogger(__name__)

async def obtenerConciliacionPosiciones(
    dbSession: Session,
    idUsuarioFiltro: Optional[int] = None
) -> Dict[str, Any]:
    """
    Realiza una auditoría y conciliación de posiciones abiertas (ESTRICTAMENTE DE SOLO CONSULTA)
    entre la base de datos de ATALAia (tabla trades con status='OPEN') y el broker FOREX.com (OpenPositions).
    
    No realiza ningún cambio en base de datos ni en el broker.
    Estructura jerárquica de agrupación:
      Usuario -> Cuenta -> Estrategia -> Símbolo -> Transacciones (por id de transacción/ticketId)
    """
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    logger.info(f"🔍 [CONCILIACIÓN] Iniciando auditoría de posiciones (filtro idUsuario={idUsuarioFiltro})...")

    # 1. Mapeo de idForex (MarketId) a Símbolo
    sym_rows = dbSession.execute(text("""
        SELECT idForex, symbol FROM symbols WHERE idForex IS NOT NULL AND idForex != ''
    """)).fetchall()
    
    market_to_sym = {}
    for r in sym_rows:
        if r[0] and str(r[0]).isdigit():
            market_to_sym[int(r[0])] = str(r[1]).strip()

    # 1.1 Mapeo de Excent Ticker a Símbolo
    excent_sym_rows = dbSession.execute(text("""
        SELECT Excent, symbol FROM symbols WHERE Excent IS NOT NULL AND Excent != ''
    """)).fetchall()
    
    excent_to_sym = {}
    for r in excent_sym_rows:
        if r[0]:
            clean_k = str(r[0]).strip().upper().replace("/", "").replace("_", "")
            excent_to_sym[clean_k] = str(r[1]).strip()

    # 2. Cuentas activas con credenciales en brokercuenta
    user_filter_sql = "AND uc.idUsuario = :uid" if idUsuarioFiltro else ""
    user_filter_param = {"uid": idUsuarioFiltro} if idUsuarioFiltro else {}

    cuentas_raw = dbSession.execute(text(f"""
        SELECT 
            c.idCuenta, 
            c.Nombre AS nombreCuenta, 
            bc.loginUsuario, 
            bc.tokenAcceso, 
            bc.idBroker,
            b.nombre AS nombreBroker,
            bc.Apikey,
            bc.Servidor,
            COALESCE(u.idUsuario, 0) AS idUsuario, 
            COALESCE(u.nombre, 'Sin Asignar') AS nombreUsuario, 
            COALESCE(u.email, 'sin_correo') AS emailUsuario
        FROM cuenta c
        JOIN brokercuenta bc ON bc.idCuenta = c.idCuenta AND bc.activo = 1
        JOIN broker b ON bc.idBroker = b.idBroker
        LEFT JOIN usuarioCuenta uc ON uc.idCuenta = c.idCuenta AND uc.activo = 1
        LEFT JOIN usuario u ON u.idUsuario = uc.idUsuario
        WHERE c.Activo = 1 {user_filter_sql}
        ORDER BY u.idUsuario, c.idCuenta
    """), user_filter_param).mappings().fetchall()

    if not cuentas_raw:
        return {
            "status": "success",
            "timestamp": now_str,
            "kpis": {
                "totalCuentas": 0,
                "totalAtalaia": 0,
                "totalForex": 0,
                "totalConciliadas": 0,
                "totalHuerfanasAtalaia": 0,
                "totalHuerfanasForex": 0,
                "totalDiferencias": 0,
                "estadoGlobal": "CONCILIADO"
            },
            "usuarios": []
        }

    # Cuentas válidas y mapa por idCuenta
    cuenta_map = {}
    cuentas_por_login = {}
    user_cuentas_map = {}

    for c in cuentas_raw:
        c_dict = dict(c)
        idc = c_dict["idCuenta"]
        login = c_dict["loginUsuario"]
        uid = c_dict["idUsuario"]

        cuenta_map[idc] = c_dict

        if login not in cuentas_por_login:
            cuentas_por_login[login] = []
        cuentas_por_login[login].append(c_dict)

        if uid not in user_cuentas_map:
            user_cuentas_map[uid] = {
                "idUsuario": uid,
                "nombre": c_dict["nombreUsuario"],
                "email": c_dict["emailUsuario"],
                "cuentas": []
            }
        if c_dict not in user_cuentas_map[uid]["cuentas"]:
            user_cuentas_map[uid]["cuentas"].append(c_dict)

    # 3. Consultar trades OPEN en ATALAia
    id_cuentas_list = list(cuenta_map.keys())
    trades_open_raw = dbSession.execute(text("""
        SELECT 
            t.idTrade, 
            t.idCuenta, 
            t.strategy, 
            t.setup, 
            t.symbol, 
            t.direction, 
            t.size, 
            t.entryPrice, 
            t.ticketId, 
            t.openTime
        FROM trades t
        WHERE t.status = 'OPEN' AND t.idCuenta IN :idcs
        ORDER BY t.idCuenta, t.strategy, t.symbol, t.idTrade
    """), {"idcs": id_cuentas_list}).mappings().fetchall()
    
    # Liberar la conexión y transacción de MySQL antes de realizar llamadas HTTP a FOREX.com
    try:
        dbSession.commit()
    except Exception:
        pass

    atalaia_trades_by_ticket = {}
    atalaia_orphan_trades = []

    for t in trades_open_raw:
        t_dict = dict(t)
        raw_tick = str(t_dict.get("ticketId") or "").strip()
        tickets = [tk.strip() for tk in raw_tick.split(",") if tk.strip() and tk.strip() not in ["0", "None", "", "CLOSED"]]
        if tickets:
            for tk in tickets:
                t_copy = dict(t_dict)
                t_copy["ticketIdSingle"] = tk
                t_copy["allTradeTickets"] = tickets
                atalaia_trades_by_ticket[tk] = t_copy
        else:
            # Trade OPEN sin ticket válido asignado
            t_copy = dict(t_dict)
            t_copy["ticketIdSingle"] = f"ATALAIA-NO-TICKET-{t_copy['idTrade']}"
            atalaia_orphan_trades.append(t_copy)

    # 4. Consultar posiciones abiertas en brokers (FOREX.com y Excent Capital)
    forex_positions_by_ticket = {}
    unique_forex_logins = {}
    excent_accounts_to_check = []

    for c in cuentas_raw:
        id_broker = c.get("idBroker")
        nombre_broker = str(c.get("nombreBroker") or "").lower()
        is_excent = (id_broker == 4) or ("excent" in nombre_broker)

        login = c["loginUsuario"]
        token = c["tokenAcceso"]

        if is_excent:
            excent_accounts_to_check.append(c)
        else:
            if login and login not in unique_forex_logins:
                unique_forex_logins[login] = token

    # 4.1 Posiciones en Excent Capital
    for c in excent_accounts_to_check:
        login = c["loginUsuario"]
        token = c["tokenAcceso"]
        api_key = c.get("Apikey") or ""
        servidor = c.get("Servidor") or ""
        try:
            ex_client = ExcentClient(
                username=login,
                password=token,
                apiUrl=servidor if servidor else None,
                appKey=api_key if api_key else None
            )
            auth_ok = await ex_client.authenticateUser()
            if auth_ok:
                target_uuid = ex_client.accountUuid
                open_pos = await ex_client.getOpenPositions(target_uuid)
                logger.info(f"📥 [CONCILIACIÓN] Excent Capital login '{login}': {len(open_pos)} posiciones abiertas recibidas.")
                for p in open_pos:
                    pos_uuid = str(p.get("uuid") or "").strip()
                    if not pos_uuid:
                        continue
                    p_dict = dict(p)
                    p_dict["loginUsuario"] = login
                    p_dict["TradingAccountId"] = target_uuid
                    p_dict["OrderId"] = pos_uuid
                    p_dict["Direction"] = "BUY" if p.get("buy") else "SELL"
                    
                    # En Excent, volume es en lotes directos (ej. 0.03, 0.10, 0.15, 1.0)
                    vol = float(p.get("volume") or 0.0)
                    p_dict["rawVolume"] = vol
                    p_dict["volumeLots"] = vol
                    p_dict["isExcent"] = True

                    sym_raw = str(p.get("symbolName") or "").strip()
                    clean_ex = sym_raw.upper().replace("/", "").replace("_", "")
                    if clean_ex in excent_to_sym:
                        sym_formatted = excent_to_sym[clean_ex]
                    elif len(sym_raw) == 6 and "/" not in sym_raw:
                        sym_formatted = f"{sym_raw[:3]}/{sym_raw[3:]}"
                    else:
                        sym_formatted = sym_raw
                    p_dict["symbolResuelto"] = sym_formatted

                    # Conversión inversa exacta de lotes Excent -> unidades ATALAia (espejo de excent_client.normalizeVolume)
                    sym_up = sym_formatted.upper()
                    clean_sym_up = sym_up.replace("/", "").replace("_", "")
                    is_oil = any(k in clean_sym_up for k in ["XTI", "XBR", "WTI", "BRENT", "USOIL", "UKOIL", "CRUDE"])
                    is_us_idx = any(k in clean_sym_up for k in ["DJI", "US30", "SPX", "SPX500", "NDX", "NAS100"])
                    is_gold = ("XAU" in clean_sym_up or "GOLD" in clean_sym_up)
                    is_silver = ("XAG" in clean_sym_up or "SILVER" in clean_sym_up)
                    is_crypto = any(k in clean_sym_up for k in ["BTC", "BITCOIN", "ETH", "ETHEREUM", "SOL", "LTC", "XRP", "DOGE"])
                    is_forex_fx_pair = ("/" in sym_up and len(sym_up) == 7 and not (is_oil or is_gold or is_silver or is_crypto))

                    if is_forex_fx_pair:
                        p_dict["Quantity"] = round(vol * 100000.0, 4) if vol < 50.0 else vol
                    elif is_oil:
                        p_dict["Quantity"] = round(vol * 1000.0, 4) if vol < 50.0 else vol
                    elif is_us_idx:
                        p_dict["Quantity"] = round(vol * 10.0, 4) if vol < 50.0 else vol
                    elif is_gold:
                        p_dict["Quantity"] = round(vol * 100.0, 4) if vol < 50.0 else vol
                    elif is_silver:
                        p_dict["Quantity"] = round(vol * 5000.0, 4) if vol < 50.0 else vol
                    elif is_crypto:
                        p_dict["Quantity"] = vol
                    else:
                        # Acciones / ETFs US (ej. EWW, AAPL, NVDA): 1 lote Excent = 100 acciones
                        p_dict["Quantity"] = round(vol * 100.0, 4) if vol < 50.0 else vol

                    p_dict["Price"] = float(p.get("openPrice") or 0.0)
                    p_dict["CurrentPrice"] = float(p.get("currentPrice") or 0.0)
                    p_dict["Profit"] = float(p.get("netProfit") or p.get("profit") or 0.0)
                    p_dict["CreatedDateTimeUTC"] = str(p.get("creationDate") or "-")

                    forex_positions_by_ticket[pos_uuid] = p_dict
            else:
                logger.error(f"❌ [CONCILIACIÓN] Falló autenticación en Excent Capital para {login}")
        except Exception as exEx:
            logger.error(f"❌ [CONCILIACIÓN] Excepción consultando Excent Capital para {login}: {exEx}", exc_info=True)

    # 4.2 Posiciones en FOREX.com
    for login, token in unique_forex_logins.items():
        try:
            client = ForexClient(username=login, password=token)
            auth_ok = await client.authenticate()
            if auth_ok:
                info_ok = await client.get_account_info()
                if info_ok and client.trading_account_id:
                    headers = {"UserName": client.username, "Session": client.session_token}
                    url = f"{client.api_url}/order/openpositions?TradingAccountId={client.trading_account_id}"
                    async with httpx.AsyncClient() as http_client:
                        res = None
                        for attempt in range(3):
                            res = await http_client.get(url, headers=headers, timeout=20)
                            if res.status_code == 429:
                                logger.warning(f"⚠️ [CONCILIACIÓN] FOREX.com 429 Too Many Requests para {login}. Esperando {(attempt+1)*3}s...")
                                await asyncio.sleep((attempt + 1) * 3)
                                continue
                            break

                        if res is not None and res.status_code == 200:
                            pos_list = res.json().get("OpenPositions", [])
                            logger.info(f"📥 [CONCILIACIÓN] FOREX.com login '{login}': {len(pos_list)} posiciones abiertas recibidas.")
                            for p in pos_list:
                                oid = str(p.get("OrderId"))
                                p_dict = dict(p)
                                p_dict["loginUsuario"] = login
                                p_dict["TradingAccountId"] = client.trading_account_id
                                # Resolver símbolo de forex
                                mid = int(p.get("MarketId") or 0)
                                sym_resuelto = market_to_sym.get(mid) or str(p.get("MarketName") or f"MarketId {mid}").strip()
                                p_dict["symbolResuelto"] = sym_resuelto
                                forex_positions_by_ticket[oid] = p_dict
                        else:
                            logger.error(f"❌ [CONCILIACIÓN] Error HTTP {res.status_code} consultando openpositions para {login}: {res.text}")
                else:
                    logger.error(f"❌ [CONCILIACIÓN] No se pudo obtener TradingAccountId para {login}")
            else:
                logger.error(f"❌ [CONCILIACIÓN] Falló autenticación en FOREX.com para {login}")
        except Exception as e:
            logger.error(f"❌ [CONCILIACIÓN] Excepción consultando FOREX.com para {login}: {e}", exc_info=True)

    # 5. Cruce Transaccional de Conciliación
    # Cuando se filtra por un usuario y un login de bróker es compartido con cuentas de otro usuario
    # (ej. demo FOREX.com compartido entre #2 JCLNMRLS y #12 AAA test), excluir los tickets que SÍ están
    # registrados como OPEN en otra cuenta de ATALAia para no reportarlos como falsos HUERFANO_FOREX.
    other_user_open_tickets = set()
    if idUsuarioFiltro is not None:
        try:
            my_acc_ids = list(cuenta_map.keys())
            if my_acc_ids:
                ids_csv = ",".join(str(int(x)) for x in my_acc_ids)
                ot_rows = dbSession.execute(text(f"""
                    SELECT DISTINCT TRIM(ticketId)
                    FROM trades
                    WHERE status = 'OPEN'
                      AND ticketId IS NOT NULL AND ticketId != ''
                      AND idCuenta NOT IN ({ids_csv})
                """)).fetchall()
                other_user_open_tickets = {str(r[0]).strip() for r in ot_rows if r[0]}
        except Exception as ex_ot:
            logger.debug(f"[CONCILIACIÓN] No se pudo consultar tickets de otros usuarios: {ex_ot}")

    # Identificar todos los tickets involucrados
    all_ticket_keys = set(atalaia_trades_by_ticket.keys()).union(set(forex_positions_by_ticket.keys()))

    reconciled_items = []

    for tk in all_ticket_keys:
        in_atalaia = tk in atalaia_trades_by_ticket
        in_forex = tk in forex_positions_by_ticket

        if not in_atalaia and in_forex and tk in other_user_open_tickets:
            continue

        if in_atalaia and in_forex:
            t = atalaia_trades_by_ticket[tk]
            f = forex_positions_by_ticket[tk]

            dir_a = "BUY" if str(t.get("direction") or "").upper() in ["BUY", "LARGO"] else "SELL"
            dir_f = str(f.get("Direction") or "").upper()
            qty_a = float(t.get("size") or 0.0)
            qty_f = float(f.get("Quantity") or 0.0)
            px_a = float(t.get("entryPrice") or 0.0)
            px_f = float(f.get("Price") or 0.0)
            sym_a = str(t.get("symbol") or "").strip()
            sym_f = str(f.get("symbolResuelto") or "").strip()

            diffs = []
            if dir_a != dir_f:
                diffs.append(f"Dirección difiere: ATALAia={dir_a} vs FOREX={dir_f}")

            trade_tickets = t.get("allTradeTickets", [tk])
            is_multi_chunk = len(trade_tickets) > 1
            if is_multi_chunk:
                forex_trade_qty = sum(float(forex_positions_by_ticket[sub_tk].get("Quantity", 0.0)) for sub_tk in trade_tickets if sub_tk in forex_positions_by_ticket)
                total_trade_qty = float(t.get("size") or 0.0)
                vol_matches = (
                    abs(total_trade_qty - forex_trade_qty) <= 0.001 or
                    abs(total_trade_qty - (forex_trade_qty * 100000.0)) <= 0.01 or
                    abs((total_trade_qty * 100000.0) - forex_trade_qty) <= 0.01
                )
                if vol_matches:
                    qty_a = qty_f  # Coincide con la fracción de este sub-lote
                else:
                    diffs.append(f"Volumen total difiere: ATALAia={total_trade_qty:g} vs FOREX={forex_trade_qty:g}")
            else:
                raw_vol = float(f.get("rawVolume", qty_f))
                # Coincidencia flexible de volumen:
                # 1. Coincidencia directa (mismo número en unidades o lotes)
                # 2. Coincidencia con rawVolume del bróker (en caso de que ATALAia guarde lotes directos)
                # 3. Factor 100,000 (unidades nominales Forex vs lotes)
                vol_matches = (
                    abs(qty_a - qty_f) <= 0.001 or
                    abs(qty_a - raw_vol) <= 0.001 or
                    abs(qty_a - (qty_f * 100000.0)) <= 0.01 or
                    abs((qty_a * 100000.0) - qty_f) <= 0.01 or
                    abs(qty_a - (raw_vol * 100000.0)) <= 0.01 or
                    abs((qty_a * 100000.0) - raw_vol) <= 0.01
                )

                if vol_matches:
                    # Normalizar visualización para que ambos lados muestren la misma magnitud armónica
                    if abs(qty_a - raw_vol) <= 0.001:
                        qty_f = qty_a
                    elif abs(qty_a - (qty_f * 100000.0)) <= 0.01:
                        qty_f = qty_a
                    elif abs((qty_a * 100000.0) - qty_f) <= 0.01:
                        qty_a = qty_f
                else:
                    diffs.append(f"Volumen difiere: ATALAia={qty_a:g} vs FOREX={qty_f:g}")

            if diffs:
                st = "DIFERENCIA"
                det = " | ".join(diffs)
            else:
                st = "MATCH"
                if is_multi_chunk:
                    det = f"Coincidencia exacta (Sub-lote de Trade #{t.get('idTrade')}, total {float(t.get('size') or 0.0):g} u)"
                else:
                    det = "Coincidencia exacta de ticket, símbolo y volumen"

            open_time_str = t.get("openTime").strftime("%Y-%m-%d %H:%M:%S") if isinstance(t.get("openTime"), datetime) else str(t.get("openTime") or "-")
            created_utc_str = str(f.get("CreatedDateTimeUTC") or "-")

            reconciled_items.append({
                "ticketId": tk,
                "idTrade": t.get("idTrade"),
                "idCuenta": t.get("idCuenta"),
                "idUsuario": cuenta_map.get(t.get("idCuenta"), {}).get("idUsuario", 0),
                "strategy": str(t.get("strategy") or "Sin Estrategia").strip(),
                "symbol": sym_a,
                "status": st,
                "detalleDiferencia": det,
                "direccionAtalaia": dir_a,
                "direccionForex": dir_f,
                "lotesAtalaia": qty_a,
                "lotesForex": qty_f,
                "precioAtalaia": px_a,
                "precioForex": px_f,
                "fechaAtalaia": open_time_str,
                "fechaForex": created_utc_str,
                "loginBroker": f.get("loginUsuario", "")
            })

        elif in_atalaia:
            # Huérfano en ATALAia
            t = atalaia_trades_by_ticket[tk]
            dir_a = "BUY" if str(t.get("direction") or "").upper() in ["BUY", "LARGO"] else "SELL"
            qty_a = float(t.get("size") or 0.0)
            px_a = float(t.get("entryPrice") or 0.0)
            sym_a = str(t.get("symbol") or "").strip()
            open_time_str = t.get("openTime").strftime("%Y-%m-%d %H:%M:%S") if isinstance(t.get("openTime"), datetime) else str(t.get("openTime") or "-")

            reconciled_items.append({
                "ticketId": tk,
                "idTrade": t.get("idTrade"),
                "idCuenta": t.get("idCuenta"),
                "idUsuario": cuenta_map.get(t.get("idCuenta"), {}).get("idUsuario", 0),
                "strategy": str(t.get("strategy") or "Sin Estrategia").strip(),
                "symbol": sym_a,
                "status": "HUERFANO_ATALAIA",
                "detalleDiferencia": "Registrada como ABIERTA en ATALAia, pero inexistente o liquidada en FOREX.com",
                "direccionAtalaia": dir_a,
                "direccionForex": "-",
                "lotesAtalaia": qty_a,
                "lotesForex": 0.0,
                "precioAtalaia": px_a,
                "precioForex": 0.0,
                "fechaAtalaia": open_time_str,
                "fechaForex": "-",
                "loginBroker": cuenta_map.get(t.get("idCuenta"), {}).get("loginUsuario", "")
            })

        elif in_forex:
            # Huérfano en FOREX.com
            f = forex_positions_by_ticket[tk]
            login = f.get("loginUsuario", "")
            cuentas_candidatas = cuentas_por_login.get(login, [])
            
            # Asociar a la cuenta candidata del usuario
            if cuentas_candidatas:
                cuenta_asig = cuentas_candidatas[0]
                id_c = cuenta_asig["idCuenta"]
                id_u = cuenta_asig["idUsuario"]
            else:
                id_c = 0
                id_u = 0

            dir_f = str(f.get("Direction") or "").upper()
            qty_f = float(f.get("Quantity") or 0.0)
            px_f = float(f.get("Price") or 0.0)
            sym_f = str(f.get("symbolResuelto") or "").strip()
            created_utc_str = str(f.get("CreatedDateTimeUTC") or "-")

            broker_label = "Excent Capital" if f.get("isExcent") else "FOREX.com"
            reconciled_items.append({
                "ticketId": tk,
                "idTrade": None,
                "idCuenta": id_c,
                "idUsuario": id_u,
                "strategy": "Sin Registrar en ATALAia (Externo)",
                "symbol": sym_f,
                "status": "HUERFANO_FOREX",
                "detalleDiferencia": f"Posición abierta en {broker_label} sin registro correspondiente en ATALAia",
                "direccionAtalaia": "-",
                "direccionForex": dir_f,
                "lotesAtalaia": 0.0,
                "lotesForex": qty_f,
                "precioAtalaia": 0.0,
                "precioForex": px_f,
                "fechaAtalaia": "-",
                "fechaForex": created_utc_str,
                "loginBroker": login
            })

    # Agregar trades sin ticket válido
    for t in atalaia_orphan_trades:
        dir_a = "BUY" if str(t.get("direction") or "").upper() in ["BUY", "LARGO"] else "SELL"
        qty_a = float(t.get("size") or 0.0)
        px_a = float(t.get("entryPrice") or 0.0)
        sym_a = str(t.get("symbol") or "").strip()
        open_time_str = t.get("openTime").strftime("%Y-%m-%d %H:%M:%S") if isinstance(t.get("openTime"), datetime) else str(t.get("openTime") or "-")

        reconciled_items.append({
            "ticketId": t["ticketIdSingle"],
            "idTrade": t.get("idTrade"),
            "idCuenta": t.get("idCuenta"),
            "idUsuario": cuenta_map.get(t.get("idCuenta"), {}).get("idUsuario", 0),
            "strategy": str(t.get("strategy") or "Sin Estrategia").strip(),
            "symbol": sym_a,
            "status": "HUERFANO_ATALAIA",
            "detalleDiferencia": "Trade OPEN en ATALAia sin TicketId de broker asignado",
            "direccionAtalaia": dir_a,
            "direccionForex": "-",
            "lotesAtalaia": qty_a,
            "lotesForex": 0.0,
            "precioAtalaia": px_a,
            "precioForex": 0.0,
            "fechaAtalaia": open_time_str,
            "fechaForex": "-",
            "loginBroker": cuenta_map.get(t.get("idCuenta"), {}).get("loginUsuario", "")
        })

    # 6. Agrupamiento Jerárquico: Usuario -> Cuenta -> Estrategia -> Símbolo -> Posiciones
    def make_kpi():
        return {
            "totalAtalaia": 0,
            "totalForex": 0,
            "totalConciliadas": 0,
            "totalHuerfanasAtalaia": 0,
            "totalHuerfanasForex": 0,
            "totalDiferencias": 0,
            "estado": "CONCILIADO"
        }

    def update_kpi(kpi, st):
        if st == "MATCH":
            kpi["totalAtalaia"] += 1
            kpi["totalForex"] += 1
            kpi["totalConciliadas"] += 1
        elif st == "DIFERENCIA":
            kpi["totalAtalaia"] += 1
            kpi["totalForex"] += 1
            kpi["totalDiferencias"] += 1
            kpi["estado"] = "DISCREPANCIAS"
        elif st == "HUERFANO_ATALAIA":
            kpi["totalAtalaia"] += 1
            kpi["totalHuerfanasAtalaia"] += 1
            kpi["estado"] = "DISCREPANCIAS"
        elif st == "HUERFANO_FOREX":
            kpi["totalForex"] += 1
            kpi["totalHuerfanasForex"] += 1
            kpi["estado"] = "DISCREPANCIAS"

    global_kpi = make_kpi()
    global_kpi["totalCuentas"] = len(cuentas_raw)

    tree_usuarios = {}

    # Pre-poblar todos los usuarios y todas sus cuentas auditadas para que siempre aparezcan
    # aunque no tengan posiciones abiertas activas (cuentas planas / conciliadas en 0)
    for uid, u_info in user_cuentas_map.items():
        tree_usuarios[uid] = {
            "idUsuario": uid,
            "nombre": u_info["nombre"],
            "email": u_info["email"],
            "kpis": make_kpi(),
            "cuentasDict": {}
        }
        for c_dict in u_info["cuentas"]:
            idc = c_dict["idCuenta"]
            tree_usuarios[uid]["cuentasDict"][idc] = {
                "idCuenta": idc,
                "nombreCuenta": c_dict["nombreCuenta"],
                "brokerLogin": c_dict.get("loginUsuario", ""),
                "kpis": make_kpi(),
                "estrategiasDict": {}
            }

    for item in reconciled_items:
        uid = item["idUsuario"]
        idc = item["idCuenta"]
        strat = item["strategy"]
        sym = item["symbol"]
        st = item["status"]

        update_kpi(global_kpi, st)

        # Usuario
        if uid not in tree_usuarios:
            u_info = user_cuentas_map.get(uid, {"nombre": f"Usuario #{uid}", "email": ""})
            tree_usuarios[uid] = {
                "idUsuario": uid,
                "nombre": u_info["nombre"],
                "email": u_info["email"],
                "kpis": make_kpi(),
                "cuentasDict": {}
            }
        u_node = tree_usuarios[uid]
        update_kpi(u_node["kpis"], st)

        # Cuenta
        if idc not in u_node["cuentasDict"]:
            c_info = cuenta_map.get(idc, {"nombreCuenta": f"Cuenta #{idc}", "loginUsuario": item.get("loginBroker", "")})
            u_node["cuentasDict"][idc] = {
                "idCuenta": idc,
                "nombreCuenta": c_info["nombreCuenta"],
                "brokerLogin": c_info.get("loginUsuario", ""),
                "kpis": make_kpi(),
                "estrategiasDict": {}
            }
        c_node = u_node["cuentasDict"][idc]
        update_kpi(c_node["kpis"], st)

        # Estrategia
        if strat not in c_node["estrategiasDict"]:
            c_node["estrategiasDict"][strat] = {
                "estrategia": strat,
                "kpis": make_kpi(),
                "simbolosDict": {}
            }
        e_node = c_node["estrategiasDict"][strat]
        update_kpi(e_node["kpis"], st)

        # Símbolo
        if sym not in e_node["simbolosDict"]:
            e_node["simbolosDict"][sym] = {
                "symbol": sym,
                "kpis": make_kpi(),
                "posiciones": []
            }
        s_node = e_node["simbolosDict"][sym]
        update_kpi(s_node["kpis"], st)

        # Posición
        s_node["posiciones"].append(item)

    # Convertir diccionarios internos a listas ordenadas
    usuarios_list = []
    for uid, u_val in tree_usuarios.items():
        cuentas_list = []
        for idc, c_val in u_val["cuentasDict"].items():
            estrategias_list = []
            for strat, e_val in c_val["estrategiasDict"].items():
                simbolos_list = []
                for sym, s_val in e_val["simbolosDict"].items():
                    # Ordenar posiciones por estado (discrepancias primero, luego conciliadas)
                    s_val["posiciones"].sort(key=lambda x: (0 if x["status"] != "MATCH" else 1, str(x["ticketId"])))
                    simbolos_list.append({
                        "symbol": s_val["symbol"],
                        "kpis": s_val["kpis"],
                        "posiciones": s_val["posiciones"]
                    })
                # Ordenar símbolos: primero los que tienen discrepancias
                simbolos_list.sort(key=lambda s: (0 if s["kpis"]["estado"] == "DISCREPANCIAS" else 1, s["symbol"]))
                estrategias_list.append({
                    "estrategia": e_val["estrategia"],
                    "kpis": e_val["kpis"],
                    "simbolos": simbolos_list
                })
            estrategias_list.sort(key=lambda e: (0 if e["kpis"]["estado"] == "DISCREPANCIAS" else 1, e["estrategia"]))
            cuentas_list.append({
                "idCuenta": c_val["idCuenta"],
                "nombreCuenta": c_val["nombreCuenta"],
                "brokerLogin": c_val["brokerLogin"],
                "kpis": c_val["kpis"],
                "estrategias": estrategias_list
            })
        cuentas_list.sort(key=lambda c: (0 if c["kpis"]["estado"] == "DISCREPANCIAS" else 1, c["idCuenta"]))
        usuarios_list.append({
            "idUsuario": u_val["idUsuario"],
            "nombre": u_val["nombre"],
            "email": u_val["email"],
            "kpis": u_val["kpis"],
            "cuentas": cuentas_list
        })
    usuarios_list.sort(key=lambda u: (0 if u["kpis"]["estado"] == "DISCREPANCIAS" else 1, u["idUsuario"]))

    global_kpi["estadoGlobal"] = "DISCREPANCIAS" if (global_kpi["totalHuerfanasAtalaia"] > 0 or global_kpi["totalHuerfanasForex"] > 0 or global_kpi["totalDiferencias"] > 0) else "CONCILIADO"

    logger.info(f"✅ [CONCILIACIÓN] Finalizada: {global_kpi['totalConciliadas']} Match, "
                f"{global_kpi['totalHuerfanasAtalaia']} Huérfanas ATALAia, "
                f"{global_kpi['totalHuerfanasForex']} Huérfanas FOREX, "
                f"{global_kpi['totalDiferencias']} Diferencias.")

    return {
        "status": "success",
        "timestamp": now_str,
        "kpis": global_kpi,
        "usuarios": usuarios_list
    }


async def conciliarHuerfanaManual(
    dbSession: Session,
    idCuenta: int,
    idTrade: Optional[int] = None,
    ticketId: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Concilia manualmente una posición huérfana de ATALAia (o todas las huérfanas de BD de una cuenta)
    verificando en vivo que NO esté abierta en el bróker, obteniendo precio/PnL real de cierre del historial
    del bróker (FOREX.com o Excent Capital), cerrando el registro en `trades` y restaurando
    atómicamente `margin_used + pnl` en `cuenta.Capital`.
    """
    if not idCuenta or int(idCuenta) <= 0:
        return {"status": "error", "message": "Cuenta inválida."}

    cta_row = dbSession.execute(text("""
        SELECT c.idCuenta, c.Nombre AS nombreCuenta, c.Capital,
               bc.loginUsuario, bc.tokenAcceso, bc.idBroker,
               b.nombre AS nombreBroker, bc.Apikey, bc.Servidor
        FROM cuenta c
        JOIN brokercuenta bc ON bc.idCuenta = c.idCuenta AND bc.activo = 1
        JOIN broker b ON bc.idBroker = b.idBroker
        WHERE c.idCuenta = :idc
        LIMIT 1
    """), {"idc": int(idCuenta)}).mappings().first()

    if not cta_row:
        return {"status": "error", "message": f"Cuenta #{idCuenta} no tiene conexión activa de bróker."}

    if idTrade:
        open_trades = dbSession.execute(text("""
            SELECT idTrade, idCuenta, strategy, symbol, direction, size, entryPrice,
                   COALESCE(margin_used, 0) AS margin_used, ticketId
            FROM trades
            WHERE idCuenta = :idc AND idTrade = :idt AND status = 'OPEN'
        """), {"idc": int(idCuenta), "idt": int(idTrade)}).mappings().fetchall()
    else:
        open_trades = dbSession.execute(text("""
            SELECT idTrade, idCuenta, strategy, symbol, direction, size, entryPrice,
                   COALESCE(margin_used, 0) AS margin_used, ticketId
            FROM trades
            WHERE idCuenta = :idc AND status = 'OPEN'
            ORDER BY idTrade ASC
        """), {"idc": int(idCuenta)}).mappings().fetchall()

    if not open_trades:
        return {
            "status": "success",
            "reconciledCount": 0,
            "message": "No hay operaciones abiertas pendientes de conciliar para esta selección."
        }

    broker_name = str(cta_row.get("nombreBroker") or "").upper()
    is_excent = "EXCENT" in broker_name
    login_u = str(cta_row.get("loginUsuario") or "").strip()
    token_p = str(cta_row.get("tokenAcceso") or "").strip()

    live_ids = set()
    forex_history_map: Dict[str, Dict[str, Any]] = {}
    excent_client: Optional[ExcentClient] = None

    try:
        if is_excent:
            excent_client = ExcentClient(username=login_u, password=token_p)
            ok = await excent_client.authenticateUser()
            if not ok or not excent_client.accountUuid:
                return {"status": "error", "message": "No se pudo autenticar con Excent Capital para verificar posiciones."}
            open_pos = await excent_client.getOpenPositions(excent_client.accountUuid)
            live_ids = {str(p.get("uuid") or "").strip() for p in (open_pos or []) if p.get("uuid")}
        else:
            api_key = str(cta_row.get("Apikey") or "").strip()
            fx = ForexClient(username=login_u, password=token_p, app_key=api_key or None)
            auth_ok = await fx.authenticate()
            if not auth_ok:
                return {"status": "error", "message": "No se pudo autenticar con FOREX.com para verificar posiciones."}
            info_ok = await fx.get_account_info()
            if not info_ok or not fx.trading_account_id:
                return {"status": "error", "message": "No se pudo obtener TradingAccountId en FOREX.com."}
            headers = {"UserName": fx.username, "Session": fx.session_token}
            async with httpx.AsyncClient() as http_client:
                open_url = f"{fx.api_url}/order/openpositions?TradingAccountId={fx.trading_account_id}"
                res_open = await http_client.get(open_url, headers=headers, timeout=20)
                if res_open.status_code != 200:
                    return {"status": "error", "message": f"Error HTTP {res_open.status_code} consultando posiciones abiertas en FOREX.com."}
                for p in (res_open.json().get("OpenPositions") or []):
                    oid = str(p.get("OrderId") or "").strip()
                    if oid:
                        live_ids.add(oid)

                # Consultar historial reciente (últimas 200 operaciones cerradas)
                try:
                    hist_url = f"{fx.api_url}/order/tradehistory?TradingAccountId={fx.trading_account_id}&MaxResults=200"
                    res_hist = await http_client.get(hist_url, headers=headers, timeout=20)
                    if res_hist.status_code == 200:
                        for h in (res_hist.json().get("TradeHistory") or []):
                            for key_id in (h.get("OrderId"), h.get("OriginalOrderId"), h.get("ParentOrderId")):
                                if key_id:
                                    forex_history_map[str(key_id).strip()] = h
                except Exception as ex_h:
                    logger.warning(f"⚠️ [CONCILIACIÓN MANUAL] Error consultando TradeHistory FOREX.com: {ex_h}")
    except Exception as ex_b:
        logger.error(f"❌ [CONCILIACIÓN MANUAL] Error consultando bróker cuenta #{idCuenta}: {ex_b}", exc_info=True)
        return {"status": "error", "message": f"Error consultando el bróker: {ex_b}"}

    reconciled_details = []
    skipped_live = []
    total_pnl = 0.0
    total_margin = 0.0
    now_dt = datetime.now()

    for tr in open_trades:
        tid = str(tr.get("ticketId") or "").strip()
        if tid and tid in live_ids:
            skipped_live.append(f"#{tr['idTrade']} ({tr['symbol']} · Ticket {tid})")
            continue

        exit_px = float(tr.get("entryPrice") or 0.0)
        realised_pnl = 0.0
        source_lbl = "sin historial reciente (cerrado a breakeven/0)"

        if is_excent and excent_client and tid:
            try:
                cres = await excent_client.fetchClosedPositionResult(tid)
                if cres and (cres.get("fill_price") is not None or cres.get("pnl") is not None):
                    if cres.get("fill_price") is not None:
                        exit_px = float(cres["fill_price"])
                    if cres.get("pnl") is not None:
                        realised_pnl = round(float(cres["pnl"]), 2)
                    source_lbl = "historial Excent Capital"
            except Exception as ex_ec:
                logger.warning(f"⚠️ [CONCILIACIÓN MANUAL] Excent history #{tr['idTrade']}: {ex_ec}")
        elif (not is_excent) and tid and tid in forex_history_map:
            h = forex_history_map[tid]
            if h.get("Price") is not None:
                exit_px = float(h["Price"])
            if h.get("RealisedPnl") is not None:
                realised_pnl = round(float(h["RealisedPnl"]), 2)
            source_lbl = "TradeHistory FOREX.com"

        upd = dbSession.execute(text("""
            UPDATE trades
            SET status = 'CLOSED',
                exitPrice = :epx,
                pnl = :pnl,
                closeTime = :ct
            WHERE idTrade = :idt AND status = 'OPEN'
        """), {
            "epx": exit_px,
            "pnl": realised_pnl,
            "ct": now_dt,
            "idt": int(tr["idTrade"]),
        })
        if upd.rowcount == 1:
            margin_rel = float(tr.get("margin_used") or 0.0)
            delta_cap = round(margin_rel + realised_pnl, 2)
            dbSession.execute(text("""
                UPDATE cuenta
                SET Capital = ROUND(COALESCE(Capital, 0) + :delta, 2)
                WHERE idCuenta = :idc
            """), {"delta": delta_cap, "idc": int(idCuenta)})
            total_pnl += realised_pnl
            total_margin += margin_rel
            reconciled_details.append({
                "idTrade": int(tr["idTrade"]),
                "symbol": str(tr.get("symbol") or ""),
                "ticketId": tid,
                "exitPrice": exit_px,
                "pnl": realised_pnl,
                "marginReleased": round(margin_rel, 2),
                "source": source_lbl,
            })

    dbSession.commit()

    new_cap_row = dbSession.execute(
        text("SELECT Capital FROM cuenta WHERE idCuenta = :idc"), {"idc": int(idCuenta)}
    ).fetchone()
    new_capital = round(float(new_cap_row[0] or 0.0), 2) if new_cap_row else 0.0

    if not reconciled_details and skipped_live:
        return {
            "status": "warning",
            "reconciledCount": 0,
            "newCapital": new_capital,
            "message": f"La(s) posición(es) siguen ABIERTAS en el bróker y no se cerraron: {', '.join(skipped_live)}."
        }

    msg = (
        f"Conciliación manual completada en {cta_row['nombreCuenta']}: "
        f"{len(reconciled_details)} operación(es) cerrada(s), "
        f"PnL {total_pnl:+.2f} USD, margen liberado ${total_margin:,.2f} USD. "
        f"Nuevo capital: ${new_capital:,.2f} USD."
    )
    logger.info(f"🤝 [CONCILIACIÓN MANUAL] {msg}")
    return {
        "status": "success",
        "reconciledCount": len(reconciled_details),
        "totalPnl": round(total_pnl, 2),
        "totalMarginReleased": round(total_margin, 2),
        "newCapital": new_capital,
        "details": reconciled_details,
        "skippedLive": skipped_live,
        "message": msg,
    }


def _infer_account_and_strategy_for_broker_orphan(
    dbSession,
    default_cid: int,
    symbol: str,
    direction: str,
    size: float,
    entry_px: float,
    ticket_id: str,
) -> Dict[str, Any]:
    """
    Antes de insertar un huérfano del bróker como CONCILIACION / SYNC_BROKER,
    busca a qué cuenta (dentro del mismo login de bróker) y a qué estrategia
    real pertenece:
      1) Trade hermano en `trades` (mismo login de bróker, mismo símbolo y dirección,
         ticket cercano o precio/hora cercana, priorizando coincidencia exacta de tamaño).
      2) Estrategia única activa (`operar=1`) para ese símbolo en la cuenta.
      3) Fallback seguro: `default_cid`, `strategy='CONCILIACION'`, `setup='SYNC_BROKER'`.
    """
    fallback = {
        "idCuenta": int(default_cid),
        "strategy": "CONCILIACION",
        "setup": "SYNC_BROKER",
        "intervalo": None,
        "reason": "Sin coincidencia única (asignado a CONCILIACION)",
    }
    sym_clean = str(symbol or "").replace("/", "").strip().upper()
    if not sym_clean:
        return fallback

    # 0. Obtener todas las cuentas activas que comparten el mismo loginUsuario en brokercuenta
    try:
        login_row = dbSession.execute(text("""
            SELECT loginUsuario FROM brokercuenta
            WHERE idCuenta = :idc AND activo = 1
            LIMIT 1
        """), {"idc": int(default_cid)}).fetchone()
        same_login_cids = [int(default_cid)]
        if login_row and login_row[0]:
            c_rows = dbSession.execute(text("""
                SELECT DISTINCT bc.idCuenta
                FROM brokercuenta bc
                JOIN cuenta c ON c.idCuenta = bc.idCuenta
                WHERE bc.loginUsuario = :lg AND bc.activo = 1
                  AND c.Activo = 1 AND COALESCE(c.Concentradora, 0) = 0
            """), {"lg": str(login_row[0]).strip()}).fetchall()
            if c_rows:
                same_login_cids = [int(r[0]) for r in c_rows]
    except Exception:
        same_login_cids = [int(default_cid)]

    cids_sql = ",".join(str(x) for x in same_login_cids)
    tik_num = int(ticket_id) if str(ticket_id).isdigit() else None

    # 1. Buscar trade hermano reciente en las cuentas que comparten el mismo login de bróker
    try:
        sib_rows = dbSession.execute(text(f"""
            SELECT idTrade, idCuenta, strategy, setup, intervalo, size, entryPrice, ticketId, openTime
            FROM trades
            WHERE idCuenta IN ({cids_sql})
              AND UPPER(REPLACE(symbol, '/', '')) = :sc
              AND UPPER(COALESCE(direction, '')) = :dir
              AND UPPER(TRIM(COALESCE(strategy, ''))) NOT IN ('CONCILIACION', 'DEPÓSITO', 'DEPOSITO', 'RETIRO', '')
              AND openTime >= DATE_SUB(NOW(), INTERVAL 72 HOUR)
            ORDER BY idTrade DESC
            LIMIT 30
        """), {"sc": sym_clean, "dir": str(direction or "").upper()}).mappings().fetchall()

        best_sib = None
        best_score = -1.0
        for sr in sib_rows:
            score = 0.0
            sr_tik = str(sr.get("ticketId") or "").strip()
            if tik_num is not None and sr_tik.isdigit():
                tdiff = abs(int(sr_tik) - tik_num)
                if tdiff <= 20:
                    score += 60.0
                elif tdiff <= 200:
                    score += 35.0
                elif tdiff <= 2000:
                    score += 15.0
            sr_sz = float(sr.get("size") or 0.0)
            if size > 0 and sr_sz > 0 and abs(sr_sz - size) <= max(0.01, size * 0.05):
                score += 35.0
            sr_px = float(sr.get("entryPrice") or 0.0)
            if entry_px > 0 and sr_px > 0:
                px_diff_pct = abs(sr_px - entry_px) / entry_px * 100.0
                if px_diff_pct <= 0.15:
                    score += 30.0
                elif px_diff_pct <= 0.50:
                    score += 15.0
            if int(sr["idCuenta"]) == int(default_cid):
                score += 5.0
            if score > best_score:
                best_score = score
                best_sib = sr

        if best_sib is not None and best_score >= 60.0:
            return {
                "idCuenta": int(best_sib["idCuenta"]),
                "strategy": str(best_sib["strategy"]).strip(),
                "setup": str(best_sib.get("setup") or symbol).strip(),
                "intervalo": best_sib.get("intervalo"),
                "reason": f"Emparejado con trade hermano #{best_sib['idTrade']} ({best_sib['strategy']}, score={best_score:.0f})",
            }
    except Exception as exc_sib:
        logger.debug(f"[Conciliacion] Error buscando trade hermano para {symbol}: {exc_sib}")

    # 2. Buscar estrategia única activa (operar=1) para ese símbolo en default_cid
    strat_tables = [
        ("RIDER", "userCART"),
        ("SNIPER", "userSNIPER"),
        ("BREAKOUT", "userBREAKOUT"),
        ("SILVERBULLET", "userSILVERBULLET"),
        ("QTREND", "userQTREND"),
        ("ICHIMOKU", "userICHIMOKU"),
        ("VWAP", "userVWAP"),
        ("PATRON4H", "userPATRON4H"),
        ("SPEEDBOT", "userSPEEDBOT"),
        ("SWING4H", "userSWING4H"),
        ("PENDULUM", "userPENDULUM"),
        ("SWEEP", "userSWEEP"),
        ("FIBONACCI", "userFIBONACCI"),
    ]
    active_matches = []
    for st_name, tbl in strat_tables:
        try:
            row = dbSession.execute(text(f"""
                SELECT Temporalidad FROM `{tbl}`
                WHERE idCuenta = :idc AND operar = 1 AND COALESCE(borrado, 0) = 0
                  AND UPPER(REPLACE(symbol, '/', '')) = :sc
                LIMIT 1
            """), {"idc": int(default_cid), "sc": sym_clean}).fetchone()
            if row:
                active_matches.append((st_name, row[0]))
        except Exception:
            continue

    if len(active_matches) == 1:
        st_name, tf_val = active_matches[0]
        return {
            "idCuenta": int(default_cid),
            "strategy": st_name,
            "setup": symbol,
            "intervalo": tf_val,
            "reason": f"Única estrategia activa para {symbol} en Cuenta #{default_cid} ({st_name})",
        }

    return fallback


async def corregirHuerfanasAutomatico(
    dbSession: Session,
    idCuenta: Optional[int] = None,
    idUsuario: Optional[int] = None,
    idTrade: Optional[int] = None,
    ticketId: Optional[str] = None,
    statusPos: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Corrige automáticamente posiciones huérfanas y discrepancias entre ATALAia y el bróker
    (FOREX.com / Excent Capital), igual que una corrección manual asistida:
      - HUERFANO_ATALAIA: verifica cierre en el bróker, consulta precio/PnL real del historial
        (TradeHistory FOREX.com o fetchClosedPositionResult Excent Capital), cierra en `trades`
        y devuelve atómicamente `margin_used + pnl` a `cuenta.Capital`.
      - HUERFANO_FOREX: verifica que el ticket no pertenezca a otra cuenta del mismo login y,
        si falta en ATALAia, lo registra en `trades` (status='OPEN', strategy='CONCILIACION')
        para cuadrar BD con la posición real abierta en el bróker.
      - DIFERENCIA: sincroniza dirección y volumen en `trades` con la fuente de verdad del bróker.
    """
    from middleware.utils.communications import alertaInmediata

    # 1. Ejecutar auditoría en vivo para conocer el estado exacto actual
    audit = await obtenerConciliacionPosiciones(dbSession, idUsuarioFiltro=idUsuario)
    usuarios_list = audit.get("usuarios") or []

    # Mapeo rápido de cuentas -> posiciones con discrepancia filtradas por los parámetros solicitados
    cuentas_objetivo: Dict[int, Dict[str, Any]] = {}
    for u in usuarios_list:
        for c in (u.get("cuentas") or []):
            cid = int(c.get("idCuenta") or 0)
            if idCuenta and cid != int(idCuenta):
                continue
            discs = []
            for e in (c.get("estrategias") or []):
                for s in (e.get("simbolos") or []):
                    for p in (s.get("posiciones") or []):
                        st = str(p.get("status") or "MATCH")
                        if st == "MATCH":
                            continue
                        if statusPos and st != statusPos:
                            continue
                        if idTrade and p.get("idTrade") != int(idTrade):
                            continue
                        if ticketId and str(ticketId).strip() not in ("", "-") and str(p.get("ticketId") or "").strip() != str(ticketId).strip():
                            continue
                        discs.append({**p, "estrategia": e.get("estrategia") or "CONCILIACION"})
            if discs:
                cuentas_objetivo[cid] = {
                    "idCuenta": cid,
                    "nombreCuenta": c.get("nombreCuenta") or f"Cuenta #{cid}",
                    "discrepancias": discs,
                }

    if not cuentas_objetivo:
        return {
            "status": "success",
            "corregidas": 0,
            "resumen": [],
            "message": "No se encontraron posiciones huérfanas o discrepancias pendientes para corregir."
        }

    # Cargar tickets OPEN de todas las cuentas para evitar duplicar tickets de logins compartidos
    all_open_tickets = {
        str(r[0]).strip()
        for r in dbSession.execute(text("SELECT ticketId FROM trades WHERE status = 'OPEN' AND ticketId IS NOT NULL")).fetchall()
        if r[0]
    }

    total_corregidas = 0
    total_pnl = 0.0
    total_margin_rel = 0.0
    resumen_items: List[str] = []

    for cid, cinfo in cuentas_objetivo.items():
        nombre_cta = cinfo["nombreCuenta"]
        discs = cinfo["discrepancias"]

        # A) Corregir HUERFANO_ATALAIA de esta cuenta usando conciliarHuerfanaManual (reusa historial FOREX/Excent)
        at_orphans = [d for d in discs if d.get("status") == "HUERFANO_ATALAIA"]
        if at_orphans:
            if len(at_orphans) == 1 and idTrade:
                res_m = await conciliarHuerfanaManual(dbSession, cid, idTrade=int(idTrade), ticketId=ticketId)
            else:
                res_m = await conciliarHuerfanaManual(dbSession, cid, idTrade=None, ticketId=None)
            rc = int(res_m.get("reconciledCount") or 0)
            if rc > 0:
                total_corregidas += rc
                total_pnl += float(res_m.get("totalPnl") or 0.0)
                total_margin_rel += float(res_m.get("totalMarginReleased") or 0.0)
                for det in (res_m.get("details") or []):
                    resumen_items.append(
                        f"[{nombre_cta}] Cerrado huérfano BD #{det['idTrade']} ({det['symbol']} · Ticket {det['ticketId']}) "
                        f"a {det['exitPrice']} | PnL {det['pnl']:+.2f} USD | Margen +${det['marginReleased']:,.2f} ({det['source']})"
                    )

        # B) Corregir HUERFANO_FOREX (posiciones en bróker sin registro OPEN en ATALAia)
        fx_orphans = [d for d in discs if d.get("status") == "HUERFANO_FOREX"]
        if fx_orphans:
            dbSession.execute(text("INSERT IGNORE INTO strategyconfig (strategy, enabled) VALUES ('CONCILIACION', 0)"))
        for d in fx_orphans:
            tid = str(d.get("ticketId") or "").strip()
            if not tid or tid == "-" or tid in all_open_tickets:
                continue
            sym = str(d.get("symbol") or "").strip()
            dir_fx = str(d.get("direccionForex") or "BUY").strip().upper()
            dir_bd = "LARGO" if dir_fx in ("BUY", "LARGO", "LONG") else "CORTO"
            lotes_fx = float(d.get("lotesForex") or 0.0)
            px_fx = float(d.get("precioForex") or 0.0)
            now_dt = datetime.now()
            inferred = _infer_account_and_strategy_for_broker_orphan(
                dbSession=dbSession,
                default_cid=cid,
                symbol=sym,
                direction=dir_bd,
                size=lotes_fx,
                entry_px=px_fx,
                ticket_id=tid,
            )
            target_cid = int(inferred["idCuenta"])
            target_strat = str(inferred["strategy"])
            target_setup = str(inferred["setup"])
            target_tf = inferred.get("intervalo")
            dbSession.execute(text("""
                INSERT INTO trades (
                    idCuenta, strategy, setup, symbol, direction,
                    size, entryPrice, status, openTime, candleTime,
                    intervalo, ticketId, margin_used, pnl
                ) VALUES (
                    :idc, :strat, :setup, :sym, :dir,
                    :sz, :px, 'OPEN', :ot, :ot,
                    :tf, :tid, 0.0, 0.0
                )
            """), {
                "idc": target_cid,
                "strat": target_strat,
                "setup": target_setup,
                "sym": sym,
                "dir": dir_bd,
                "sz": lotes_fx,
                "px": px_fx,
                "ot": now_dt,
                "tf": target_tf,
                "tid": tid,
            })
            all_open_tickets.add(tid)
            total_corregidas += 1
            resumen_items.append(
                f"[Cuenta #{target_cid}] Sincronizado huérfano Bróker Ticket #{tid} ({sym} {dir_bd} {lotes_fx} @ {px_fx}) -> {target_strat} ({inferred['reason']})."
            )

        # C) Corregir DIFERENCIA (sincronizar dirección y lotes de BD con el bróker)
        dif_items = [d for d in discs if d.get("status") == "DIFERENCIA" and d.get("idTrade")]
        for d in dif_items:
            idt = int(d["idTrade"])
            dir_fx = str(d.get("direccionForex") or "BUY").strip().upper()
            dir_bd = "LARGO" if dir_fx in ("BUY", "LARGO", "LONG") else "CORTO"
            lotes_fx = float(d.get("lotesForex") or 0.0)
            if lotes_fx > 0:
                upd = dbSession.execute(text("""
                    UPDATE trades
                    SET size = :sz, direction = :dir
                    WHERE idTrade = :idt AND idCuenta = :idc AND status = 'OPEN'
                """), {"sz": lotes_fx, "dir": dir_bd, "idt": idt, "idc": cid})
                if upd.rowcount == 1:
                    total_corregidas += 1
                    resumen_items.append(
                        f"[{nombre_cta}] Ajustada diferencia Trade #{idt} ({d.get('symbol')}): {dir_bd} · {lotes_fx} lotes (igualado al bróker)."
                    )

        dbSession.commit()

    if total_corregidas == 0:
        return {
            "status": "warning",
            "corregidas": 0,
            "resumen": resumen_items,
            "message": "No fue posible aplicar correcciones automáticas (las posiciones pueden seguir abiertas o pertenecer a otra cuenta del mismo login)."
        }

    msg = (
        f"Corrección completada: {total_corregidas} posición(es) conciliada(s). "
        f"PnL realizado: {total_pnl:+.2f} USD | Margen liberado: ${total_margin_rel:,.2f} USD."
    )
    logger.info(f"✅ [CORRECCIÓN HUÉRFANAS] {msg} | Detalle: {resumen_items}")

    # Notificar resumen breve por Telegram al administrador como bitácora
    try:
        admin_acc = dbSession.execute(text("""
            SELECT c.idCuenta
            FROM cuenta c
            JOIN usuarioCuenta uc ON uc.idCuenta = c.idCuenta AND uc.activo = 1
            JOIN usuario u ON u.idUsuario = uc.idUsuario
            WHERE u.esAdmin = 1 AND c.Activo = 1
            ORDER BY c.idCuenta ASC
            LIMIT 1
        """)).fetchone()
        admin_acc_id = int(admin_acc[0]) if admin_acc else 2
        bullets = "\n".join(f"• {x}" for x in resumen_items[:12])
        if len(resumen_items) > 12:
            bullets += f"\n• ... y {len(resumen_items) - 12} más"
        tg_msg = (
            f"🤝 <b>CORRECCIÓN AUTOMÁTICA DE HUÉRFANAS · ATALA.ia</b>\n"
            f"━━━━━━━━━━━━━━━━━\n"
            f"✅ <b>Corregidas:</b> {total_corregidas}\n"
            f"💵 <b>PnL Realizado:</b> {total_pnl:+.2f} USD\n"
            f"🔓 <b>Margen Liberado:</b> ${total_margin_rel:,.2f} USD\n"
            f"{bullets}"
        )
        await alertaInmediata(admin_acc_id, tg_msg, prioridad=False)
    except Exception as ex_tg:
        logger.debug(f"[CORRECCIÓN HUÉRFANAS] Telegram log skip: {ex_tg}")

    return {
        "status": "success",
        "corregidas": total_corregidas,
        "totalPnl": round(total_pnl, 2),
        "totalMarginReleased": round(total_margin_rel, 2),
        "resumen": resumen_items,
        "message": msg,
    }


async def solicitarCorreccionHuerfana(
    dbSession: Session,
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Envía una solicitud de corrección de posición huérfana/discrepancia al administrador vía Telegram.
    """
    from middleware.utils.communications import alertaInmediata

    solicitante = str(payload.get("usuarioSolicitante") or "Usuario").strip()
    id_cuenta = int(payload.get("idCuenta") or 0)
    nombre_cuenta = str(payload.get("nombreCuenta") or f"Cuenta #{id_cuenta}").strip()
    estrategia = str(payload.get("estrategia") or "-").strip()
    symbol = str(payload.get("symbol") or "-").strip()
    ticket_id = str(payload.get("ticketId") or "-").strip()
    id_trade = payload.get("idTrade")
    status_pos = str(payload.get("status") or "DISCREPANCIA").strip()
    dir_at = str(payload.get("direccionAtalaia") or "-").strip()
    dir_fx = str(payload.get("direccionForex") or "-").strip()
    lotes_at = payload.get("lotesAtalaia", 0)
    lotes_fx = payload.get("lotesForex", 0)
    detalle = str(payload.get("detalleDiferencia") or "").strip()
    nota = str(payload.get("nota") or "").strip()

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    msg_html = (
        f"🤝 <b>SOLICITUD DE CORRECCIÓN · CONCILIACIÓN ATALA.ia</b>\n"
        f"━━━━━━━━━━━━━━━━━\n"
        f"👤 <b>Solicitante:</b> {solicitante}\n"
        f"🏦 <b>Cuenta:</b> #{id_cuenta} · {nombre_cuenta}\n"
        f"🎯 <b>Estrategia:</b> {estrategia}\n"
        f"📈 <b>Emisora:</b> {symbol}\n"
        f"⚠️ <b>Estado:</b> {status_pos}\n"
        f"🎫 <b>Ticket Bróker:</b> {ticket_id}\n"
        f"🔢 <b># Trade ATALAia:</b> {id_trade if id_trade else '-'}\n"
        f"↕️ <b>Dirección (BD/Bróker):</b> {dir_at} / {dir_fx}\n"
        f"📦 <b>Lotes (BD/Bróker):</b> {lotes_at} / {lotes_fx}\n"
        f"📝 <b>Diagnóstico:</b> {detalle or 'Discrepancia detectada en conciliación'}\n"
    )
    if nota:
        msg_html += f"💬 <b>Nota del usuario:</b> {nota}\n"
    msg_html += f"🕒 <b>Fecha:</b> {now_str}"

    # Enviar al administrador principal (cuenta #2 JCLNMRLS de Jaime Colin, admin) y a la cuenta afectada si es distinta
    sent_targets = []
    try:
        admin_acc = dbSession.execute(text("""
            SELECT c.idCuenta
            FROM cuenta c
            JOIN usuarioCuenta uc ON uc.idCuenta = c.idCuenta AND uc.activo = 1
            JOIN usuario u ON u.idUsuario = uc.idUsuario
            WHERE u.esAdmin = 1 AND c.Activo = 1
            ORDER BY c.idCuenta ASC
            LIMIT 1
        """)).fetchone()
        admin_acc_id = int(admin_acc[0]) if admin_acc else 2
        await alertaInmediata(admin_acc_id, msg_html, prioridad=True)
        sent_targets.append(admin_acc_id)
    except Exception as ex_adm:
        logger.warning(f"⚠️ [SOLICITUD CORRECCIÓN] Error notificando admin Telegram: {ex_adm}")

    logger.info(
        f"📩 [SOLICITUD CORRECCIÓN] Solicitante={solicitante} | Cuenta #{id_cuenta} ({nombre_cuenta}) | "
        f"{estrategia} {symbol} | Ticket={ticket_id} | idTrade={id_trade} | Status={status_pos} | Notificados={sent_targets}"
    )

    return {
        "status": "success",
        "message": f"Solicitud de corrección enviada al administrador por Telegram (Ticket {ticket_id} · {symbol}).",
        "timestamp": now_str,
    }
