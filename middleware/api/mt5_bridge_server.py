"""
Servidor puente (Bridge) para MetaTrader 5 ejecutado bajo Wine.
Expone la API de MT5 a través de HTTP JSON en localhost:8005 para que
el Python nativo de Linux pueda consultar tasas, órdenes y cuenta.
"""
import os
import sys
import time
import json
import logging
import threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from datetime import datetime
import pandas as pd
import pytz

try:
    import MetaTrader5 as mt5
except ImportError:
    mt5 = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("MT5Bridge")

mt5_lock = threading.Lock()
_cached_server_offset = 7200
_cached_server_offset_ts = 0.0
_SERVER_OFFSET_TTL_SEC = 300.0


def get_mt5_server_offset_locked(requested_symbol=None):
    """
    Calcula el desfase horario real (segundos respecto a UTC) del servidor MT5.
    Usa símbolos 24/7 (cripto) como referencia prioritaria y exige que el tick sea
    fresco (residuo <= 10 min de una hora entera y dentro de [-12h, +14h]), evitando
    que un tick congelado de viernes/festivo o mercado cerrado desplace el historial.
    Debe invocarse con `mt5_lock` adquirido.
    """
    global _cached_server_offset, _cached_server_offset_ts
    now_mono = time.time()
    if _cached_server_offset_ts > 0 and (now_mono - _cached_server_offset_ts) < _SERVER_OFFSET_TTL_SEC:
        return _cached_server_offset

    now_utc_ts = datetime.now(pytz.utc).timestamp()
    candidates = ["Bitcoin", "Ethereum", "BTCUSD", "ETHUSD"]
    if requested_symbol and requested_symbol not in candidates:
        candidates.append(requested_symbol)
    if "EURUSD" not in candidates:
        candidates.append("EURUSD")

    for sym in candidates:
        try:
            mt5.symbol_select(sym, True)
            t = mt5.symbol_info_tick(sym)
            if not t or not t.time:
                continue
            diff = float(t.time) - now_utc_ts
            # El offset horario real de cualquier servidor MT5 está en [-12h, +14h]
            if diff < -12 * 3600 or diff > 14 * 3600:
                continue
            rounded = int(round(diff / 3600.0) * 3600)
            # Solo confiar si el tick realmente ocurrió en los últimos ~10 minutos
            if abs(diff - rounded) <= 600.0:
                _cached_server_offset = rounded
                _cached_server_offset_ts = now_mono
                return _cached_server_offset
        except Exception:
            continue

    return _cached_server_offset

TIMEFRAME_MAP = {}
if mt5:
    TIMEFRAME_MAP = {
        "1min": mt5.TIMEFRAME_M1,
        "5min": mt5.TIMEFRAME_M5,
        "15min": mt5.TIMEFRAME_M15,
        "30min": mt5.TIMEFRAME_M30,
        "1h": mt5.TIMEFRAME_H1,
        "4h": mt5.TIMEFRAME_H4,
        "1day": mt5.TIMEFRAME_D1,
        "1d": mt5.TIMEFRAME_D1,
        "1week": mt5.TIMEFRAME_W1,
        "1month": mt5.TIMEFRAME_MN1,
    }

def _load_mt5_env_creds():
    creds = {}
    for env_path in (
        r"Z:\home\jcolinm\datos_mysql\DATOS\Sistema\ATALAia\.env",
        os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"),
    ):
        try:
            if os.path.exists(env_path):
                with open(env_path, "r", encoding="utf-8") as fh:
                    for raw in fh:
                        line = raw.strip()
                        if "=" in line and not line.startswith("#"):
                            k, v = line.split("=", 1)
                            creds[k.strip()] = v.strip().strip('"').strip("'")
                if creds.get("MT5_LOGIN"):
                    break
        except Exception:
            continue
    return creds


def init_mt5():
    if not mt5:
        return False
    # Si el usuario está iniciando sesión manualmente en la GUI de MT5, no invocar mt5.initialize()
    # porque un fallo de autorización cierra la ventana de terminal64.exe.
    if os.path.exists(r"Z:\tmp\mt5_gui_lock") or os.path.exists("/tmp/mt5_gui_lock"):
        return False
    if mt5.terminal_info() is not None and mt5.account_info() is not None:
        return True
    creds = _load_mt5_env_creds()
    login_str = creds.get("MT5_LOGIN", "")
    pwd = creds.get("MT5_PASSWORD", "")
    srv = creds.get("MT5_SERVER", "")
    if login_str.isdigit() and pwd and srv:
        if mt5.initialize(login=int(login_str), password=pwd, server=srv):
            return True
    return mt5.initialize()

class MT5Handler(BaseHTTPRequestHandler):
    def _send_json(self, data, status=200):
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health" or self.path == "/":
            is_init = init_mt5()
            term = mt5.terminal_info()._asdict() if is_init and mt5.terminal_info() else None
            self._send_json({"status": "online" if is_init else "offline", "terminal": term})
        elif self.path == "/account":
            if not init_mt5():
                self._send_json({"error": "MT5 not initialized"}, 500)
                return
            acc = mt5.account_info()._asdict() if mt5.account_info() else None
            self._send_json({"account": acc})
        elif self.path.startswith("/symbols"):
            if not init_mt5():
                self._send_json({"error": "MT5 not initialized"}, 500)
                return
            q = ""
            if "?" in self.path:
                import urllib.parse
                parsed = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                q = parsed.get("q", [""])[0].upper()
            all_s = mt5.symbols_get(group="*")
            if not all_s:
                all_s = mt5.symbols_get()
            res = []
            if all_s:
                for s in all_s:
                    d = s._asdict()
                    name = str(d.get("name", "")).upper()
                    desc = str(d.get("description", "")).upper()
                    path = str(d.get("path", "")).upper()
                    if not q or (q in name or q in desc or q in path):
                        res.append({
                            "name": d.get("name"),
                            "description": d.get("description"),
                            "path": d.get("path"),
                            "digits": d.get("digits"),
                            "point": d.get("point"),
                            "trade_mode": d.get("trade_mode")
                        })
            self._send_json({"total": len(all_s) if all_s else 0, "count": len(res), "symbols": res if q else res[:100]})
        else:
            self._send_json({"error": "Not found"}, 404)

    def do_POST(self):
        content_length = int(self.headers.get("Content-Length", 0))
        post_data = self.rfile.read(content_length).decode("utf-8") if content_length > 0 else "{}"
        try:
            params = json.loads(post_data)
        except Exception:
            params = {}

        if self.path == "/rates":
            if not init_mt5():
                self._send_json({"error": "MT5 not initialized", "last_error": mt5.last_error() if mt5 else None}, 500)
                return

            symbol = params.get("symbol")
            interval = params.get("interval", "5min")
            output_size = int(params.get("output_size", 100))
            ts_from = params.get("ts_from")
            ts_to = params.get("ts_to")

            if not symbol:
                self._send_json({"error": "Symbol is required"}, 400)
                return

            with mt5_lock:
                server_offset = get_mt5_server_offset_locked(symbol)
                mt5.symbol_select(symbol, True)

                mt5_tf = TIMEFRAME_MAP.get(interval, mt5.TIMEFRAME_M5)
                rates = None
                if ts_from and ts_to:
                    rates = mt5.copy_rates_range(symbol, mt5_tf, int(ts_from) + server_offset, int(ts_to) + server_offset)
                elif ts_from:
                    rates = mt5.copy_rates_from(symbol, mt5_tf, int(ts_from) + server_offset, output_size)
                else:
                    rates = mt5.copy_rates_from_pos(symbol, mt5_tf, 0, output_size)

            if rates is None or len(rates) == 0:
                self._send_json({"rates": []})
                return

            # Convert to list of dicts with normalized UTC timestamps
            df = pd.DataFrame(rates)
            df["time"] = df["time"] - server_offset
            records = df.to_dict(orient="records")
            self._send_json({"rates": records, "count": len(records)})
        elif self.path == "/tick":
            if not init_mt5():
                self._send_json({"error": "MT5 not initialized", "last_error": mt5.last_error() if mt5 else None}, 500)
                return

            symbol = params.get("symbol")
            if not symbol:
                self._send_json({"error": "Symbol is required"}, 400)
                return

            with mt5_lock:
                server_offset = get_mt5_server_offset_locked(symbol)
                mt5.symbol_select(symbol, True)
                t = mt5.symbol_info_tick(symbol)

            if t:
                self._send_json({
                    "symbol": symbol,
                    "bid": float(t.bid),
                    "ask": float(t.ask),
                    "last": float(t.last),
                    "spread": round(float(t.ask - t.bid), 6),
                    "time": int(t.time) - server_offset
                })
            else:
                self._send_json({"error": f"No tick for {symbol}"}, 404)
        else:
            self._send_json({"error": "Unknown endpoint"}, 404)

    def log_message(self, format, *args):
        # Silenciar logs excesivos
        pass

def run_server(port=8005):
    server_address = ("127.0.0.1", port)
    httpd = ThreadingHTTPServer(server_address, MT5Handler)
    logger.info(f"🚀 MT5 Bridge Server multihilo iniciado en http://127.0.0.1:{port}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        logger.info("Deteniendo MT5 Bridge Server...")
        httpd.server_close()

if __name__ == "__main__":
    if init_mt5():
        logger.info("✅ Conexión con MetaTrader 5 establecida en Wine.")
    else:
        logger.warning("⚠️ No se pudo inicializar MT5 al arrancar el servidor.")
    run_server()
