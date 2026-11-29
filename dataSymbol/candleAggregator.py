"""
Agregador Automático de Velas Cerradas Multi-Temporalidad (candleAggregator.py)

Construye y mantiene actualizadas las velas CERRADAS (concluidas) en la tabla MySQL `candles`
para las temporalidades:
    - 5min  (derivada directamente desde 1min)
    - 15min (derivada en cascada desde 5min)
    - 30min (derivada en cascada desde 5min)
    - 1h    (derivada en cascada desde 5min)
    - 4h    (derivada en cascada desde 5min, bloques locales 00:00, 04:00, 08:00, 12:00, 16:00, 20:00)
    - 1d    (derivada en cascada desde 5min, bloques diarios locales 00:00:00)

Garantía estricta de velas concluidas:
    Una vela con intervalo [bucket_start, bucket_start + step) ÚNICAMENTE se genera/inserta
    si `bucket_start + step <= floor_minute(now_local)` en America/Mexico_City.
    Nunca se escriben velas incompletas o en formación.
"""

import os
import sys
import time
import logging
import argparse
from datetime import datetime, timedelta
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import pandas as pd
import pytz

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from middleware.config.constants import TIMEZONE
from Sentinel.backtesting.opt_db_helper import getDbConnection

logger = logging.getLogger("dataSymbol.candleAggregator")

LOCAL_TZ = pytz.timezone(TIMEZONE)

TARGET_TIMEFRAMES: Tuple[str, ...] = ("5min", "15min", "30min", "1h", "4h", "1d")

# (pandas_rule, step_timedelta)
TF_SPECS: Dict[str, Tuple[str, timedelta]] = {
    "5min": ("5min", timedelta(minutes=5)),
    "15min": ("15min", timedelta(minutes=15)),
    "30min": ("30min", timedelta(minutes=30)),
    "1h": ("1h", timedelta(hours=1)),
    "4h": ("4h", timedelta(hours=4)),
    "1d": ("1D", timedelta(days=1)),
}

# Ventanas de lookback para sincronización incremental automática en vivo
LIVE_LOOKBACK: Dict[str, timedelta] = {
    "5min": timedelta(hours=2),
    "15min": timedelta(hours=6),
    "30min": timedelta(hours=12),
    "1h": timedelta(hours=24),
    "4h": timedelta(hours=48),
    "1d": timedelta(days=7),
}

_UPSERT_SQL = """
    INSERT INTO candles (symbol, timeframe, timestamp, open, high, low, close, volume)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        open = VALUES(open),
        high = VALUES(high),
        low = VALUES(low),
        close = VALUES(close),
        volume = VALUES(volume)
"""


def _to_naive_local(dt: Optional[datetime]) -> datetime:
    if dt is None:
        return datetime.now(LOCAL_TZ).replace(tzinfo=None)
    if dt.tzinfo is not None:
        return dt.astimezone(LOCAL_TZ).replace(tzinfo=None)
    return dt


def get_closed_cutoff(now_local: Optional[datetime], tf: str) -> datetime:
    """
    Devuelve el límite superior EXCLUSIVO de timestamp para velas CONCLUIDAS de `tf`.
    Solo las velas cuyo bucket `[ts, ts + step)` satisface `ts + step <= cutoff` están cerradas.

    Ejemplos con now_local = 2026-11-29 11:42:05:
      - 5min  -> 2026-11-29 11:40:00 (última vela cerrada: 11:35:00 -> [11:35, 11:40))
      - 15min -> 2026-11-29 11:30:00 (última vela cerrada: 11:15:00 -> [11:15, 11:30))
      - 30min -> 2026-11-29 11:30:00 (última vela cerrada: 11:00:00 -> [11:00, 11:30))
      - 1h    -> 2026-11-29 11:00:00 (última vela cerrada: 10:00:00 -> [10:00, 11:00))
      - 4h    -> 2026-11-29 08:00:00 (última vela cerrada: 04:00:00 -> [04:00, 08:00))
      - 1d    -> 2026-11-29 00:00:00 (última vela cerrada: 2026-11-28 00:00:00)
    """
    now_naive = _to_naive_local(now_local).replace(second=0, microsecond=0)
    if tf == "5min":
        return now_naive.replace(minute=(now_naive.minute // 5) * 5)
    if tf == "15min":
        return now_naive.replace(minute=(now_naive.minute // 15) * 15)
    if tf == "30min":
        return now_naive.replace(minute=(now_naive.minute // 30) * 30)
    if tf == "1h":
        return now_naive.replace(minute=0)
    if tf == "4h":
        return now_naive.replace(hour=(now_naive.hour // 4) * 4, minute=0)
    if tf == "1d":
        return now_naive.replace(hour=0, minute=0)
    raise ValueError(f"Temporalidad no soportada: {tf}")


def align_floor_to_tf(dt: datetime, tf: str) -> datetime:
    """Alinea una fecha de inicio hacia abajo al borde exacto de la temporalidad `tf`."""
    return get_closed_cutoff(dt, tf)


def _fetch_source_df(conn, symbol: str, source_tf: str, start_dt: datetime, end_dt_exclusive: datetime) -> pd.DataFrame:
    if end_dt_exclusive <= start_dt:
        return pd.DataFrame()
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT timestamp, open, high, low, close, volume
            FROM candles FORCE INDEX (idx_candles_sym_tf_ts)
            WHERE symbol = %s
              AND timeframe = %s
              AND timestamp >= %s
              AND timestamp < %s
            ORDER BY timestamp ASC
            """,
            (
                symbol,
                source_tf,
                start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                end_dt_exclusive.strftime("%Y-%m-%d %H:%M:%S"),
            ),
        )
        rows = cur.fetchall()
    finally:
        cur.close()

    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    for col in ("open", "high", "low", "close", "volume"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["open", "high", "low", "close"])
    if df.empty:
        return pd.DataFrame()
    df["volume"] = df["volume"].fillna(0.0)
    df = df.drop_duplicates(subset=["timestamp"], keep="last").set_index("timestamp").sort_index()
    return df


def _resample_closed(df_src: pd.DataFrame, tf: str, cutoff_exclusive: datetime) -> pd.DataFrame:
    if df_src.empty:
        return pd.DataFrame()
    rule, step = TF_SPECS[tf]
    df_cut = df_src[df_src.index < pd.Timestamp(cutoff_exclusive)]
    if df_cut.empty:
        return pd.DataFrame()

    agg = (
        df_cut.resample(rule, label="left", closed="left", origin="start_day")
        .agg(
            {
                "open": "first",
                "high": "max",
                "low": "min",
                "close": "last",
                "volume": "sum",
            }
        )
        .dropna(subset=["open", "high", "low", "close"])
    )
    if agg.empty:
        return pd.DataFrame()

    # Garantía estricta: solo buckets cuyo cierre (index + step) <= cutoff_exclusive
    max_allowed_start = pd.Timestamp(cutoff_exclusive - step)
    agg = agg[agg.index <= max_allowed_start]
    if agg.empty:
        return pd.DataFrame()

    # Coherencia OHLC estricta
    agg["high"] = agg[["high", "open", "close"]].max(axis=1)
    agg["low"] = agg[["low", "open", "close"]].min(axis=1)
    agg["volume"] = agg["volume"].fillna(0.0).clip(lower=0.0)
    return agg


def _bulk_upsert_candles(conn, symbol: str, tf: str, df_agg: pd.DataFrame, batch_size: int = 2000) -> int:
    if df_agg.empty:
        return 0
    records = [
        (
            symbol,
            tf,
            ts.strftime("%Y-%m-%d %H:%M:%S"),
            round(float(o), 8),
            round(float(h), 8),
            round(float(l), 8),
            round(float(c), 8),
            round(float(v), 8),
        )
        for ts, o, h, l, c, v in zip(
            df_agg.index,
            df_agg["open"].values,
            df_agg["high"].values,
            df_agg["low"].values,
            df_agg["close"].values,
            df_agg["volume"].values,
        )
    ]
    cur = conn.cursor()
    try:
        for i in range(0, len(records), batch_size):
            cur.executemany(_UPSERT_SQL, records[i : i + batch_size])
        conn.commit()
    finally:
        cur.close()
    return len(records)


def aggregate_symbol_timeframes(
    symbol: str,
    since_dt: datetime,
    now_local: Optional[datetime] = None,
    timeframes: Sequence[str] = TARGET_TIMEFRAMES,
    conn=None,
) -> Dict[str, int]:
    """
    Genera y guarda en `candles` las velas cerradas de `timeframes` para `symbol`
    desde `since_dt` hasta el último bloque concluido antes de `now_local`.

    Estrategia en cascada:
      1) Si `5min` está solicitado: agrega `1min -> 5min` (solo bloques cerrados).
      2) Para `15min`, `30min`, `1h`, `4h`, `1d`: lee `5min` (incluyendo histórico de agosto
         más lo recién generado desde `1min`) y agrega cada temporalidad cerrando estrictamente
         en `get_closed_cutoff(now_local, tf)`.
    """
    own_conn = conn is None
    if own_conn:
        conn = getDbConnection()

    now_naive = _to_naive_local(now_local)
    since_naive = _to_naive_local(since_dt)
    counts: Dict[str, int] = {tf: 0 for tf in timeframes}

    try:
        tf_set = list(timeframes)

        # Paso 1: 1min -> 5min
        if "5min" in tf_set:
            cut_5m = get_closed_cutoff(now_naive, "5min")
            start_5m = align_floor_to_tf(since_naive, "5min")
            if cut_5m > start_5m:
                df_1m = _fetch_source_df(conn, symbol, "1min", start_5m, cut_5m)
                if not df_1m.empty:
                    df_5m = _resample_closed(df_1m, "5min", cut_5m)
                    counts["5min"] = _bulk_upsert_candles(conn, symbol, "5min", df_5m)

        # Paso 2: 5min -> 15min, 30min, 1h, 4h, 1d (cascada)
        higher_tfs = [tf for tf in ("15min", "30min", "1h", "4h", "1d") if tf in tf_set]
        if higher_tfs:
            cutoffs = {tf: get_closed_cutoff(now_naive, tf) for tf in higher_tfs}
            starts = {tf: align_floor_to_tf(since_naive, tf) for tf in higher_tfs}
            min_start = min(starts.values())
            max_cut = max(cutoffs.values())

            if max_cut > min_start:
                df_5m_src = _fetch_source_df(conn, symbol, "5min", min_start, max_cut)
                # Fallback a 1min únicamente si no hubo velas 5min para el símbolo
                if df_5m_src.empty:
                    df_5m_src = _fetch_source_df(conn, symbol, "1min", min_start, max_cut)

                if not df_5m_src.empty:
                    for tf in higher_tfs:
                        cut_tf = cutoffs[tf]
                        st_tf = starts[tf]
                        if cut_tf <= st_tf:
                            continue
                        sub_src = df_5m_src[
                            (df_5m_src.index >= pd.Timestamp(st_tf))
                            & (df_5m_src.index < pd.Timestamp(cut_tf))
                        ]
                        if sub_src.empty:
                            continue
                        df_agg = _resample_closed(sub_src, tf, cut_tf)
                        counts[tf] = _bulk_upsert_candles(conn, symbol, tf, df_agg)

        return counts
    finally:
        if own_conn:
            conn.close()


def get_all_catalog_symbols(conn=None) -> List[str]:
    own_conn = conn is None
    if own_conn:
        conn = getDbConnection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT symbol FROM symbols ORDER BY symbol ASC")
        syms = [str(r[0]) for r in cur.fetchall() if r and r[0]]
        cur.close()
        return syms
    finally:
        if own_conn:
            conn.close()


def sync_recent_closed_candles(
    now_local: Optional[datetime] = None,
    timeframes: Sequence[str] = TARGET_TIMEFRAMES,
    symbols: Optional[Sequence[str]] = None,
) -> Dict[str, int]:
    """
    Sincronización incremental rápida para ejecutar desde `dataSymbol/mainOrchestrator.py`
    al cerrar bloques de 5m / 15m / 30m / 1h / 4h / 1d.
    """
    now_naive = _to_naive_local(now_local)
    tfs = [tf for tf in timeframes if tf in TF_SPECS]
    if not tfs:
        return {}

    totals: Dict[str, int] = {tf: 0 for tf in tfs}
    conn = getDbConnection()
    try:
        sym_list = list(symbols) if symbols else get_all_catalog_symbols(conn)
        # Usar el lookback máximo de las temporalidades solicitadas en esta ronda
        max_lb = max(LIVE_LOOKBACK[tf] for tf in tfs)
        since_dt = now_naive - max_lb

        for sym in sym_list:
            try:
                res = aggregate_symbol_timeframes(
                    symbol=sym,
                    since_dt=since_dt,
                    now_local=now_naive,
                    timeframes=tfs,
                    conn=conn,
                )
                for tf, cnt in res.items():
                    totals[tf] = totals.get(tf, 0) + cnt
            except Exception as ex:
                logger.warning(f"[candleAggregator] Error agregando {sym} ({tfs}): {ex}")
        return totals
    finally:
        conn.close()


def backfill_all_symbols(
    since_str: str = "2026-08-01 00:00:00",
    timeframes: Sequence[str] = TARGET_TIMEFRAMES,
    symbols: Optional[Sequence[str]] = None,
) -> Dict[str, int]:
    """Backfill completo para todos los instrumentos desde `since_str` hasta la última vela cerrada."""
    t0 = time.time()
    since_dt = datetime.strptime(since_str[:19], "%Y-%m-%d %H:%M:%S") if len(since_str) >= 19 else datetime.strptime(since_str[:10], "%Y-%m-%d")
    now_naive = _to_naive_local(None)
    totals: Dict[str, int] = {tf: 0 for tf in timeframes}

    conn = getDbConnection()
    try:
        sym_list = list(symbols) if symbols else get_all_catalog_symbols(conn)
        print(f"🔄 Iniciando backfill de velas cerradas ({', '.join(timeframes)}) para {len(sym_list)} símbolos desde {since_dt} (corte actual: {now_naive.strftime('%Y-%m-%d %H:%M:%S')} CST)...")
        for idx, sym in enumerate(sym_list, 1):
            res = aggregate_symbol_timeframes(
                symbol=sym,
                since_dt=since_dt,
                now_local=now_naive,
                timeframes=timeframes,
                conn=conn,
            )
            for tf, cnt in res.items():
                totals[tf] = totals.get(tf, 0) + cnt
            if idx % 10 == 0 or idx == len(sym_list):
                elapsed = time.time() - t0
                print(f"  [{idx}/{len(sym_list)}] {sym} | acumulado={totals} ({elapsed:.1f}s)", flush=True)
        print(f"✅ Backfill completado en {time.time() - t0:.1f}s | Totales: {totals}")
        return totals
    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consolidador de velas cerradas multi-temporalidad (5m, 15m, 30m, 1h, 4h, 1d)")
    parser.add_argument("--since", type=str, default="2026-08-01 00:00:00", help="Fecha inicial YYYY-MM-DD [HH:MM:SS]")
    parser.add_argument("--symbol", type=str, default=None, help="Símbolo específico (opcional)")
    parser.add_argument("--timeframes", type=str, default=",".join(TARGET_TIMEFRAMES), help="Lista separada por comas")
    args = parser.parse_args()

    tfs_arg = [x.strip() for x in args.timeframes.split(",") if x.strip() in TF_SPECS]
    syms_arg = [args.symbol] if args.symbol else None
    backfill_all_symbols(since_str=args.since, timeframes=tfs_arg, symbols=syms_arg)
