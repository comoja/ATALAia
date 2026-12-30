#!/usr/bin/env python3
"""
Launcher raíz para microVwap.py (Estrategia VWAP: EMA 9/21 + VWAP Sesión + ADX).
"""
import os
import sys

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from backend.services.microVwap import main

if __name__ == "__main__":
    import fcntl as _fcntl
    _lock_fh = open("/tmp/microVwap_launcher.lock", "w")
    try:
        _fcntl.flock(_lock_fh.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
        _lock_fh.write(str(os.getpid()))
        _lock_fh.flush()
    except BlockingIOError:
        print("⚠️ [microVwap] Ya existe una instancia activa. Abortando duplicado.", flush=True)
        sys.exit(0)
    main()
