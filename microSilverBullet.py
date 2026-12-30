#!/usr/bin/env python3
"""
Punto de entrada en raíz para el microservicio de monitoreo SILVER BULLET (microSilverBullet.py).
Delega la ejecución al módulo institucional en backend/services/microSilverBullet.py.
"""

import os
import sys

rootDir = os.path.dirname(os.path.abspath(__file__))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from backend.services.microSilverBullet import main

if __name__ == "__main__":
    import fcntl as _fcntl
    _lock_fh = open("/tmp/microSilverBullet_launcher.lock", "w")
    try:
        _fcntl.flock(_lock_fh.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
        _lock_fh.write(str(os.getpid()))
        _lock_fh.flush()
    except BlockingIOError:
        print("⚠️ [microSilverBullet] Ya existe una instancia activa. Abortando duplicado.", flush=True)
        sys.exit(0)
    main()
