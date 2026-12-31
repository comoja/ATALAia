#!/usr/bin/env python3
"""
Punto de entrada en raíz para el Orquestador Maestro de Fin de Semana (weekendOrchestrator.py).
Delega la ejecución al módulo institucional en backend/services/weekendOrchestrator.py.
"""

import fcntl
import os
import sys

rootDir = os.path.dirname(os.path.abspath(__file__))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

_DAEMON_LOCK_FP = None
if "--daemon" in sys.argv:
    try:
        _DAEMON_LOCK_FP = open("/tmp/weekendOrchestrator_daemon.lock", "w")
        fcntl.flock(_DAEMON_LOCK_FP.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        _DAEMON_LOCK_FP.write(str(os.getpid()))
        _DAEMON_LOCK_FP.flush()
    except BlockingIOError:
        sys.exit(0)

from backend.services.weekendOrchestrator import main

if __name__ == "__main__":
    main()
