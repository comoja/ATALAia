#!/usr/bin/env python3
"""
Lanzador del Microservicio microRatio
====================================
"""
import sys
import os

projectRoot = os.path.abspath(os.path.dirname(__file__))
if projectRoot not in sys.path:
    sys.path.insert(0, projectRoot)

from backend.services.microRatio import main

if __name__ == "__main__":
    import fcntl as _fcntl
    _lock_fh = open("/tmp/microRatio_launcher.lock", "w")
    try:
        _fcntl.flock(_lock_fh.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
        _lock_fh.write(str(os.getpid()))
        _lock_fh.flush()
    except BlockingIOError:
        print("⚠️ [microRatio] Ya existe una instancia activa. Abortando duplicado.", flush=True)
        sys.exit(0)
    main()
