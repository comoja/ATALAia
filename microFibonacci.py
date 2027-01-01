#!/usr/bin/env python3
import fcntl
import os
import sys

rootDir = os.path.dirname(os.path.abspath(__file__))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

try:
    _LOCK_FP = open("/tmp/microFibonacci_launcher.lock", "w")
    fcntl.flock(_LOCK_FP.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    _LOCK_FP.write(str(os.getpid()))
    _LOCK_FP.flush()
except BlockingIOError:
    sys.exit(0)

from backend.services.microFibonacci import main

if __name__ == "__main__":
    main()
