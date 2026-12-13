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
    main()
