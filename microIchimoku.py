#!/usr/bin/env python3
"""
Launcher raíz para microIchimoku.py (Estrategia ICHIMOKU Cloud - Sentinel).
"""
import os
import sys

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from backend.services.microIchimoku import main

if __name__ == "__main__":
    main()
