#!/usr/bin/env python3
"""
Servicio Institucional: strategyGuideReportService.py
=====================================================
Genera la Guía Institucional de Estrategias ATALA.ia (maestra y personalizada por usuario)
con clasificación oficial de Perfil de Riesgo (Conservador / Moderado / Agresivo),
la compila a PDF vía Chrome Headless y la despacha automáticamente por Telegram
todos los sábados al finalizar los optimizadores (weekendOrchestrator.py).
"""

import asyncio
import base64
import io
import logging
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

from PIL import Image
from sqlalchemy import text

from backend.database.models import SessionLocal
from middleware.utils.communications import alertaInmediata

logger = logging.getLogger("strategyGuideReport")

BASE_DIR = Path("/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia")
IMG_DIR = BASE_DIR / "frontend/src/main/resources/META-INF/resources/resources/images"
DOCS_DIR = BASE_DIR / "docs"
USER_REPORTS_DIR = DOCS_DIR
MASTER_HTML_PATH = DOCS_DIR / "ATALAia_Guia_Estrategias_Institucional.html"
MASTER_PDF_PATH = DOCS_DIR / "ATALAia_Guia_Estrategias_Institucional.pdf"
CHROME_BIN = "/usr/bin/google-chrome"

ADMIN_EXCLUDED_CHAT = "-1003763086164"

# Clasificación oficial sincronizada con strategyRegistry.py
STRATEGY_RISK_PROFILE = {
    "RATIOS": ("Conservador", "#059669", "#ecfdf5", "#a7f3d0"),
    "RIDER": ("Moderado", "#d97706", "#fffbeb", "#fde68a"),
    "SNIPER": ("Agresivo", "#dc2626", "#fef2f2", "#fecaca"),
    "BREAKOUT": ("Agresivo", "#dc2626", "#fef2f2", "#fecaca"),
    "SILVERBULLET": ("Moderado", "#d97706", "#fffbeb", "#fde68a"),
    "QTREND": ("Moderado", "#d97706", "#fffbeb", "#fde68a"),
    "ICHIMOKU": ("Moderado", "#d97706", "#fffbeb", "#fde68a"),
    "VWAP": ("Moderado", "#d97706", "#fffbeb", "#fde68a"),
    "PATRON4H": ("Moderado", "#d97706", "#fffbeb", "#fde68a"),
    "SPEEDBOT": ("Agresivo", "#dc2626", "#fef2f2", "#fecaca"),
}

SVG_RIDER = """<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="130 200 720 580" fill="#0d9488"><path d="M148,390h21v88h-21Z M148,501h21v88h-21Z M192,345h21v133h-21Z M192,501h21v133h-21Z M236,257h21v221h-21Z M236,501h21v221h-21Z M280,368h21v110h-21Z M280,501h21v110h-21Z M324,345h21v133h-21Z M324,501h21v133h-21Z M369,290h21v188h-21Z M369,501h21v188h-21Z M413,312h21v166h-21Z M413,501h21v166h-21Z M457,345h21v133h-21Z M457,501h21v133h-21Z M501,224h21v254h-21Z M501,501h21v254h-21Z M545,323h21v155h-21Z M545,501h21v155h-21Z M589,345h21v133h-21Z M589,501h21v133h-21Z M633,423h21v55h-21Z M633,501h21v55h-21Z M677,401h21v77h-21Z M677,501h21v77h-21Z M722,345h21v133h-21Z M722,501h21v133h-21Z M766,323h21v155h-21Z M766,501h21v155h-21Z M810,368h21v110h-21Z M810,501h21v110h-21Z"/></svg>"""
SVG_SNIPER = """<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="#b47b2b" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9.5"/><circle cx="12" cy="12" r="3" stroke-width="1.3"/><circle cx="12" cy="12" r="1" fill="#b47b2b" stroke="none"/><line x1="2.5" y1="12" x2="9" y2="12"/><line x1="15" y1="12" x2="21.5" y2="12"/><line x1="12" y1="2.5" x2="12" y2="9"/><line x1="12" y1="15" x2="12" y2="21.5"/></svg>"""
SVG_BREAKOUT = """<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="#ea580c" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"/></svg>"""
SVG_ICHIMOKU = """<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="#0891b2" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z" fill="rgba(8,145,178,0.14)"/><path d="M5 14.5c2.5-2.5 5 1 8-1.5s4-1 6-2.5" stroke="#0e7490" stroke-width="1.7"/></svg>"""

_ASSET_CACHE: Dict[str, str] = {}


def _img_to_b64(filename: str, max_px: int = 320) -> str:
    key = f"{filename}:{max_px}"
    if key in _ASSET_CACHE:
        return _ASSET_CACHE[key]
    p = IMG_DIR / filename
    with Image.open(p) as im:
        im = im.convert("RGBA")
        im.thumbnail((max_px, max_px), Image.LANCZOS)
        buf = io.BytesIO()
        im.save(buf, format="PNG", optimize=True)
        b64 = "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode("ascii")
        _ASSET_CACHE[key] = b64
        return b64


def _risk_pill(strat_key: str) -> str:
    label, fg, bg, bd = STRATEGY_RISK_PROFILE[strat_key]
    return (
        f'<span style="display:inline-block;padding:2px 7px;border-radius:999px;'
        f'font-size:7.1pt;font-weight:800;text-transform:uppercase;letter-spacing:0.35px;'
        f'color:{fg};background:{bg};border:1px solid {bd};white-space:nowrap;">{label}</span>'
    )


def _active_badge(strat_key: str, active_counts: Optional[Dict[str, int]]) -> str:
    if active_counts is None:
        return ""
    cnt = int(active_counts.get(strat_key, 0))
    if cnt > 0:
        return (
            f'<span style="display:inline-block;padding:2px 7px;border-radius:999px;'
            f'font-size:7pt;font-weight:800;color:#0f766e;background:#ccfbf1;border:1px solid #5eead4;'
            f'white-space:nowrap;">ACTIVA EN TUS CUENTAS ({cnt})</span>'
        )
    return (
        '<span style="display:inline-block;padding:2px 7px;border-radius:999px;'
        'font-size:7pt;font-weight:700;color:#64748b;background:#f1f5f9;border:1px solid #cbd5e1;'
        'white-space:nowrap;">Disponible</span>'
    )


INSTITUTIONAL_CSS = """
  @page { size: Letter; margin: 16mm 15mm 16mm 15mm; }
  @page :first { margin: 13mm 15mm 15mm 15mm; }
  :root {
    --obsidian: #18181b; --charcoal: #27272a; --slate-dark: #334155;
    --slate-muted: #64748b; --platinum: #8c8279; --platinum-light: #e5e2dc;
    --alabaster: #f8f7f5; --teal: #0f766e; --teal-soft: #f0fdfa; --white: #ffffff;
  }
  * { box-sizing: border-box; -webkit-print-color-adjust: exact !important; print-color-adjust: exact !important; }
  body {
    margin: 0; padding: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
    font-size: 9.2pt; line-height: 1.4; color: var(--obsidian); background: var(--white);
  }
  .doc-header {
    display: flex; align-items: center; justify-content: space-between; gap: 16px;
    padding: 15px 18px;
    background: linear-gradient(135deg, #18181b 0%, #27272a 68%, #34312f 100%);
    color: var(--white); border-radius: 10px; border-bottom: 4px solid var(--teal);
    margin-bottom: 12px;
  }
  .brand-block { display: flex; align-items: center; gap: 14px; }
  .brand-logo-wrap {
    width: 56px; height: 56px; background: #ffffff; border-radius: 10px; padding: 5px;
    display: flex; align-items: center; justify-content: center;
    box-shadow: 0 4px 12px rgba(0, 0, 0, 0.35); flex-shrink: 0;
  }
  .brand-logo-wrap img { width: 100%; height: 100%; object-fit: contain; }
  .brand-wordmark { font-size: 17.5pt; font-weight: 900; letter-spacing: 0.6px; line-height: 1.05; }
  .brand-wordmark span { color: #5eead4; }
  .brand-tagline { font-size: 7.6pt; color: #d6d0c9; letter-spacing: 1.1px; text-transform: uppercase; margin-top: 3px; }
  .doc-meta-box {
    text-align: right; font-size: 7.7pt; color: #e2e8f0; line-height: 1.48;
    border-left: 1px solid rgba(255, 255, 255, 0.18); padding-left: 14px;
  }
  .doc-meta-box .doc-code { font-weight: 800; color: #5eead4; font-size: 8.5pt; letter-spacing: 0.4px; }
  .doc-title-band {
    background: var(--alabaster); border: 1px solid var(--platinum-light);
    border-left: 5px solid var(--obsidian); border-radius: 8px; padding: 11px 15px; margin-bottom: 11px;
  }
  .doc-category { font-size: 7.4pt; font-weight: 800; text-transform: uppercase; letter-spacing: 1.1px; color: var(--teal); margin-bottom: 2px; }
  .doc-title-band h1 { margin: 0 0 3px 0; font-size: 14.8pt; font-weight: 800; color: var(--obsidian); letter-spacing: -0.2px; }
  .doc-title-band p { margin: 0; font-size: 8.7pt; color: var(--slate-dark); }
  .control-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; margin-bottom: 12px; }
  .control-cell { background: var(--white); border: 1px solid var(--platinum-light); border-radius: 6px; padding: 5.5px 9px; }
  .control-cell .lbl { font-size: 6.7pt; font-weight: 700; text-transform: uppercase; letter-spacing: 0.55px; color: var(--platinum); }
  .control-cell .val { font-size: 8.3pt; font-weight: 700; color: var(--obsidian); margin-top: 1px; }
  .user-banner {
    background: linear-gradient(90deg, #f0fdfa 0%, #f8fafc 100%);
    border: 1px solid #99f6e4; border-left: 4px solid var(--teal);
    border-radius: 8px; padding: 9px 12px; margin-bottom: 11px;
  }
  .user-banner-title { font-size: 8.8pt; font-weight: 800; color: var(--teal); margin-bottom: 5px; }
  .section-title {
    display: flex; align-items: center; gap: 8px; font-size: 10.8pt; font-weight: 800;
    color: var(--obsidian); border-bottom: 2px solid var(--obsidian); padding-bottom: 4px;
    margin: 12px 0 8px 0; page-break-after: avoid;
  }
  .section-num {
    display: inline-flex; align-items: center; justify-content: center;
    width: 19px; height: 19px; border-radius: 5px; background: var(--obsidian);
    color: var(--white); font-size: 8.2pt; font-weight: 800;
  }
  table.inst-table { width: 100%; border-collapse: collapse; font-size: 8pt; margin-bottom: 9px; }
  table.inst-table thead th {
    background: var(--obsidian); color: var(--white); font-weight: 700; text-align: left;
    padding: 5.5px 7px; font-size: 7.3pt; letter-spacing: 0.3px; text-transform: uppercase;
  }
  table.inst-table tbody td {
    padding: 5px 7px; border-bottom: 1px solid var(--platinum-light);
    vertical-align: top; color: var(--charcoal);
  }
  table.inst-table tbody tr:nth-child(even) { background: var(--alabaster); }
  table.inst-table tbody tr.subtotal-row,
  table.inst-table tbody tr.subtotal-row td {
    background: #dde5ef !important;
    border-top: 1.5px solid #94a3b8;
    border-bottom: 1.5px solid #94a3b8;
    font-weight: 800;
    color: #0f172a;
    padding-top: 6px;
    padding-bottom: 6px;
  }
  .strategy-card {
    border: 1px solid var(--platinum-light); border-radius: 9px; overflow: hidden;
    margin-bottom: 11px; background: var(--white); page-break-inside: avoid; break-inside: avoid;
  }
  .strategy-card-header {
    display: flex; align-items: center; justify-content: space-between; gap: 8px;
    padding: 7.5px 11px; background: var(--alabaster); border-bottom: 1px solid var(--platinum-light);
  }
  .strategy-id { display: flex; align-items: center; gap: 9px; }
  .strategy-icon-badge {
    width: 29px; height: 29px; border-radius: 7px; background: var(--white);
    border: 1px solid var(--platinum-light); display: flex; align-items: center; justify-content: center; flex-shrink: 0;
  }
  .strategy-icon-badge img { width: 21px; height: 21px; object-fit: contain; }
  .strategy-name { font-size: 10.2pt; font-weight: 900; letter-spacing: 0.15px; }
  .strategy-sub { font-size: 7.5pt; color: var(--slate-muted); font-weight: 600; }
  .pills-wrap { display: flex; align-items: center; gap: 5px; flex-wrap: wrap; justify-content: flex-end; }
  .strategy-pill {
    font-size: 7pt; font-weight: 800; padding: 2.5px 7.5px; border-radius: 999px;
    text-transform: uppercase; letter-spacing: 0.35px; color: var(--white); white-space: nowrap;
  }
  .strategy-body { padding: 8px 11px 9px 11px; }
  .strategy-desc { margin: 0 0 6px 0; font-size: 8.4pt; color: var(--charcoal); }
  .best-assets-bar {
    background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 6px;
    padding: 4.5px 8px; margin-bottom: 6px; font-size: 8pt;
  }
  .strategy-body table.inst-table { margin-bottom: 0; font-size: 7.75pt; }
  .strategy-body table.inst-table thead th { background: #334155; padding: 4px 6.5px; font-size: 7pt; }
  .strategy-body table.inst-table tbody td { padding: 4px 6.5px; }
  .callout {
    background: var(--teal-soft); border: 1px solid #99f6e4; border-left: 4px solid var(--teal);
    border-radius: 7px; padding: 8.5px 11px; font-size: 8.2pt; margin: 10px 0; page-break-inside: avoid;
  }
  .callout-title {
    font-weight: 800; color: var(--teal); margin-bottom: 3px;
    text-transform: uppercase; font-size: 7.4pt; letter-spacing: 0.5px;
  }
  .doc-footer {
    margin-top: 12px; padding-top: 7px; border-top: 1px solid var(--platinum-light);
    display: flex; justify-content: space-between; align-items: center;
    font-size: 7.3pt; color: var(--slate-muted); page-break-inside: avoid;
  }
  .tag {
    display: inline-block; padding: 1px 5.5px; border-radius: 4px;
    font-size: 7.1pt; font-weight: 700; background: #f1f5f9; color: #1e293b; border: 1px solid #cbd5e1;
  }
"""


def _getTradingWeekWindow(refDt: Optional[datetime] = None):
    """Retorna (weekStart, weekEnd, label) de la semana operativa Domingo 00:00:00 -> Sábado 23:59:59.
    Si se ejecuta en domingo antes de la apertura de mercado (17:00), toma la semana recién concluida."""
    now = refDt or datetime.now()
    daysSinceSunday = (now.weekday() + 1) % 7
    if now.weekday() == 6 and now.hour < 17:
        daysSinceSunday = 7
    startSun = (now - timedelta(days=daysSinceSunday)).replace(hour=0, minute=0, second=0, microsecond=0)
    endSat = (startSun + timedelta(days=6)).replace(hour=23, minute=59, second=59, microsecond=999999)
    label = f"Dom {startSun.strftime('%Y-%m-%d')} al Sáb {endSat.strftime('%Y-%m-%d')}"
    return startSun, endSat, label


def buildStrategyGuideHtml(
    recipientName: Optional[str] = None,
    userAccounts: Optional[List[Dict[str, Any]]] = None,
    activeCounts: Optional[Dict[str, int]] = None,
    performanceByAccount: Optional[Dict[int, List[Dict[str, Any]]]] = None,
    weekLabel: Optional[str] = None,
) -> str:
    todayStr = datetime.now().strftime("%Y-%m-%d")
    logoB64 = _img_to_b64("ATALA.ia.png", 360)
    ratioB64 = _img_to_b64("ratio_blue.png", 96)
    sbB64 = _img_to_b64("silverbullet.png", 96)
    qtB64 = _img_to_b64("qtrend.png", 96)

    isPersonal = bool(recipientName)
    docCode = "ATALA-DOC-EST-USR" if isPersonal else "ATALA-DOC-EST-001"
    classification = f"Personalizado · {recipientName}" if isPersonal else "Uso Institucional"

    userSectionHtml = ""
    if isPersonal and userAccounts:
        accRows = []
        for a in userAccounts:
            cap = float(a.get("capital") or 0.0)
            pCons = float(a.get("pctConservador") if a.get("pctConservador") is not None else 40.0)
            pMod = float(a.get("pctModerado") if a.get("pctModerado") is not None else 30.0)
            pAgr = float(a.get("pctAgresivo") if a.get("pctAgresivo") is not None else 30.0)
            rOp = float(a.get("riesgoPorOperacion") or 1.0)
            accRows.append(
                f"<tr>"
                f"<td><strong>#{a['idCuenta']} {a['nombre']}</strong></td>"
                f"<td><strong>${cap:,.2f} USD</strong></td>"
                f"<td>{rOp:.1f}%</td>"
                f"<td>"
                f"<span style='color:#059669;font-weight:700;'>Cons {pCons:.0f}%</span> · "
                f"<span style='color:#d97706;font-weight:700;'>Mod {pMod:.0f}%</span> · "
                f"<span style='color:#dc2626;font-weight:700;'>Agr {pAgr:.0f}%</span>"
                f"</td>"
                f"</tr>"
            )
        userSectionHtml = f"""
        <section class="user-banner">
          <div class="user-banner-title">👤 Preparado exclusivamente para: {recipientName}</div>
          <table class="inst-table" style="margin-bottom:0;">
            <thead>
              <tr>
                <th style="width:28%;">Cuenta Activa</th>
                <th style="width:22%;">Capital Registrado</th>
                <th style="width:14%;">Riesgo/Op</th>
                <th style="width:36%;">Perfil de Asignación (Cons / Mod / Agr)</th>
              </tr>
            </thead>
            <tbody>{''.join(accRows)}</tbody>
          </table>
        </section>
        """

    perfSectionHtml = ""
    secNumMatrix = 1
    secNumCatalog = 2
    if isPersonal and userAccounts and performanceByAccount is not None:
        secNumMatrix = 2
        secNumCatalog = 3
        stratColors = {
            "RATIOS": "#0284c7", "RIDER": "#0d9488", "SNIPER": "#b47b2b",
            "BREAKOUT": "#ea580c", "SILVERBULLET": "#475569", "QTREND": "#7c3aed",
            "ICHIMOKU": "#0891b2", "VWAP": "#4f46e5", "PATRON4H": "#059669", "SPEEDBOT": "#e11d48", "FOREX Manual": "#64748b",
        }
        perfRowsHtml = []
        grandClosed = 0
        grandWins = 0
        grandOpen = 0
        grandPnl = 0.0
        for a in userAccounts:
            cid = a["idCuenta"]
            cname = a["nombre"]
            sList = performanceByAccount.get(cid, [])
            if not sList:
                continue
            accClosed = 0
            accWins = 0
            accOpen = 0
            accPnl = 0.0
            for idx, item in enumerate(sList):
                stKey = item["strategy"]
                closed = int(item["closedOps"])
                wins = int(item["wins"])
                opn = int(item["openOps"])
                pnl = float(item["netPnl"])
                wr = (wins / closed * 100.0) if closed > 0 else 0.0
                accClosed += closed
                accWins += wins
                accOpen += opn
                accPnl += pnl
                pnlColor = "#16a34a" if pnl >= 0 else "#dc2626"
                pnlStr = f"+${pnl:,.2f}" if pnl >= 0 else f"-${abs(pnl):,.2f}"
                stColor = stratColors.get(stKey, "#334155")
                pill = _risk_pill(stKey) if stKey in STRATEGY_RISK_PROFILE else '<span class="tag">Manual</span>'
                accCell = f"<strong>#{cid} {cname}</strong>" if idx == 0 else '<span style="color:#94a3b8;">↳</span>'
                perfRowsHtml.append(
                    f"<tr>"
                    f"<td>{accCell}</td>"
                    f"<td><strong style='color:{stColor};'>{stKey}</strong></td>"
                    f"<td>{pill}</td>"
                    f"<td style='text-align:center;'>{closed}</td>"
                    f"<td style='text-align:center;'>{wr:.1f}%</td>"
                    f"<td style='text-align:center;'>{opn}</td>"
                    f"<td style='text-align:right;font-weight:800;color:{pnlColor};'>{pnlStr}</td>"
                    f"</tr>"
                )
            grandClosed += accClosed
            grandWins += accWins
            grandOpen += accOpen
            grandPnl += accPnl
            accWr = (accWins / accClosed * 100.0) if accClosed > 0 else 0.0
            accPnlColor = "#16a34a" if accPnl >= 0 else "#dc2626"
            accPnlStr = f"+${accPnl:,.2f}" if accPnl >= 0 else f"-${abs(accPnl):,.2f}"
            perfRowsHtml.append(
                f"<tr class='subtotal-row'>"
                f"<td colspan='3' style='color:#0f172a;'>Subtotal #{cid} {cname}</td>"
                f"<td style='text-align:center;'>{accClosed}</td>"
                f"<td style='text-align:center;'>{accWr:.1f}%</td>"
                f"<td style='text-align:center;'>{accOpen}</td>"
                f"<td style='text-align:right;font-weight:900;color:{accPnlColor};'>{accPnlStr}</td>"
                f"</tr>"
            )

        if not weekLabel:
            _, _, weekLabel = _getTradingWeekWindow()
        if perfRowsHtml:
            gWr = (grandWins / grandClosed * 100.0) if grandClosed > 0 else 0.0
            gColor = "#16a34a" if grandPnl >= 0 else "#dc2626"
            gStr = f"+${grandPnl:,.2f}" if grandPnl >= 0 else f"-${abs(grandPnl):,.2f}"
            perfRowsHtml.append(
                f"<tr style='background:#18181b;color:#ffffff;font-weight:800;'>"
                f"<td colspan='3' style='color:#ffffff;'>TOTAL SEMANAL ({recipientName})</td>"
                f"<td style='text-align:center;color:#ffffff;'>{grandClosed}</td>"
                f"<td style='text-align:center;color:#ffffff;'>{gWr:.1f}%</td>"
                f"<td style='text-align:center;color:#ffffff;'>{grandOpen}</td>"
                f"<td style='text-align:right;color:{'#4ade80' if grandPnl >= 0 else '#f87171'};'>{gStr}</td>"
                f"</tr>"
            )
            perfSectionHtml = f"""
            <div class="section-title"><span class="section-num">1</span> Desempeño Semanal por Cuenta y Estrategia <span style="font-size:8.2pt;font-weight:600;color:#0f766e;margin-left:auto;">{weekLabel}</span></div>
            <table class="inst-table">
              <thead>
                <tr>
                  <th style="width:22%;">Cuenta</th>
                  <th style="width:16%;">Estrategia</th>
                  <th style="width:14%;">Perfil</th>
                  <th style="width:10%;text-align:center;">Cerradas</th>
                  <th style="width:12%;text-align:center;">Efectividad</th>
                  <th style="width:10%;text-align:center;">Abiertas</th>
                  <th style="width:16%;text-align:right;">PnL Semana (USD)</th>
                </tr>
              </thead>
              <tbody>{''.join(perfRowsHtml)}</tbody>
            </table>
            <div style="font-size:7.3pt;color:#64748b;margin:-5px 0 8px 0;">
              * Ventana semanal: operaciones cerradas del Domingo al Viernes. En <strong>RATIOS</strong> (largo plazo) se incluyen todas las posiciones activas vigentes además de las cerradas en la semana.
            </div>
            """
        else:
            perfSectionHtml = f"""
            <div class="section-title"><span class="section-num">1</span> Desempeño Semanal por Cuenta y Estrategia <span style="font-size:8.2pt;font-weight:600;color:#0f766e;margin-left:auto;">{weekLabel}</span></div>
            <p style="font-size:8.4pt;color:#64748b;margin:0 0 10px 0;">Sin operaciones registradas en la semana ({weekLabel}).</p>
            """

    return f"""<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="UTF-8" />
  <title>ATALA.ia — Guía Institucional de Estrategias{' · ' + recipientName if isPersonal else ''}</title>
  <style>{INSTITUTIONAL_CSS}</style>
</head>
<body>

  <header class="doc-header">
    <div class="brand-block">
      <div class="brand-logo-wrap"><img src="{logoB64}" alt="ATALA.ia Logo" /></div>
      <div>
        <div class="brand-wordmark">ATALA<span>.ia</span></div>
        <div class="brand-tagline">Quantitative Trading &amp; Algorithmic Intelligence</div>
      </div>
    </div>
    <div class="doc-meta-box">
      <div class="doc-code">{docCode}</div>
      <div>Versión: <strong>2.1</strong></div>
      <div>Fecha: <strong>{todayStr}</strong></div>
      <div>Clasificación: <strong>{classification}</strong></div>
    </div>
  </header>

  <section class="doc-title-band">
    <div class="doc-category">Guía Ejecutiva de Operación Algorítmica · Actualización Semanal</div>
    <h1>Catálogo de Estrategias ATALA.ia y Configuración Recomendada por Emisora</h1>
    <p>Síntesis institucional de los 7 motores cuantitativos activos, su clasificación por perfil de riesgo (<strong>Conservador</strong>, <strong>Moderado</strong> y <strong>Agresivo</strong>), emisoras óptimas y parámetros base recomendados.</p>
  </section>

  {userSectionHtml}

  <section class="control-grid">
    <div class="control-cell"><div class="lbl">Área Emisora</div><div class="val">Mesa Cuantitativa ATALA.ia</div></div>
    <div class="control-cell"><div class="lbl">Cobertura</div><div class="val">7 Motores · 3 Perfiles</div></div>
    <div class="control-cell"><div class="lbl">Distribución</div><div class="val">1 Cons · 4 Mod · 2 Agr</div></div>
    <div class="control-cell"><div class="lbl">Frecuencia</div><div class="val">Sábados Post-Optimizador</div></div>
  </section>

  {perfSectionHtml}

  <div class="section-title"><span class="section-num">{secNumMatrix}</span> Matriz Comparativa Rápida de Estrategias</div>
  <table class="inst-table">
    <thead>
      <tr>
        <th style="width: 14%;">Estrategia</th>
        <th style="width: 12%;">Perfil</th>
        <th style="width: 9%;">Marco</th>
        <th style="width: 23%;">Enfoque Cuantitativo</th>
        <th style="width: 23%;">Emisoras Ideales</th>
        <th style="width: 19%;">Salida Principal</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td><strong style="color:#0284c7;">RATIOS</strong></td>
        <td>{_risk_pill('RATIOS')}</td>
        <td><span class="tag">1H</span></td>
        <td>Arbitraje estadístico / reversión a la media (2 pares)</td>
        <td>Pares cointegrados (EUR/GBP, AUD/NZD, XAU/XAG)</td>
        <td>Regreso a la media (Z-Score 0.0σ)</td>
      </tr>
      <tr>
        <td><strong style="color:#0d9488;">RIDER</strong></td>
        <td>{_risk_pill('RIDER')}</td>
        <td><span class="tag">15m/1H</span></td>
        <td>Ruptura de canal adaptativo (CAR) + reingreso</td>
        <td>Oro (XAU/USD), Índices (NAS100), Majors, Petróleo</td>
        <td>BE ATR(14) + TSL + Reingreso CAR</td>
      </tr>
      <tr>
        <td><strong style="color:#b47b2b;">SNIPER</strong></td>
        <td>{_risk_pill('SNIPER')}</td>
        <td><span class="tag">15m</span></td>
        <td>Order Blocks + Momentum + filtro Machine Learning</td>
        <td>Majors líquidos (EUR/USD, GBP/USD), XAU/USD, NAS100</td>
        <td>TP/SL estructural por R:R + BE</td>
      </tr>
      <tr>
        <td><strong style="color:#ea580c;">BREAKOUT</strong></td>
        <td>{_risk_pill('BREAKOUT')}</td>
        <td><span class="tag">5m</span></td>
        <td>Ruptura de rango de apertura (ORB NY / Londres)</td>
        <td>Índices US (NAS100, SPX500, US30), XAU/USD, GBP</td>
        <td>Objetivo múltiplo de rango + TSL</td>
      </tr>
      <tr>
        <td><strong style="color:#475569;">SILVER BULLET</strong></td>
        <td>{_risk_pill('SILVERBULLET')}</td>
        <td><span class="tag">5m</span></td>
        <td>ICT: Barrido de liquidez + MSS + Fair Value Gap</td>
        <td>NAS100, SPX500, XAU/USD, EUR/USD, GBP/USD</td>
        <td>TP por liquidez opuesta (R:R 1:2–3)</td>
      </tr>
      <tr>
        <td><strong style="color:#7c3aed;">QTREND</strong></td>
        <td>{_risk_pill('QTREND')}</td>
        <td><span class="tag">15m/1H</span></td>
        <td>Confluencia SuperTrend ATR + EMAs tendenciales</td>
        <td>XAU/USD, NAS100, BTC/USD, ETH/USD, USD/JPY</td>
        <td>Giro de SuperTrend + BE / TSL</td>
      </tr>
      <tr>
        <td><strong style="color:#0891b2;">ICHIMOKU</strong></td>
        <td>{_risk_pill('ICHIMOKU')}</td>
        <td><span class="tag">15m/1H</span></td>
        <td>Nube Kumo + Doble Kumo HTF + Kijun-sen</td>
        <td>USD/JPY, EUR/USD, XAU/USD, XTI/USD, SPX500</td>
        <td>Stop dinámico en Kijun-sen + TSL</td>
      </tr>
      <tr>
        <td><strong style="color:#4f46e5;">VWAP</strong></td>
        <td>{_risk_pill('VWAP')}</td>
        <td><span class="tag">5m/15m</span></td>
        <td>EMA 9/21 + VWAP de Sesión + ADX &gt; 20 + Ruptura</td>
        <td>XTI/USD, USD/MXN, GBP/USD, XAG/USD, AMD, BTC/USD</td>
        <td>Stop en vela confirmación + BE 50% / TSL</td>
      </tr>
      <tr>
        <td><strong style="color:#059669;">PATRON4H</strong></td>
        <td>{_risk_pill('PATRON4H')}</td>
        <td><span class="tag">1H/4H</span></td>
        <td>Swing institucional: Desplazamiento + Fair Value Gap (FVG)</td>
        <td>USD/CAD, GBP/CAD, EUR/GBP, EUR/USD, XAU/USD</td>
        <td>Stop estructural ATR + BE 50% / TSL EMA21</td>
      </tr>
      <tr>
        <td><strong style="color:#e11d48;">SPEEDBOT</strong></td>
        <td>{_risk_pill('SPEEDBOT')}</td>
        <td><span class="tag">5m/15m</span></td>
        <td>Momentum de velas explosivas ATR + Body Ratio + Confirmación</td>
        <td>NAS100, US30, XAG/USD, BTC/USD, GBP/USD</td>
        <td>Stop en extremo de 2 velas + cierre viernes 15:30</td>
      </tr>
    </tbody>
  </table>

  <div class="section-title"><span class="section-num">{secNumCatalog}</span> Perfil y Configuración Recomendada por Estrategia</div>

  <!-- 1. RATIOS -->
  <div class="strategy-card">
    <div class="strategy-card-header" style="border-left: 4px solid #0284c7;">
      <div class="strategy-id">
        <div class="strategy-icon-badge"><img src="{ratioB64}" alt="RATIOS" /></div>
        <div>
          <div class="strategy-name" style="color:#0284c7;">1. RATIOS — Arbitraje Estadístico de Pares</div>
          <div class="strategy-sub">Reversión a la Media · Neutral al Mercado · 2 Activos Normalizados</div>
        </div>
      </div>
      <div class="pills-wrap">{_active_badge('RATIOS', activeCounts)}{_risk_pill('RATIOS')}<span class="strategy-pill" style="background:#0284c7;">Mean Reversion</span></div>
    </div>
    <div class="strategy-body">
      <p class="strategy-desc">Opera la divergencia estadística entre dos emisoras altamente correlacionadas (en lados opuestos de la media y con separación mínima ≥ 0.40), comprando el activo rezagado y vendiendo el sobreextendido para capturar el retorno a la media.</p>
      <div class="best-assets-bar"><strong>Emisoras donde funciona mejor:</strong> Pares con fuerte vínculo macroeconómico y cointegración estable (divisas del mismo bloque económico o metales preciosos hermanos).</div>
      <table class="inst-table">
        <thead><tr><th style="width:24%;">Tipo de Emisora</th><th style="width:26%;">Pares Recomendados</th><th style="width:50%;">Configuración Recomendada en ATALA.ia</th></tr></thead>
        <tbody>
          <tr><td><strong>Forex Majors Hermanos</strong></td><td>EUR/USD vs GBP/USD · AUD/USD vs NZD/USD</td><td>Marco <strong>1H</strong> · Ventana <strong>120–160</strong> · Entrada <strong>±2.0σ</strong> · Separación patas <strong>≥ 0.40</strong> · Correlación ≥ <strong>0.80</strong>.</td></tr>
          <tr><td><strong>Dólar / Commodity FX</strong></td><td>USD/CAD vs USD/CHF</td><td>Marco <strong>1H</strong> · Ventana <strong>150–200</strong> · Entrada <strong>±2.2σ</strong> · Escalado conservador (máx. 2–3 niveles) · Salida en media <strong>0.0σ</strong>.</td></tr>
          <tr><td><strong>Metales Preciosos</strong></td><td>XAU/USD vs XAG/USD</td><td>Marco <strong>1H</strong> · Ventana <strong>100–140</strong> · Entrada <strong>±2.3σ</strong> · Lotaje reducido por mayor beta de Plata (XAG) · Filtro de noticias activo.</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- 2. RIDER -->
  <div class="strategy-card">
    <div class="strategy-card-header" style="border-left: 4px solid #0d9488;">
      <div class="strategy-id">
        <div class="strategy-icon-badge">{SVG_RIDER}</div>
        <div>
          <div class="strategy-name" style="color:#0d9488;">2. RIDER — Impulso por Desviación, CAR y Reingreso</div>
          <div class="strategy-sub">Seguimiento de Impulso · Canal Adaptativo (CAR) · Break-Even ATR(14)</div>
        </div>
      </div>
      <div class="pills-wrap">{_active_badge('RIDER', activeCounts)}{_risk_pill('RIDER')}<span class="strategy-pill" style="background:#0d9488;">Momentum / CAR</span></div>
    </div>
    <div class="strategy-body">
      <p class="strategy-desc">Detecta rupturas direccionales fuera del Canal de Acción de Rango (CAR) validadas por volumen relativo (RVOL). Protege el capital con Break-Even adaptable basado en ATR(14) (gatillo 0.80×ATR, piso Entrada ± 0.25×ATR), Trailing Stop y salida por reingreso al CAR.</p>
      <div class="best-assets-bar"><strong>Emisoras donde funciona mejor:</strong> Activos con expansiones limpias de volatilidad y continuidad direccional tras rupturas (Oro, Índices Nasdaq/S&amp;P, Majors líquidos y Petróleo WTI).</div>
      <table class="inst-table">
        <thead><tr><th style="width:24%;">Tipo de Emisora</th><th style="width:26%;">Activos Recomendados</th><th style="width:50%;">Configuración Recomendada en ATALA.ia</th></tr></thead>
        <tbody>
          <tr><td><strong>Metales (Alta Tendencia)</strong></td><td>XAU/USD (Oro)</td><td>Marco <strong>15m / 1H</strong> · RVOL ≥ <strong>0.80</strong> · <strong>BE ATR(14) Activado</strong> · <strong>TSL Activado</strong> (2.0×–2.5×ATR) · Reingreso CAR como seguro final.</td></tr>
          <tr><td><strong>Índices Bursátiles</strong></td><td>NAS100 · SPX500</td><td>Marco <strong>15m</strong> · Operar en sesión NY · <strong>BE ATR(14) Activado</strong> · <strong>TSL Activado</strong> (holgado para evitar barridos intradía).</td></tr>
          <tr><td><strong>Forex Majors</strong></td><td>EUR/USD · GBP/USD · USD/JPY</td><td>Marco <strong>15m / 1H</strong> · RVOL ≥ <strong>0.80</strong> · <strong>BE ATR(14) Activado</strong> · TSL opcional (en pares más lentos priorizar BE + Reingreso CAR).</td></tr>
          <tr><td><strong>Energía</strong></td><td>XTI/USD (WTI)</td><td>Marco <strong>15m / 1H</strong> · Riesgo moderado (<strong>1%–2%</strong>) · <strong>BE ATR(14) Activado</strong> · Filtro de noticias (inventarios EIA) obligatorio.</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- 3. SNIPER -->
  <div class="strategy-card">
    <div class="strategy-card-header" style="border-left: 4px solid #b47b2b;">
      <div class="strategy-id">
        <div class="strategy-icon-badge">{SVG_SNIPER}</div>
        <div>
          <div class="strategy-name" style="color:#b47b2b;">3. SNIPER — Smart Order Block &amp; ML Precision</div>
          <div class="strategy-sub">Estructura Institucional · Order Blocks · Filtro Predictivo Machine Learning</div>
        </div>
      </div>
      <div class="pills-wrap">{_active_badge('SNIPER', activeCounts)}{_risk_pill('SNIPER')}<span class="strategy-pill" style="background:#b47b2b;">Order Block + ML</span></div>
    </div>
    <div class="strategy-body">
      <p class="strategy-desc">Identifica bloques de órdenes institucionales (Order Blocks) con desequilibrio y filtra cada señal mediante un modelo de Machine Learning calibrado por horarios adaptativos, priorizando entradas de alta precisión y relación riesgo-beneficio agresiva.</p>
      <div class="best-assets-bar"><strong>Emisoras donde funciona mejor:</strong> Activos de alta profundidad institucional que respetan zonas de oferta/demanda con spreads ajustados en sesiones Londres y Nueva York.</div>
      <table class="inst-table">
        <thead><tr><th style="width:24%;">Tipo de Emisora</th><th style="width:26%;">Activos Recomendados</th><th style="width:50%;">Configuración Recomendada en ATALA.ia</th></tr></thead>
        <tbody>
          <tr><td><strong>Forex Majors</strong></td><td>EUR/USD · GBP/USD · USD/JPY</td><td>Marco <strong>15m</strong> · Umbral ML ≥ <strong>65%</strong> · Ratio <strong>R:R 1:2.0</strong> · Horarios adaptativos activos (Londres/NY).</td></tr>
          <tr><td><strong>Oro / Índices</strong></td><td>XAU/USD · NAS100</td><td>Marco <strong>15m</strong> · Umbral ML ≥ <strong>70%</strong> (más selectivo) · Ratio <strong>R:R 1:2.2–2.5</strong> · BE temprano activado + filtro de noticias.</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- 4. BREAKOUT -->
  <div class="strategy-card">
    <div class="strategy-card-header" style="border-left: 4px solid #ea580c;">
      <div class="strategy-id">
        <div class="strategy-icon-badge">{SVG_BREAKOUT}</div>
        <div>
          <div class="strategy-name" style="color:#ea580c;">4. BREAKOUT — Ruptura de Rango de Apertura (ORB)</div>
          <div class="strategy-sub">Opening Range Breakout · Sesiones Londres y Nueva York · 5 Minutos</div>
        </div>
      </div>
      <div class="pills-wrap">{_active_badge('BREAKOUT', activeCounts)}{_risk_pill('BREAKOUT')}<span class="strategy-pill" style="background:#ea580c;">Session ORB</span></div>
    </div>
    <div class="strategy-body">
      <p class="strategy-desc">Delimita el rango de consolidación inicial al abrir Londres o Nueva York y ejecuta entradas automáticas al romperse con impulso, buscando capturar la expansión direccional más fuerte del día.</p>
      <div class="best-assets-bar"><strong>Emisoras donde funciona mejor:</strong> Instrumentos con explosión de volumen al sonar la campana de apertura: índices estadounidenses en sesión NY, Oro y cruces de Libra en sesión Londres.</div>
      <table class="inst-table">
        <thead><tr><th style="width:24%;">Tipo de Emisora</th><th style="width:26%;">Activos Recomendados</th><th style="width:50%;">Configuración Recomendada en ATALA.ia</th></tr></thead>
        <tbody>
          <tr><td><strong>Índices EE.UU.</strong></td><td>NAS100 · SPX500 · US30</td><td>Marco <strong>5m</strong> · Sesión <strong>Nueva York</strong> · Rango inicial <strong>15–30 min</strong> · TP <strong>1.8×–2.5× rango</strong> · SL borde opuesto + BE/TSL.</td></tr>
          <tr><td><strong>Oro</strong></td><td>XAU/USD</td><td>Marco <strong>5m</strong> · Sesiones <strong>Londres y NY</strong> · Rango <strong>30 min</strong> · Filtro de rango mínimo ATR para evitar días planos · TP <strong>2.0×</strong>.</td></tr>
          <tr><td><strong>Divisas Europeas</strong></td><td>GBP/USD · GBP/JPY · EUR/USD</td><td>Marco <strong>5m</strong> · Sesión <strong>Londres</strong> · Rango <strong>30 min</strong> · TP <strong>1.5×–2.0× rango</strong> · Evitar días festivos bancarios UK/US.</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- 5. SILVER BULLET -->
  <div class="strategy-card">
    <div class="strategy-card-header" style="border-left: 4px solid #475569;">
      <div class="strategy-id">
        <div class="strategy-icon-badge"><img src="{sbB64}" alt="SILVER BULLET" /></div>
        <div>
          <div class="strategy-name" style="color:#334155;">5. SILVER BULLET — Sentinel ICT (Sweep + MSS + FVG)</div>
          <div class="strategy-sub">Liquidez Institucional · Market Structure Shift · Fair Value Gap · 5 Minutos</div>
        </div>
      </div>
      <div class="pills-wrap">{_active_badge('SILVERBULLET', activeCounts)}{_risk_pill('SILVERBULLET')}<span class="strategy-pill" style="background:#475569;">ICT Liquidity</span></div>
    </div>
    <div class="strategy-body">
      <p class="strategy-desc">Opera exclusivamente dentro de ventanas horarias de alta liquidez ICT. Espera un barrido de stops (Liquidity Sweep), confirmación de cambio estructural (MSS) y retroceso al Fair Value Gap (FVG) para entrar con relación riesgo-beneficio asimétrica.</p>
      <div class="best-assets-bar"><strong>Emisoras donde funciona mejor:</strong> Activos altamente algorítmicos donde los barridos de liquidez en máximos/mínimos de sesión son frecuentes y limpios (NAS100, SPX500, XAU/USD, EUR/USD, GBP/USD).</div>
      <table class="inst-table">
        <thead><tr><th style="width:24%;">Tipo de Emisora</th><th style="width:26%;">Activos Recomendados</th><th style="width:50%;">Configuración Recomendada en ATALA.ia</th></tr></thead>
        <tbody>
          <tr><td><strong>Índices Tecnológicos</strong></td><td>NAS100 · SPX500</td><td>Marco <strong>5m</strong> · Ventanas <strong>NY AM (10:00–11:00 NY)</strong> y <strong>NY PM (14:00–15:00 NY)</strong> · <strong>R:R 1:2.5–3.0</strong> · FVG mínimo filtrado por ATR.</td></tr>
          <tr><td><strong>Oro y Majors</strong></td><td>XAU/USD · EUR/USD · GBP/USD</td><td>Marco <strong>5m</strong> · Ventanas <strong>Londres (03:00–04:00 NY)</strong> y <strong>NY AM</strong> · Confirmación estricta de Sweep + MSS · <strong>R:R 1:2.0</strong> + BE al 1:1.</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- 6. QTREND -->
  <div class="strategy-card">
    <div class="strategy-card-header" style="border-left: 4px solid #7c3aed;">
      <div class="strategy-id">
        <div class="strategy-icon-badge"><img src="{qtB64}" alt="QTREND" /></div>
        <div>
          <div class="strategy-name" style="color:#7c3aed;">6. QTREND — Confluencia SuperTrend + EMAs Q-Trend</div>
          <div class="strategy-sub">Seguimiento Tendencial Limpio · Stop Dinámico ATR · 15m / 1H</div>
        </div>
      </div>
      <div class="pills-wrap">{_active_badge('QTREND', activeCounts)}{_risk_pill('QTREND')}<span class="strategy-pill" style="background:#7c3aed;">Trend Following</span></div>
    </div>
    <div class="strategy-body">
      <p class="strategy-desc">Combina la dirección de EMAs Q-Trend con el giro y soporte dinámico de SuperTrend basado en ATR, filtrando mercados laterales para permanecer dentro de tendencias limpias y sostenidas.</p>
      <div class="best-assets-bar"><strong>Emisoras donde funciona mejor:</strong> Activos con fuertes tendencias persistentes y baja reversión lateral (Oro, Nasdaq, Criptomonedas principales y USD/JPY).</div>
      <table class="inst-table">
        <thead><tr><th style="width:24%;">Tipo de Emisora</th><th style="width:26%;">Activos Recomendados</th><th style="width:50%;">Configuración Recomendada en ATALA.ia</th></tr></thead>
        <tbody>
          <tr><td><strong>Oro e Índices</strong></td><td>XAU/USD · NAS100 · SPX500</td><td>Marco <strong>15m</strong> · SuperTrend <strong>ATR(10–14) · Mult 2.8–3.2</strong> · EMAs alineadas · Salida por giro SuperTrend + BE activado.</td></tr>
          <tr><td><strong>Criptomonedas</strong></td><td>BTC/USD · ETH/USD</td><td>Marco <strong>15m / 1H</strong> · Multiplicador más amplio (<strong>3.2–3.8</strong>) para absorber mechas · Riesgo moderado (<strong>1%–1.5%</strong>).</td></tr>
          <tr><td><strong>Forex Tendencial</strong></td><td>USD/JPY · GBP/JPY · EUR/USD</td><td>Marco <strong>15m / 1H</strong> · SuperTrend <strong>Mult 2.5–3.0</strong> · <strong>maxCrossAge 4–6 velas</strong> · Filtro de noticias macro activo · TSL SuperTrend opcional.</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- 7. ICHIMOKU -->
  <div class="strategy-card">
    <div class="strategy-card-header" style="border-left: 4px solid #0891b2;">
      <div class="strategy-id">
        <div class="strategy-icon-badge">{SVG_ICHIMOKU}</div>
        <div>
          <div class="strategy-name" style="color:#0891b2;">7. ICHIMOKU — Sentinel Kinko Hyo &amp; Doble Kumo HTF</div>
          <div class="strategy-sub">Equilibrio de Tendencia · Filtro Multi-Temporalidad (HTF) · Stop en Kijun-sen</div>
        </div>
      </div>
      <div class="pills-wrap">{_active_badge('ICHIMOKU', activeCounts)}{_risk_pill('ICHIMOKU')}<span class="strategy-pill" style="background:#0891b2;">Multi-TF Cloud</span></div>
    </div>
    <div class="strategy-body">
      <p class="strategy-desc">Opera rupturas y continuaciones fuera de la Nube Kumo respaldadas por alineación Tenkan/Kijun y validación de Doble Kumo en temporalidad superior (HTF), utilizando la línea Kijun-sen como stop loss estructural.</p>
      <div class="best-assets-bar"><strong>Emisoras donde funciona mejor:</strong> Activos macro-tendenciales con ciclos de varios días y respeto técnico a equilibrios dinámicos (USD/JPY, EUR/USD, Oro, Petróleo WTI y SPX500).</div>
      <table class="inst-table">
        <thead><tr><th style="width:24%;">Tipo de Emisora</th><th style="width:26%;">Activos Recomendados</th><th style="width:50%;">Configuración Recomendada en ATALA.ia</th></tr></thead>
        <tbody>
          <tr><td><strong>Forex Macro-Tendencial</strong></td><td>USD/JPY · EUR/USD · GBP/USD</td><td>Marco <strong>15m (HTF 1H)</strong> o <strong>1H (HTF 4H)</strong> · Estándar <strong>9 / 26 / 52</strong> · <strong>Doble Kumo HTF Activado</strong> · SL dinámico en Kijun-sen.</td></tr>
          <tr><td><strong>Commodities e Índices</strong></td><td>XAU/USD · XTI/USD · SPX500</td><td>Marco <strong>15m / 1H</strong> · <strong>Doble Kumo HTF Activado</strong> · Exigir nube Kumo gruesa a favor + TSL/Kijun para proteger rallys extendidos.</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- SECCIÓN INFORMATIVA: COMMODITIES A MEDIANO Y LARGO PLAZO + PLAZOS ESTIMADOS -->
  <div class="strategy-card" style="border: 1.5px solid #d97706;">
    <div class="strategy-card-header" style="border-left: 4px solid #d97706; background: #fffbeb;">
      <div class="strategy-id">
        <div class="strategy-icon-badge" style="font-size: 13pt; font-weight: 800; color: #b45309;">Au</div>
        <div>
          <div class="strategy-name" style="color:#b45309;">Guía de Commodities a Mediano y Largo Plazo (Swing / Tendencial)</div>
          <div class="strategy-sub">Oro (XAU/USD) · Plata (XAG/USD) · Petróleo WTI (XTI/USD) · Brent (XBR/USD) — Plazos Estimados de Resultados</div>
        </div>
      </div>
      <div class="pills-wrap"><span class="strategy-pill" style="background:#b45309;">Solo Informativo</span></div>
    </div>
    <div class="strategy-body">
      <p class="strategy-desc">Para operar commodities con horizonte de varios días o semanas sin ruido intradía, las <strong>3 estrategias recomendadas</strong> en ATALA.ia y sus plazos estimados de resultados son los siguientes (guía de referencia; no modifica automáticamente la configuración de ninguna cuenta):</p>
      <table class="inst-table">
        <thead>
          <tr>
            <th style="width:19%;">Estrategia</th>
            <th style="width:15%;">Duración / Op.</th>
            <th style="width:14%;">Frecuencia</th>
            <th style="width:16%;">Plazo Resultados</th>
            <th style="width:36%;">Cómo Configurarlo en ATALA.ia</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td><strong>1. RIDER</strong><br><span style="font-size:7pt;color:#64748b;">4h + Profit-Lock</span></td>
            <td><strong>1 a 4 días</strong><br><span style="font-size:7pt;color:#64748b;">(horas en rallies)</span></td>
            <td>2 – 4 / sem.</td>
            <td><strong>3 a 6 semanas</strong><br><span style="font-size:7pt;color:#64748b;">(~20–30 trades)</span></td>
            <td><strong>Activos:</strong> XAU/USD, XAG/USD, XTI/USD, XBR/USD.<br><strong>Parámetros:</strong> TF <strong>4h</strong> · Período <strong>180</strong> · CAR <strong>14–20</strong> · Mult <strong>1.0–1.4σ</strong> · <strong>Esperar cierre vela = ON</strong> · <strong>BE = ON</strong> · <strong>TSL = ON</strong> · Profit-Lock automático (BE &rarr; 55% &rarr; 72%).</td>
          </tr>
          <tr>
            <td><strong>2. ICHIMOKU</strong><br><span style="font-size:7pt;color:#64748b;">4h Tendencial</span></td>
            <td><strong>2 a 7 días</strong><br><span style="font-size:7pt;color:#64748b;">(1d: 1–4 sem.)</span></td>
            <td>1 – 2 / sem.</td>
            <td><strong>6 a 10 semanas</strong><br><span style="font-size:7pt;color:#64748b;">(~15–20 trades)</span></td>
            <td><strong>Activos:</strong> XAU/USD, XAG/USD, XTI/USD, XBR/USD.<br><strong>Parámetros:</strong> TF <strong>4h</strong> · Período <strong>120–180</strong> · Estándar <strong>9 / 26 / 52</strong> · <strong>R:R = 2.5–3.0</strong> · <strong>Doble Kumo HTF = ON</strong> · <strong>BE = ON</strong> · <strong>TSL = ON</strong> (stop dinámico en Kijun-sen).</td>
          </tr>
          <tr>
            <td><strong>3. RATIOS</strong><br><span style="font-size:7pt;color:#64748b;">1h / 4h Spread</span></td>
            <td><strong>2 a 10 días</strong><br><span style="font-size:7pt;color:#64748b;">por ciclo</span></td>
            <td>1 – 3 / mes</td>
            <td><strong>2 a 3 meses</strong><br><span style="font-size:7pt;color:#64748b;">(~10–15 ciclos)</span></td>
            <td><strong>Pares:</strong> XAU/USD - XAG/USD y XBR/USD - XTI/USD.<br><strong>Parámetros:</strong> TF <strong>1h</strong> o <strong>4h</strong> · Período <strong>180</strong> · Entrada <strong>Selectiva</strong> · Cierre <strong>Tolerante</strong> (o Reactivo) · Umbral <strong>0.20</strong> · <strong>BE = ON</strong> · Rubro <strong>Conservador (C)</strong>.</td>
          </tr>
        </tbody>
      </table>
      <div class="best-assets-bar" style="margin-top:6px;">
        <strong>Pasos sugeridos para activarlo sin riesgo:</strong> (1) Seleccionar la emisora y aplicar los parámetros de la tabla o presionar <strong>Calibrar</strong> en Sección 2; (2) Usar riesgo conservador de <strong>1.0%</strong> por operación para absorber <em>swaps</em> nocturnos; (3) Evaluar primeros cierres en <strong>1ª–2ª semana</strong>, validación en <strong>1 mes</strong> (RIDER + ICHIMOKU) y consolidado en <strong>2–3 meses</strong> (con RATIOS). <em>BREAKOUT, SILVER BULLET y SNIPER</em> son estrictamente intradía (5m/15m).
      </div>
    </div>
  </div>

  <div class="callout">
    <div class="callout-title">Lineamientos Institucionales de Gestión de Riesgo ATALA.ia (Aplicables a las 7 Estrategias)</div>
    <strong>1) Riesgo por Operación:</strong> 1.0% a 2.0% en cuentas patrimoniales (máximo 3.0% en perfiles agresivos), siempre con tope sobre el <em>Capital Real</em> (las ganancias flotantes nunca inflan el lotaje). &nbsp;|&nbsp;
    <strong>2) Salud de Margen:</strong> Mantener el Indicador de Margen proyectado ≥ <strong>200%</strong> en todo momento. &nbsp;|&nbsp;
    <strong>3) Noticias de Alto Impacto:</strong> Filtro de calendario económico activo en Forex, Oro e Índices (NFP, CPI, FOMC, tasas). &nbsp;|&nbsp;
    <strong>4) Calibración Semanal:</strong> Validar todo ajuste en <em>BackTesting</em> y revisar la asignación sabatina por perfil (Conservador / Moderado / Agresivo).
  </div>

  <footer class="doc-footer">
    <div><strong>ATALA.ia</strong> · Mesa Cuantitativa y Arquitectura Algorítmica{' · Uso exclusivo de ' + recipientName if isPersonal else ''}</div>
    <div>{docCode} · v2.1 · {todayStr} · {classification}</div>
  </footer>

</body>
</html>
"""


def _renderHtmlToPdf(htmlPath: Path, pdfPath: Path) -> str:
    pdfPath.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        CHROME_BIN,
        "--headless=new",
        "--disable-gpu",
        "--no-sandbox",
        "--no-pdf-header-footer",
        f"--print-to-pdf={str(pdfPath)}",
        f"file://{str(htmlPath)}",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    if res.returncode != 0 or not pdfPath.exists():
        raise RuntimeError(f"Error compilando PDF {pdfPath}: {res.stderr}")
    return str(pdfPath)


def generateMasterStrategyGuidePdf() -> str:
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    html = buildStrategyGuideHtml()
    MASTER_HTML_PATH.write_text(html, encoding="utf-8")
    pdf = _renderHtmlToPdf(MASTER_HTML_PATH, MASTER_PDF_PATH)
    logger.info(f"✅ Guía Maestra de Estrategias generada: {pdf}")
    return pdf


def _queryActiveStrategyCounts(db, accountIds: List[int]) -> Dict[str, int]:
    if not accountIds:
        return {}
    idsCsv = ",".join(str(int(x)) for x in accountIds)
    tableMap = {
        "RATIOS": "user_ratios",
        "RIDER": "userCART",
        "SNIPER": "userSNIPER",
        "BREAKOUT": "userBREAKOUT",
        "SILVERBULLET": "userSILVERBULLET",
        "QTREND": "userQTREND",
        "ICHIMOKU": "userICHIMOKU",
        "VWAP": "userVWAP",
        "PATRON4H": "userPATRON4H",
        "SPEEDBOT": "userSPEEDBOT",
    }
    counts: Dict[str, int] = {}
    for key, tbl in tableMap.items():
        try:
            cnt = db.execute(
                text(f"SELECT COUNT(*) FROM {tbl} WHERE idCuenta IN ({idsCsv}) AND operar = 1 AND COALESCE(borrado, 0) = 0")
            ).scalar()
            counts[key] = int(cnt or 0)
        except Exception:
            counts[key] = 0
    return counts


def _normalizeStrategyKey(raw: Optional[str]) -> Optional[str]:
    s = str(raw or "").strip().upper()
    if not s or "DEPÓSITO" in s or "DEPOSITO" in s or "RETIRO" in s:
        return None
    if "RATIO" in s or "COBERTURA" in s:
        return "RATIOS"
    if "RIDER" in s or "CART" in s:
        return "RIDER"
    if "SNIPER" in s:
        return "SNIPER"
    if "BREAKOUT" in s:
        return "BREAKOUT"
    if "SILVER" in s:
        return "SILVERBULLET"
    if "QTREND" in s:
        return "QTREND"
    if "ICHIMOKU" in s:
        return "ICHIMOKU"
    if "VWAP" in s:
        return "VWAP"
    if "PATRON4H" in s or "PATRON" in s:
        return "PATRON4H"
    if "SPEEDBOT" in s or "SPEED" in s:
        return "SPEEDBOT"
    return "FOREX Manual"


def _queryUserStrategyPerformance(
    db,
    accountIds: List[int],
    weekStart: Optional[datetime] = None,
    weekEnd: Optional[datetime] = None,
) -> Dict[int, List[Dict[str, Any]]]:
    if not accountIds:
        return {}
    if weekStart is None or weekEnd is None:
        weekStart, weekEnd, _ = _getTradingWeekWindow()
    idsCsv = ",".join(str(int(x)) for x in accountIds)
    rows = db.execute(
        text(f"""
            SELECT idCuenta, strategy, status, openTime, closeTime,
                   COALESCE(pnl, 0) - COALESCE(commission, 0) AS netPnl
            FROM trades
            WHERE idCuenta IN ({idsCsv})
              AND (
                (status = 'CLOSED' AND closeTime >= :wStart AND closeTime <= :wEnd)
                OR status = 'OPEN'
              )
        """),
        {"wStart": weekStart, "wEnd": weekEnd},
    ).fetchall()

    agg: Dict[int, Dict[str, Dict[str, Any]]] = {int(cid): {} for cid in accountIds}
    for cid, rawStrat, status, openTime, closeTime, netPnl in rows:
        stKey = _normalizeStrategyKey(rawStrat)
        if not stKey:
            continue
        stStatus = str(status).upper()
        # Regla semanal:
        # - RATIOS (largo plazo): incluye cerradas en la semana + todas las activas (OPEN) sin importar fecha de apertura.
        # - Resto de estrategias: solo cerradas en la semana o abiertas dentro de la semana (Dom-Vie).
        if stStatus == "OPEN" and stKey != "RATIOS":
            if openTime is None or openTime < weekStart or openTime > weekEnd:
                continue
        cidInt = int(cid)
        if cidInt not in agg:
            agg[cidInt] = {}
        bucket = agg[cidInt].setdefault(
            stKey, {"strategy": stKey, "closedOps": 0, "wins": 0, "openOps": 0, "netPnl": 0.0}
        )
        if stStatus == "CLOSED":
            val = float(netPnl or 0.0)
            bucket["closedOps"] += 1
            if val > 0:
                bucket["wins"] += 1
            bucket["netPnl"] = round(bucket["netPnl"] + val, 2)
        elif stStatus == "OPEN":
            bucket["openOps"] += 1

    orderRank = {"RATIOS": 1, "RIDER": 2, "SNIPER": 3, "BREAKOUT": 4, "SILVERBULLET": 5, "QTREND": 6, "ICHIMOKU": 7, "VWAP": 8, "PATRON4H": 9, "SPEEDBOT": 10, "FOREX Manual": 11}
    result: Dict[int, List[Dict[str, Any]]] = {}
    for cidInt, stratDict in agg.items():
        items = list(stratDict.values())
        items.sort(key=lambda x: (orderRank.get(x["strategy"], 99), -x["netPnl"]))
        result[cidInt] = items
    return result


async def dispatchStrategyGuidesViaTelegram(sendTelegram: bool = True) -> Dict[str, Any]:
    """
    Genera la Guía Institucional Maestra + una Guía Personalizada por cada usuario activo
    y las despacha vía Telegram (al canal Admin #1 y al chat privado de cada usuario).
    """
    USER_REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    masterPdf = generateMasterStrategyGuidePdf()
    summary = {"masterPdf": masterPdf, "usersGenerated": [], "telegramSent": 0, "errors": []}

    # Fase 1: Consultar toda la BD en una sesión corta y cerrarla ANTES de cualquier envío de red (evita MySQL timeout)
    adminHasChat = False
    userPayloads: List[Dict[str, Any]] = []
    weekStart, weekEnd, weekLabel = _getTradingWeekWindow()

    db = SessionLocal()
    try:
        adminRow = db.execute(text("SELECT idGrupoMsg FROM cuenta WHERE idCuenta = 1 AND Activo = 1")).fetchone()
        adminHasChat = bool(adminRow and adminRow[0])

        users = db.execute(
            text("SELECT idUsuario, username, nombre, apellidoPaterno FROM usuario WHERE status = 1 ORDER BY idUsuario ASC")
        ).fetchall()

        for idU, usr, uNom, uApe in users:
            fullName = f"{uNom} {uApe}".strip() if (uNom and uApe) else (uNom or usr)
            accs = db.execute(
                text("""
                    SELECT c.idCuenta, c.Nombre, c.Capital, c.idGrupoMsg,
                           c.riesgoPorOperacion, c.pctConservador, c.pctModerado, c.pctAgresivo
                    FROM usuarioCuenta uc
                    JOIN cuenta c ON uc.idCuenta = c.idCuenta
                    WHERE uc.idUsuario = :u AND uc.activo = 1 AND c.Activo = 1
                    ORDER BY c.idCuenta ASC
                """),
                {"u": idU},
            ).fetchall()

            if not accs:
                continue

            accList = [
                {
                    "idCuenta": r[0],
                    "nombre": r[1],
                    "capital": float(r[2] or 0.0),
                    "idGrupoMsg": r[3],
                    "riesgoPorOperacion": float(r[4] or 1.0),
                    "pctConservador": r[5],
                    "pctModerado": r[6],
                    "pctAgresivo": r[7],
                }
                for r in accs
            ]
            activeCounts = _queryActiveStrategyCounts(db, [a["idCuenta"] for a in accList])
            perfByAccount = _queryUserStrategyPerformance(db, [a["idCuenta"] for a in accList], weekStart, weekEnd)
            userPayloads.append({
                "idUsuario": idU,
                "username": usr,
                "fullName": fullName,
                "accList": accList,
                "activeCounts": activeCounts,
                "perfByAccount": perfByAccount,
            })
    finally:
        db.close()

    # Fase 2: Generar PDFs y despachar por Telegram sin mantener conexión MySQL abierta
    if sendTelegram and adminHasChat:
        try:
            from backend.services.weekendOrchestrator import encryptPdf, INSTITUTIONAL_PASSWORD
            adminProtectedPdf = str(DOCS_DIR / "ATALAia_Guia_Estrategias_Institucional_Protegido.pdf")
            encryptPdf(masterPdf, destPath=adminProtectedPdf, password=INSTITUTIONAL_PASSWORD)
            captionAdmin = (
                "📘 <b>ATALA.ia · Guía Institucional de Estrategias (Maestra)</b>\n\n"
                "Actualización semanal con los <b>7 motores cuantitativos</b>, clasificación por perfil "
                "(<b>Conservador / Moderado / Agresivo</b>), emisoras recomendadas y parámetros óptimos.\n\n"
                "🔒 <b>Documento protegido con contraseña de seguridad</b> para su apertura."
            )
            await alertaInmediata(1, captionAdmin, prioridad=True, filePath=adminProtectedPdf)
            summary["telegramSent"] += 1
            await asyncio.sleep(1.2)
        except Exception as ex:
            logger.error(f"Error enviando Guía Maestra a Admin #1: {ex}")
            summary["errors"].append(f"Admin #1: {ex}")

    for up in userPayloads:
        idU = up["idUsuario"]
        usr = up["username"]
        fullName = up["fullName"]
        accList = up["accList"]
        activeCounts = up["activeCounts"]
        perfByAccount = up["perfByAccount"]

        cleanUsr = "".join(c for c in str(usr) if c.isalnum() or c in ("_", "-")).strip() or f"user_{idU}"
        htmlPath = USER_REPORTS_DIR / f"ATALAia_Guia_Estrategias_{cleanUsr}.html"
        pdfPath = USER_REPORTS_DIR / f"ATALAia_Guia_Estrategias_{cleanUsr}.pdf"
        htmlPath.write_text(
            buildStrategyGuideHtml(
                recipientName=fullName,
                userAccounts=accList,
                activeCounts=activeCounts,
                performanceByAccount=perfByAccount,
                weekLabel=weekLabel,
            ),
            encoding="utf-8",
        )
        userPdf = _renderHtmlToPdf(htmlPath, pdfPath)
        summary["usersGenerated"].append({"user": fullName, "username": usr, "pdf": userPdf, "activeCounts": activeCounts})

        if not sendTelegram:
            continue

        chatMap: Dict[str, int] = {}
        for a in accList:
            chat = a.get("idGrupoMsg")
            if chat and str(chat).strip() and str(chat).strip() != ADMIN_EXCLUDED_CHAT:
                cStr = str(chat).strip()
                if cStr not in chatMap:
                    chatMap[cStr] = a["idCuenta"]

        if not chatMap:
            logger.info(f"Usuario {fullName}: Guía generada en {userPdf}, sin chat Telegram configurado.")
            continue

        activeSummary = ", ".join([f"{k} ({v})" for k, v in activeCounts.items() if v > 0]) or "Sin estrategias activas aún"
        captionUser = (
            f"📘 <b>ATALA.ia · Guía Personalizada de Estrategias</b>\n\n"
            f"Hola <b>{fullName}</b>:\n"
            f"Adjunto tu guía institucional actualizada con tu <b>desempeño semanal ({weekLabel})</b>, "
            f"los <b>7 motores de ATALA.ia</b>, su perfil de riesgo (<b>Conservador / Moderado / Agresivo</b>), "
            f"emisoras ideales y configuración recomendada.\n\n"
            f"• Estrategias activas en tus cuentas: <b>{activeSummary}</b>"
        )

        for chatStr, accIdSend in chatMap.items():
            try:
                logger.info(f"📤 Enviando Guía de Estrategias a {fullName} (Chat {chatStr})...")
                await alertaInmediata(accIdSend, captionUser, prioridad=True, filePath=userPdf)
                summary["telegramSent"] += 1
                await asyncio.sleep(1.2)
            except Exception as ex:
                logger.error(f"❌ Error enviando Guía a {fullName} ({chatStr}): {ex}")
                summary["errors"].append(f"{fullName} ({chatStr}): {ex}")

    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    res = asyncio.run(dispatchStrategyGuidesViaTelegram())
    print("RESULT:", res)
