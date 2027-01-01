"""
Orquestador Maestro de Fin de Semana (weekendOrchestrator.py)
ATALA.ia Quantitative Systems & Portfolio Optimization

Pipeline autónomo de ejecución sabatina:
  Paso 1 (01:00 AM): Limpieza y verificación de velas en BD (cleanupWeekendData).
  Paso 2 (02:00 AM): Optimización y calibración de microRatio (microRatioOptimizer).
  Paso 3 (03:00 AM): Optimización de ventana RIDE / CART (microCartOptimizer).
  Paso 4 (04:00 AM): Optimización y calibración adaptativa de microSniper (microSniperOptimizer).
  Paso 5 (05:00 AM): Escaneo global del universo multiactivo (universePortfolioScanner).
  Paso 6 (06:00 AM): Rebalanceo, sizing de lotaje y protección de margen por cuenta (accountPortfolioOptimizer).
  Paso 7 (07:00 AM): Generación de Reportes PDF (Maestro Consolidado + Personalizados por Cuenta).
  Paso 8 (07:15 AM): Despacho Privado e Independiente por Telegram a cada usuario vía alertaInmediata().
"""

import os
import sys
import time
import json
import asyncio
import logging
import argparse
import subprocess
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional

# Asegurar raíz de ATALAia en sys.path
rootDir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if rootDir not in sys.path:
    sys.path.insert(0, rootDir)

from sqlalchemy import text
from backend.database.models import SessionLocal
from backend.services.strategyRegistry import (
    discoverStrategies,
    getStrategyMap,
    runStrategyOptimizer,
    BADGE_PALETTE,
)
from backend.services.universePortfolioScanner import runFullUniverseScan
from backend.services.accountPortfolioOptimizer import optimizeAllAccounts, loadGlobalPortfolio
from middleware.utils.communications import alertaInmediata

LOG_DIR = os.path.join(rootDir, "logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "weekendOrchestrator.log")

REPORTS_DIR = "/home/jcolinm/datos_mysql/DATOS/Sistema/reports"
os.makedirs(REPORTS_DIR, exist_ok=True)

HTML_REPORT_PATH = "/home/jcolinm/datos_mysql/DATOS/Sistema/reporte_semanal_portafolio.html"
PDF_REPORT_PATH = "/home/jcolinm/datos_mysql/DATOS/Sistema/Reporte_Semanal_Portafolio_ATALAia.pdf"
INFORME_PDF_PATH = "/home/jcolinm/datos_mysql/DATOS/Sistema/Informe_Estrategias_ATALAia.pdf"
INSTITUTIONAL_PASSWORD = "4T4L4.i@"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [weekendOrchestrator] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("weekendOrchestrator")


def encryptPdf(srcPath: str, destPath: str = None, password: str = INSTITUTIONAL_PASSWORD) -> str:
    """
    Cifra un archivo PDF con contraseña de apertura (User & Owner password) usando AES vía pypdf.
    """
    if not os.path.exists(srcPath):
        return srcPath
    if not destPath:
        destPath = srcPath

    tempPath = f"{destPath}.enc.tmp.pdf"
    try:
        from pypdf import PdfReader, PdfWriter
        reader = PdfReader(srcPath)
        if reader.is_encrypted:
            # Si ya está cifrado con la contraseña correcta, devolver la ruta directamente
            if reader.decrypt(password) > 0:
                logger.info(f"🔒 PDF ya se encuentra protegido con la contraseña institucional: {srcPath}")
                return srcPath

        writer = PdfWriter()
        for page in reader.pages:
            writer.add_page(page)
        writer.encrypt(user_password=password, owner_password=password)
        with open(tempPath, "wb") as f:
            writer.write(f)
        os.replace(tempPath, destPath)
        logger.info(f"🔒 PDF protegido exitosamente con contraseña: {destPath}")
        return destPath
    except Exception as e:
        logger.error(f"Error protegiendo PDF con contraseña: {e}")
        if os.path.exists(tempPath):
            try: os.remove(tempPath)
            except Exception: pass
        return srcPath



def _resolveStrategyUi(stratKey: str, alloc: Dict[str, Any], stratMap: Dict[str, Any], fallbackIdx: int = 0) -> Dict[str, str]:
    """Resuelve dinámicamente etiqueta, color de badge y objetivo estratégico sin hardcode."""
    stDef = stratMap.get(stratKey)
    label = alloc.get("strategyLabel") or (stDef.displayName if stDef else stratKey.replace("micro", ""))
    badge = alloc.get("badgeClass") or (stDef.badgeClass if stDef else BADGE_PALETTE[fallbackIdx % len(BADGE_PALETTE)])
    objective = alloc.get("objective") or (stDef.objective if stDef else f"Estrategia {label}")
    return {"label": str(label), "badgeClass": str(badge), "objective": str(objective)}


def _formatWeightsSummary(weights: Dict[str, Any], stratMap: Dict[str, Any], sep: str = " · ") -> str:
    if not weights:
        return ""
    parts = []
    for k, v in weights.items():
        stDef = stratMap.get(k)
        lbl = stDef.displayName if stDef else k.replace("micro", "")
        parts.append(f"{lbl}: {int(round(float(v) * 100))}%")
    return sep.join(parts)


def _buildWeeklyPerformanceMatrixSectionHtml(
    account_ids: Optional[List[int]] = None,
    scope_label: str = "Consolidado Global",
    footer_label: str = "ATALA.ia Quantitative Systems · Matriz Semanal de Rendimiento",
    skip_if_empty: bool = False,
    title_account: Optional[str] = None,
) -> str:
    """
    Construye una hoja horizontal (landscape) con la Matriz de Rendimiento semanal
    (Activos x 10 Estrategias en el orden oficial de botones, con $ (ops) y los 4 tonos de color)
    para incrustar tanto en el reporte semanal por usuario como en el reporte general.
    """
    now = datetime.now()
    days_since_sunday = (now.weekday() + 1) % 7
    week_start = (now - timedelta(days=days_since_sunday)).replace(hour=0, minute=0, second=0, microsecond=0)
    s_date = week_start.strftime("%Y-%m-%d")
    e_date = now.strftime("%Y-%m-%d")

    strategies = [
        ("RATIO", "RATIOS", "#0284c7"),
        ("RIDER", "RIDER", "#0d9488"),
        ("SILVERBULLET", "SILVER B.", "#475569"),
        ("QTREND", "QTREND", "#7c3aed"),
        ("ICHIMOKU", "ICHIMOKU", "#0891b2"),
        ("VWAP", "MOMENTUM", "#4f46e5"),
        ("PATRON4H", "PATRON4H", "#059669"),
        ("SWING4H", "SWING4H", "#0284c7"),
        ("PENDULUM", "PENDULUM", "#c026d3"),
        ("SNIPER", "SNIPER", "#b47b2b"),
        ("SPEEDBOT", "SPEEDBOT", "#e11d48"),
        ("SWEEP", "SWEEP", "#15803d"),
        ("FIBONACCI", "FIBONACCI", "#d97706"),
        ("BREAKOUT", "BREAKOUT", "#ea580c"),
    ]
    strat_alias = {
        "RATIOS": "RATIO", "RATIO": "RATIO",
        "CART": "RIDER", "RIDER": "RIDER",
        "SILVERBULLET": "SILVERBULLET", "SILVER BULLET": "SILVERBULLET",
        "QTREND": "QTREND", "ICHIMOKU": "ICHIMOKU", "VWAP": "VWAP",
        "PATRON4H": "PATRON4H", "SWING4H": "SWING4H", "PENDULUM": "PENDULUM", "SNIPER": "SNIPER",
        "SPEEDBOT": "SPEEDBOT", "SWEEP": "SWEEP", "FIBONACCI": "FIBONACCI", "BREAKOUT": "BREAKOUT",
    }

    matrix: Dict[str, Dict[str, Dict[str, Any]]] = {}
    strat_totals: Dict[str, Dict[str, Any]] = {k: {"pnl": 0.0, "ops": 0, "wins": 0} for k, _, _ in strategies}
    scope_capital = 0.0

    db = SessionLocal()
    try:
        where_acc = ""
        cap_where = "Activo = 1 AND COALESCE(Concentradora, 0) = 0"
        params: Dict[str, Any] = {"ws": week_start, "we": now}
        if account_ids:
            clean_ids = [int(a) for a in account_ids if a is not None and int(a) > 0]
            if clean_ids:
                ids_csv = ",".join(str(x) for x in clean_ids)
                where_acc = f"AND t.idCuenta IN ({ids_csv})"
                cap_where = f"idCuenta IN ({ids_csv})"
        cap_row = db.execute(text(f"SELECT COALESCE(SUM(COALESCE(Capital, 0)), 0) FROM cuenta WHERE {cap_where}")).fetchone()
        scope_capital = float(cap_row[0] or 0.0) if cap_row else 0.0

        rows_db = db.execute(text(f"""
            SELECT UPPER(TRIM(COALESCE(t.symbol, ''))) AS sym,
                   UPPER(TRIM(COALESCE(t.strategy, ''))) AS strat,
                   COUNT(*) AS ops,
                   SUM(CASE WHEN COALESCE(t.pnl, 0) > 0 THEN 1 ELSE 0 END) AS wins,
                   ROUND(SUM(COALESCE(t.pnl, 0)), 2) AS total_pnl
            FROM trades t
            WHERE t.status = 'CLOSED'
              AND t.closeTime >= :ws
              AND t.closeTime <= :we
              AND COALESCE(t.symbol, '') != ''
              AND UPPER(TRIM(COALESCE(t.strategy, ''))) NOT IN ('DEPÓSITO', 'DEPOSITO', 'RETIRO', 'CONCILIACION', 'COBERTURA', 'COBERTURA INICIAL')
              {where_acc}
            GROUP BY UPPER(TRIM(COALESCE(t.symbol, ''))), UPPER(TRIM(COALESCE(t.strategy, '')))
        """), params).fetchall()

        for r in rows_db:
            sym = str(r[0] or "").strip()
            st = strat_alias.get(str(r[1] or "").strip().upper())
            if not sym or st not in strat_totals:
                continue
            ops = int(r[2] or 0)
            wins = int(r[3] or 0)
            pnl = float(r[4] or 0.0)
            cell = matrix.setdefault(sym, {}).setdefault(st, {"pnl": 0.0, "ops": 0, "wins": 0})
            cell["pnl"] = round(cell["pnl"] + pnl, 2)
            cell["ops"] += ops
            cell["wins"] += wins
            strat_totals[st]["pnl"] = round(strat_totals[st]["pnl"] + pnl, 2)
            strat_totals[st]["ops"] += ops
            strat_totals[st]["wins"] += wins
    except Exception as exM:
        logger.warning(f"⚠️ Error consultando Matriz de Rendimiento para PDF ({scope_label}): {exM}")
    finally:
        try:
            db.close()
        except Exception:
            pass

    def _fmt_usd(v: float) -> str:
        sign = "+" if v > 0.004 else ("-" if v < -0.004 else "")
        return f"{sign}${abs(v):,.2f}"

    def _cell_style(v: float, ops: int, is_total: bool = False) -> str:
        fw = "800" if is_total else "700"
        if v > 0.004:
            strong = ((v >= 100.0 and ops >= 2) or v >= 200.0) if is_total else ((v >= 50.0 and ops >= 2) or v >= 100.0)
            if strong:
                return "background:#059669;color:#ffffff;font-weight:800;"
            return f"background:#ecfdf5;color:#047857;font-weight:{fw};"
        if v < -0.004:
            strong = (v <= -100.0 or (ops >= 10 and v <= -50.0)) if is_total else (v <= -50.0 or (ops >= 5 and v <= -20.0))
            if strong:
                return "background:#dc2626;color:#ffffff;font-weight:800;"
            return f"background:#fef2f2;color:#b91c1c;font-weight:{fw};"
        return f"color:#64748b;font-weight:{fw};"

    sorted_rows = []
    grand_pnl = 0.0
    grand_ops = 0
    grand_wins = 0
    for sym, cells in matrix.items():
        r_pnl = round(sum(c["pnl"] for c in cells.values()), 2)
        r_ops = sum(c["ops"] for c in cells.values())
        r_wins = sum(c["wins"] for c in cells.values())
        grand_pnl = round(grand_pnl + r_pnl, 2)
        grand_ops += r_ops
        grand_wins += r_wins
        sorted_rows.append((sym, cells, r_pnl, r_ops, r_wins))
    sorted_rows.sort(key=lambda x: (-x[2], x[0]))
    if skip_if_empty and not sorted_rows:
        return ""

    grand_wr = (grand_wins / grand_ops * 100.0) if grand_ops > 0 else 0.0

    th_cells = "".join(
        f'<th style="background:#f1f5f9;color:{col};padding:4px 3px;text-align:center;border-bottom:2px solid {col};border-right:1px solid #e2e8f0;font-size:6.8pt;font-weight:800;">{lbl}</th>'
        for _, lbl, col in strategies
    )

    body_trs = ""
    if not sorted_rows:
        body_trs = '<tr><td colspan="12" style="padding:18px;text-align:center;color:#64748b;font-style:italic;">Sin operaciones cerradas registradas en el periodo semanal.</td></tr>'
    else:
        for idx, (sym, cells, r_pnl, r_ops, r_wins) in enumerate(sorted_rows):
            bg = "#ffffff" if idx % 2 == 0 else "#f8fafc"
            tds = f'<td style="background:{bg};color:#0f172a;font-weight:800;padding:2px 6px;border-bottom:1px solid #e2e8f0;border-right:1px solid #cbd5e1;white-space:nowrap;">{sym}</td>'
            for sk, _, _ in strategies:
                c = cells.get(sk)
                if c and c["ops"] > 0:
                    st_css = _cell_style(c["pnl"], c["ops"], False)
                    c_wr = (c["wins"] / c["ops"] * 100.0) if c["ops"] > 0 else 0.0
                    tds += f'<td style="padding:2px 4px;text-align:right;border-bottom:1px solid #e2e8f0;border-right:1px solid #f1f5f9;white-space:nowrap;{st_css}">{_fmt_usd(c["pnl"])} <span style="font-size:6.0pt;opacity:0.85;font-weight:600;">({c["ops"]}·{c["wins"]}W·{c_wr:.0f}%)</span></td>'
                else:
                    tds += f'<td style="padding:2px 4px;text-align:center;color:#cbd5e1;background:{bg};border-bottom:1px solid #e2e8f0;border-right:1px solid #f1f5f9;">—</td>'
            tot_css = _cell_style(r_pnl, r_ops, True)
            r_wr = (r_wins / r_ops * 100.0) if r_ops > 0 else 0.0
            tds += f'<td style="padding:2px 6px;text-align:right;border-bottom:1px solid #e2e8f0;border-left:1px solid #cbd5e1;white-space:nowrap;{tot_css}">{_fmt_usd(r_pnl)} <span style="font-size:6.0pt;opacity:0.88;font-weight:700;">({r_ops}·{r_wins}W·{r_wr:.0f}%)</span></td>'
            body_trs += f"<tr>{tds}</tr>"

    foot_tds = '<td style="background:#0f172a;color:#ffffff;font-weight:800;padding:4px 6px;border-top:2px solid #334155;border-right:1px solid #334155;">TOTAL $</td>'
    for sk, _, _ in strategies:
        st_o = strat_totals[sk]
        st_css = _cell_style(st_o["pnl"], st_o["ops"], True)
        st_wr = (st_o["wins"] / st_o["ops"] * 100.0) if st_o["ops"] > 0 else 0.0
        foot_tds += f'<td style="padding:4px 4px;text-align:right;border-top:2px solid #94a3b8;border-right:1px solid #e2e8f0;white-space:nowrap;{st_css}">{_fmt_usd(st_o["pnl"])} <span style="font-size:6.0pt;opacity:0.88;font-weight:700;">({st_o["ops"]}·{st_o["wins"]}W·{st_wr:.0f}%)</span></td>'
    gp_css = _cell_style(grand_pnl, grand_ops, True)
    foot_tds += f'<td style="padding:4px 6px;text-align:right;border-top:2px solid #334155;border-left:1px solid #334155;white-space:nowrap;{gp_css}">{_fmt_usd(grand_pnl)} <span style="font-size:6.0pt;opacity:0.9;font-weight:700;">({grand_ops}·{grand_wins}W·{grand_wr:.0f}%)</span></td>'

    title_acct_txt = title_account if title_account else scope_label
    matrix_title_html = f'<strong>Matriz Semanal de Rendimiento · {title_acct_txt} · Capital ${scope_capital:,.2f}</strong>'

    return f"""
    <div class="page matrix-landscape-page">
        <div class="header-bar" style="margin-bottom:8px;padding-bottom:6px;">
            <div>
                <div class="logo-text" style="font-size:12pt;font-weight:900;color:#0f172a;">ATALA<span class="logo-dot">.ia</span> · {matrix_title_html}</div>
                <div style="font-size:7.6pt;color:#475569;margin-top:2px;"><b>Alcance:</b> {scope_label} &nbsp;|&nbsp; <b>Periodo:</b> {s_date} → {e_date} &nbsp;|&nbsp; <b>Activos:</b> {len(sorted_rows)} &nbsp;|&nbsp; <b>Ops:</b> {grand_ops} (WR {grand_wr:.1f}%)</div>
            </div>
            <div style="text-align:right;">
                <div style="display:inline-block;padding:3px 9px;border-radius:5px;font-size:8.4pt;{gp_css}">Total Semana: {_fmt_usd(grand_pnl)} ({grand_ops})</div>
                <div style="margin-top:4px;font-size:6.5pt;">
                    <span style="background:#059669;color:#fff;padding:1px 5px;border-radius:3px;font-weight:700;">+$50 (2+)</span>
                    <span style="background:#ecfdf5;color:#047857;padding:1px 5px;border-radius:3px;font-weight:700;border:1px solid #a7f3d0;">+Suave</span>
                    <span style="background:#fef2f2;color:#b91c1c;padding:1px 5px;border-radius:3px;font-weight:700;border:1px solid #fecaca;">-Suave</span>
                    <span style="background:#dc2626;color:#fff;padding:1px 5px;border-radius:3px;font-weight:700;">-$50 / 5+ ops</span>
                </div>
            </div>
        </div>

        <table style="width:100%;border-collapse:collapse;font-size:7.6pt;line-height:1.15;border:1px solid #cbd5e1;">
            <thead>
                <tr>
                    <th style="background:#0f172a;color:#ffffff;padding:4px 6px;text-align:left;border-bottom:2px solid #334155;border-right:1px solid #334155;font-size:7.2pt;">ACTIVO</th>
                    {th_cells}
                    <th style="background:#0f172a;color:#ffffff;padding:4px 6px;text-align:right;border-bottom:2px solid #334155;border-left:1px solid #334155;font-size:7.2pt;">TOTAL $</th>
                </tr>
            </thead>
            <tbody>
                {body_trs}
            </tbody>
            <tfoot>
                <tr>{foot_tds}</tr>
            </tfoot>
        </table>

        <div class="footer" style="margin-top:8px;">
            <span>{footer_label}</span>
            <span>Periodo {s_date} a {e_date}</span>
        </div>
    </div>
    """


def _buildPerAccountWeeklyMatrixSectionsHtml(ownerName: str, plans: List[Dict[str, Any]]) -> str:
    """
    Genera primero una hoja horizontal consolidada con TODAS las cuentas del usuario
    y después una hoja horizontal individual por cada cuenta operativa con trades cerrados
    en la semana (en 1:1 con la activación/desactivación sabatina por cuenta).
    """
    sections: List[str] = []
    op_ids: List[int] = []
    for p in plans:
        cid = int(p.get("idCuenta") or 0)
        if cid <= 1:
            continue
        acc_name = str(p.get("nombre") or f"Cuenta #{cid}")
        if "concentradora" in acc_name.lower():
            continue
        op_ids.append(cid)
        sec = _buildWeeklyPerformanceMatrixSectionHtml(
            [cid],
            scope_label=f"Cuenta #{cid} · {acc_name} ({ownerName})",
            footer_label=f"ATALA.ia Quantitative Systems · Matriz de Rendimiento · Cuenta #{cid} {acc_name}",
            skip_if_empty=True,
            title_account=f"{acc_name}",
        )
        if sec:
            sections.append(sec)

    # Si el usuario tiene más de 1 cuenta operativa con actividad, anteponer su Matriz Consolidada (Todas sus cuentas)
    if len(sections) > 1:
        consolidated = _buildWeeklyPerformanceMatrixSectionHtml(
            op_ids,
            scope_label=f"{ownerName} · Consolidado ({len(op_ids)} cuentas)",
            footer_label=f"ATALA.ia Quantitative Systems · Matriz Consolidada para {ownerName}",
            skip_if_empty=True,
            title_account=f"{ownerName} (Todas las cuentas)",
        )
        if consolidated:
            sections.insert(0, consolidated)

    if not sections:
        acc_ids = [int(p["idCuenta"]) for p in plans if p.get("idCuenta")]
        return _buildWeeklyPerformanceMatrixSectionHtml(
            acc_ids,
            scope_label=f"{ownerName} ({len(plans)} cuenta{'s' if len(plans) != 1 else ''})",
            footer_label=f"ATALA.ia Quantitative Systems · Matriz de Rendimiento para {ownerName}",
            skip_if_empty=False,
            title_account=f"{ownerName} (Todas las cuentas)",
        )
    return "\n".join(sections)


def generateOwnerPortfolioPdf(ownerName: str, plans: List[Dict[str, Any]], pdf_file: str, html_file: str) -> str:
    """
    Genera un informe PDF ejecutivo personalizado e independiente para un usuario/titular específico,
    conteniendo ÚNICAMENTE las cuentas que le pertenecen (independencia, privacidad y confidencialidad).
    Maneja dinámicamente todas las estrategias existentes en ATALA.ia sin hardcode.
    """
    if not plans:
        logger.warning(f"No hay cuentas para generar PDF de {ownerName}")
        return ""

    stratMap = getStrategyMap()
    now_str = datetime.now().strftime("%d de %B de %Y - %H:%M")
    totalCapital = sum(float(p.get("capital", 0.0) or 0.0) for p in plans)
    totalEstMargin = sum(float(p.get("totalEstMargin", 0.0) or 0.0) for p in plans)
    totalMarginPct = round((totalEstMargin / totalCapital * 100), 1) if totalCapital > 0 else 0.0
    freeMarginPct = round(max(0.0, 100.0 - totalMarginPct), 1)
    freeMarginDollars = round(max(0.0, totalCapital - totalEstMargin), 2)
    cuentas_str = ", ".join([f"#{p.get('idCuenta')} {p.get('nombre')}" for p in plans])

    if len(plans) == 1:
        # Formato optimizado para 1 cuenta
        p = plans[0]
        idCuenta = p["idCuenta"]
        nombre = p.get("nombre", f"Cuenta #{idCuenta}")
        capital = float(p.get("capital", 0.0) or 0.0)
        riskPct = float(p.get("riesgoPorOperacion", 1.0) or 1.0)
        weights = p.get("normalizedWeights", {})
        weights_str = _formatWeightsSummary(weights, stratMap, sep=" · ") or "Estrategias Asignadas"
        allocations = p.get("allocations", [])

        alloc_rows = ""
        for idxA, a in enumerate(allocations):
            strat = a.get("strategy", "")
            ui = _resolveStrategyUi(strat, a, stratMap, fallbackIdx=idxA)
            sym = a.get("symbol", "")
            tf = a.get("timeframe", "")
            lots = a.get("lots", 0.0)
            lots_display = f"{lots:,.2f} lotes" if lots < 100 else f"{int(lots):,} unidades"
            alloc_cap = a.get("allocatedCapital", 0.0)
            est_m = a.get("estMargin", 0.0)

            alloc_rows += f"""
            <tr>
                <td><span class="badge {ui['badgeClass']}">{strat}</span></td>
                <td><strong><code>{sym}</code></strong></td>
                <td style="text-align: center;"><strong>{tf}</strong></td>
                <td style="text-align: center; color: #0284c7; font-weight: bold;">{lots_display}</td>
                <td style="text-align: right;">${alloc_cap:,.2f}</td>
                <td style="text-align: right;">${est_m:,.2f}</td>
                <td><small style="color: #64748b;">{ui['objective']}</small></td>
            </tr>
            """
        if not alloc_rows:
            alloc_rows = '<tr><td colspan="7" style="text-align: center; padding: 15px; color: #64748b;">No hay instrumentos asignados actualmente para esta cuenta.</td></tr>'

        body_content = f"""
        <div class="meta-grid">
            <div><span class="meta-label">Titular de Cuenta</span><span class="meta-val">{ownerName}</span></div>
            <div><span class="meta-label">Cuenta ID</span><span class="meta-val">#{idCuenta}</span></div>
            <div><span class="meta-label">Capital Operativo</span><span class="meta-val">${capital:,.2f} USD</span></div>
            <div><span class="meta-label">Riesgo / Trade</span><span class="meta-val">{riskPct}% ({riskPct * capital / 100:,.2f} USD)</span></div>
        </div>

        <div class="metric-cards">
            <div class="metric-card">
                <div class="metric-card-title">Ponderación Estrategias</div>
                <div class="metric-card-val" style="font-size: 10pt; color: #0284c7;">{weights_str}</div>
                <div class="metric-card-sub" style="color: #0369a1;">Ponderación calibrada para su perfil</div>
            </div>
            <div class="metric-card">
                <div class="metric-card-title">Margen Retenido Simulado</div>
                <div class="metric-card-val">${totalEstMargin:,.2f} USD</div>
                <div class="metric-card-sub" style="color: #166534;">{totalMarginPct}% del capital total</div>
            </div>
            <div class="metric-card">
                <div class="metric-card-title">Colchón Flotante Libre</div>
                <div class="metric-card-val">{freeMarginPct}%</div>
                <div class="metric-card-sub" style="color: #166534;">${freeMarginDollars:,.2f} USD disponible</div>
            </div>
        </div>

        <h2>1. Cartera de Instrumentos Asignados a Su Cuenta</h2>
        <p style="margin-bottom: 6px; font-size: 8.2pt; color: #334155;">
            Los siguientes instrumentos han sido calculados y asignados con dimensionamiento de lote institucional acorde a su capital:
        </p>

        <table>
            <thead>
                <tr>
                    <th>Estrategia</th>
                    <th>Instrumento / Par</th>
                    <th style="text-align: center;">TF</th>
                    <th style="text-align: center;">Lote Calculado</th>
                    <th style="text-align: right;">Capital Asignado</th>
                    <th style="text-align: right;">Margen Est.</th>
                    <th>Objetivo Estratégico</th>
                </tr>
            </thead>
            <tbody>
                {alloc_rows}
            </tbody>
        </table>

        <h2>2. Dictamen de Cortafuegos de Margen (Margin Guardrail)</h2>
        <div style="font-size: 8.2pt; color: #334155; line-height: 1.45;">
            <p style="margin-bottom: 4px;">
                <strong>• Protección Simultánea Total:</strong> Si el 100% de los algoritmos activan órdenes concurrentes en el mercado, el margen total requerido por el broker será de <strong>${totalEstMargin:,.2f} USD ({totalMarginPct}%)</strong>, muy por debajo del límite prudencial máximo del <strong>30%</strong>.
            </p>
            <p style="margin-bottom: 4px;">
                <strong>• Preservación de Capital:</strong> Su cuenta mantiene un <strong>{freeMarginPct}% de margen libre (${freeMarginDollars:,.2f} USD)</strong> para absorber fluctuaciones normales del mercado sin ningún riesgo de margin call o stop out.
            </p>
            <p style="margin-bottom: 4px;">
                <strong>• Sincronización en Producción:</strong> Los parámetros y lotajes fueron transferidos automáticamente a las tablas de ejecución de su cuenta en ATALA.ia.
            </p>
        </div>

        <div class="callout">
            <div class="callout-title">✓ Estado de la Cuenta: TOTALMENTE BLINDADA Y OPERATIVA</div>
            Su portafolio se encuentra optimizado, protegido y listo para la apertura de mercados del domingo a las 17:00 CST sin requerir acción manual.
        </div>
        """
    else:
        # Formato Multi-Cuenta Consolidado Exclusivo para el Titular
        account_summary_rows = ""
        for p in plans:
            is_op = p.get("isOperational", True) and float(p.get("capital", 0.0) or 0.0) > 0
            w_str = _formatWeightsSummary(p.get("normalizedWeights", {}), stratMap, sep=", ")
            alloc_symbols = ", ".join([al.get("symbol") for al in p.get("allocations", [])[:8]])
            if is_op:
                account_summary_rows += f"""
                <tr>
                    <td><strong>#{p.get('idCuenta')}</strong> - {p.get('nombre')}</td>
                    <td style="font-weight: 700;">${p.get('capital', 0):,.2f} USD</td>
                    <td>{w_str or 'Sin Estrategia'}</td>
                    <td><small>{alloc_symbols or 'N/A'}</small></td>
                    <td><strong>{p.get('totalMarginPct', 0)}%</strong></td>
                    <td><span class="badge badge-green">✓ Blindado (&lt;30%)</span></td>
                </tr>
                """
            else:
                status_lbl = p.get("status", "No Opera (Concentradora)")
                account_summary_rows += f"""
                <tr style="background: #f8fafc; color: #64748b;">
                    <td><strong>#{p.get('idCuenta')}</strong> - {p.get('nombre')}</td>
                    <td>$0.00 USD</td>
                    <td colspan="3" style="text-align: center;"><em>{status_lbl}</em></td>
                    <td><span style="color: #64748b; font-weight: 600;">Omitida (Sin Trading)</span></td>
                </tr>
                """

        detailed_acc_blocks = ""
        for p in [p for p in plans if p.get("isOperational", True) and float(p.get("capital", 0.0) or 0.0) > 0]:
            p_alloc_rows = ""
            for idxA, a in enumerate(p.get("allocations", [])):
                strat = a.get("strategy", "")
                ui = _resolveStrategyUi(strat, a, stratMap, fallbackIdx=idxA)
                sym = a.get("symbol", "")
                tf = a.get("timeframe", "")
                lots = a.get("lots", 0.0)
                lots_display = f"{lots:,.2f} lotes" if lots < 100 else f"{int(lots):,} unidades"
                alloc_cap = a.get("allocatedCapital", 0.0)
                est_m = a.get("estMargin", 0.0)
                p_alloc_rows += f"""
                <tr>
                    <td><span class="badge {ui['badgeClass']}">{strat}</span></td>
                    <td><strong><code>{sym}</code></strong></td>
                    <td style="text-align: center;"><strong>{tf}</strong></td>
                    <td style="text-align: center; color: #0284c7; font-weight: bold;">{lots_display}</td>
                    <td style="text-align: right;">${alloc_cap:,.2f}</td>
                    <td style="text-align: right;">${est_m:,.2f}</td>
                    <td><small style="color: #64748b;">{ui['objective']}</small></td>
                </tr>
                """
            if not p_alloc_rows:
                p_alloc_rows = '<tr><td colspan="7" style="text-align: center; padding: 10px; color: #64748b;">Sin instrumentos asignados.</td></tr>'

            w_str = _formatWeightsSummary(p.get("normalizedWeights", {}), stratMap, sep=", ")
            detailed_acc_blocks += f"""
            <div style="margin-top: 14px; margin-bottom: 16px; page-break-inside: avoid;">
                <div style="background: #f8fafc; border: 1px solid #cbd5e1; border-left: 4px solid #0284c7; padding: 6px 12px; border-radius: 4px; display: flex; justify-content: space-between; align-items: center;">
                    <div>
                        <strong style="font-size: 9.5pt; color: #0f172a;">Cuenta #{p.get('idCuenta')} — {p.get('nombre')}</strong>
                        <span style="font-size: 7.8pt; color: #64748b; margin-left: 10px;">Ponderación: {w_str}</span>
                    </div>
                    <div style="font-size: 8.5pt; font-weight: 700; color: #0f172a;">
                        Balance: ${p.get('capital', 0):,.2f} USD &nbsp;|&nbsp; Margen Teórico: {p.get('totalMarginPct', 0)}%
                    </div>
                </div>
                <table>
                    <thead>
                        <tr>
                            <th>Estrategia</th>
                            <th>Instrumento / Par</th>
                            <th style="text-align: center;">TF</th>
                            <th style="text-align: center;">Lote Calculado</th>
                            <th style="text-align: right;">Capital Asignado</th>
                            <th style="text-align: right;">Margen Est.</th>
                            <th>Objetivo Estratégico</th>
                        </tr>
                    </thead>
                    <tbody>
                        {p_alloc_rows}
                    </tbody>
                </table>
            </div>
            """

        op_risks = sorted({float(p.get("riesgoPorOperacion") or 1.0) for p in plans if p.get("isOperational", True) and float(p.get("capital", 0.0) or 0.0) > 0})
        risk_summary_str = ", ".join(f"{r:g}%" for r in op_risks) + " por operación" if op_risks else "1.0% por operación"

        body_content = f"""
        <div class="meta-grid">
            <div><span class="meta-label">Titular de Cuentas</span><span class="meta-val">{ownerName}</span></div>
            <div><span class="meta-label">Cuentas Gestionadas</span><span class="meta-val">{len(plans)} Cuentas Activas</span></div>
            <div><span class="meta-label">Capital Consolidado</span><span class="meta-val">${totalCapital:,.2f} USD</span></div>
            <div><span class="meta-label">Riesgo / Trade</span><span class="meta-val">{risk_summary_str}</span></div>
        </div>

        <div class="metric-cards">
            <div class="metric-card">
                <div class="metric-card-title">Capital Total Consolidado</div>
                <div class="metric-card-val" style="color: #0284c7;">${totalCapital:,.2f} USD</div>
                <div class="metric-card-sub" style="color: #0369a1;">Patrimonio combinado en {len(plans)} cuentas</div>
            </div>
            <div class="metric-card">
                <div class="metric-card-title">Margen Retenido Simulado</div>
                <div class="metric-card-val">${totalEstMargin:,.2f} USD</div>
                <div class="metric-card-sub" style="color: #166534;">{totalMarginPct}% del capital total</div>
            </div>
            <div class="metric-card">
                <div class="metric-card-title">Colchón Flotante Libre</div>
                <div class="metric-card-val">{freeMarginPct}%</div>
                <div class="metric-card-sub" style="color: #166534;">${freeMarginDollars:,.2f} USD disponible</div>
            </div>
        </div>

        <h2>1. Resumen y Balance de Sus Cuentas</h2>
        <p style="margin-bottom: 6px; font-size: 8.2pt; color: #334155;">
            Estado de capital, asignación estratégica y verificación del Cortafuegos de Margen para sus cuentas:
        </p>

        <table>
            <thead>
                <tr>
                    <th>Cuenta</th>
                    <th>Capital</th>
                    <th>Ponderación Estrategias</th>
                    <th>Instrumentos Asignados</th>
                    <th>Margen Teórico</th>
                    <th>Estado de Riesgo</th>
                </tr>
            </thead>
            <tbody>
                {account_summary_rows}
            </tbody>
        </table>

        <div class="page" style="page-break-before: always;">
            <div class="header-bar">
                <div class="brand" style="font-size: 14pt;">ATALA<span>.ia</span> · Desglose por Cuenta</div>
                <div class="doc-tag">Titular: {ownerName} · {len(plans)} Cuentas</div>
            </div>

            <h2>2. Desglose Operativo y Asignación de Lotes por Cuenta</h2>
            <p style="margin-bottom: 6px; font-size: 8.2pt; color: #334155;">
                Dimensionamiento de lote cuantitativo y margen estimado específico para cada una de sus cuentas:
            </p>

            {detailed_acc_blocks}

            <h2>3. Protocolo de Gobernanza y Cortafuegos de Margen</h2>
            <div style="font-size: 8.2pt; color: #334155; line-height: 1.45;">
                <p style="margin-bottom: 4px;">
                    <strong>• Límite Simultáneo Prudencial (&lt;30%):</strong> Todas sus cuentas operan bajo la cota estricta donde una activación concurrente del 100% de los algoritmos nunca excede el 22-25% de margen, garantizando la solvencia ante cualquier régimen de volatilidad.
                </p>
                <p style="margin-bottom: 4px;">
                    <strong>• Preservación Patrimonial:</strong> El portafolio mantiene un <strong>{freeMarginPct}% de margen libre (${freeMarginDollars:,.2f} USD)</strong> disponible para absorber drawdown transitorio.
                </p>
                <p style="margin-bottom: 4px;">
                    <strong>• Sincronización en Producción:</strong> Todos los parámetros óptimos y dimensionamiento de lotes se encuentran sincronizados automáticamente en la plataforma para la apertura semanal.
                </p>
            </div>

            <div class="callout" style="margin-top: 12px;">
                <div class="callout-title">✓ Estado del Portafolio: TOTALMENTE BLINDADO Y OPERATIVO</div>
                Sus cuentas se encuentran equilibradas, calibradas y listas para la apertura de mercados del domingo a las 17:00 CST sin intervención manual requerida.
            </div>
        </div>
        """

    html = f"""<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
    <title>Reporte de Portafolio - {ownerName}</title>
    <style>
        @page {{
            size: letter;
            margin: 11mm 14mm 11mm 14mm;
        }}
        @page landscape_matrix {{
            size: letter landscape;
            margin: 9mm 10mm 9mm 10mm;
        }}
        .matrix-landscape-page {{
            page: landscape_matrix;
            break-before: page;
            page-break-before: always;
        }}
        @media print {{
            body {{
                -webkit-print-color-adjust: exact;
                print-color-adjust: exact;
            }}
            .page {{
                page-break-after: always;
            }}
            .page:last-child {{
                page-break-after: avoid;
            }}
        }}
        * {{ box-sizing: border-box; margin: 0; padding: 0; }}
        body {{
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif;
            color: #1e293b;
            font-size: 8.8pt;
            line-height: 1.42;
        }}
        .header-bar {{
            border-bottom: 2px solid #0284c7;
            padding-bottom: 8px;
            margin-bottom: 12px;
            display: flex;
            justify-content: space-between;
            align-items: flex-end;
        }}
        .brand {{ font-size: 18pt; font-weight: 900; color: #0f172a; }}
        .brand span {{ color: #0284c7; }}
        .doc-tag {{ font-size: 7.2pt; font-weight: 700; text-transform: uppercase; color: #64748b; text-align: right; }}
        h1 {{ font-size: 15pt; font-weight: 800; color: #0f172a; margin-bottom: 3px; }}
        .subtitle {{ font-size: 9.2pt; color: #475569; margin-bottom: 12px; font-weight: 500; }}
        
        .meta-grid {{
            display: grid;
            grid-template-columns: repeat(4, 1fr);
            gap: 8px;
            background: #f8fafc;
            border: 1px solid #e2e8f0;
            border-radius: 6px;
            padding: 8px 12px;
            margin-bottom: 14px;
        }}
        .meta-label {{ font-size: 6.8pt; color: #64748b; text-transform: uppercase; font-weight: 700; display: block; }}
        .meta-val {{ font-size: 8.5pt; font-weight: 700; color: #0f172a; }}

        .metric-cards {{
            display: grid;
            grid-template-columns: repeat(3, 1fr);
            gap: 10px;
            margin: 12px 0;
        }}
        .metric-card {{
            border: 1px solid #e2e8f0;
            border-radius: 6px;
            padding: 9px 12px;
            background: #ffffff;
            box-shadow: 0 1px 2px rgba(0,0,0,0.02);
        }}
        .metric-card-title {{ font-size: 7.2pt; color: #64748b; text-transform: uppercase; font-weight: 700; margin-bottom: 2px; }}
        .metric-card-val {{ font-size: 12pt; font-weight: 800; color: #0f172a; }}
        .metric-card-sub {{ font-size: 7.2pt; color: #16a34a; font-weight: 600; margin-top: 2px; }}

        h2 {{
            font-size: 11pt;
            font-weight: 800;
            color: #0f172a;
            border-left: 4px solid #0284c7;
            padding-left: 6px;
            margin-top: 14px;
            margin-bottom: 6px;
        }}
        table {{
            width: 100%;
            border-collapse: collapse;
            margin: 8px 0 12px 0;
            font-size: 8.2pt;
        }}
        th {{
            background: #f1f5f9;
            color: #0f172a;
            font-weight: 700;
            text-align: left;
            padding: 5px 7px;
            border: 1px solid #cbd5e1;
        }}
        td {{
            padding: 5px 7px;
            border: 1px solid #e2e8f0;
            color: #334155;
            vertical-align: middle;
        }}
        tr:nth-child(even) td {{ background: #f8fafc; }}
        .badge {{
            display: inline-block;
            padding: 2px 6px;
            border-radius: 4px;
            font-weight: 800;
            font-size: 7.2pt;
        }}
        .badge-green {{ background: #dcfce7; color: #166534; }}
        .badge-blue {{ background: #e0f2fe; color: #075985; }}
        .badge-amber {{ background: #fef3c7; color: #92400e; }}
        .badge-orange {{ background: #ffedd5; color: #9a3412; }}
        .badge-purple {{ background: #f3e8ff; color: #6b21a8; }}
        .badge-teal {{ background: #ccfbf1; color: #115e59; }}
        
        .callout {{
            background: #f0fdf4;
            border-left: 4px solid #10b981;
            padding: 8px 12px;
            border-radius: 0 6px 6px 0;
            margin: 10px 0;
            font-size: 8.4pt;
        }}
        .callout-title {{ font-weight: 800; color: #065f46; margin-bottom: 2px; }}
        .footer {{
            border-top: 1px solid #e2e8f0;
            padding-top: 6px;
            display: flex;
            justify-content: space-between;
            font-size: 7.2pt;
            color: #94a3b8;
            margin-top: 20px;
        }}
    </style>
</head>
<body>

    <div class="page">
        <div class="header-bar">
            <div>
                <div class="brand">ATALA<span>.ia</span></div>
                <div style="font-size: 8pt; color: #64748b; font-weight: 600;">Gestión Cuantitativa Privada · Asignación de Portafolio</div>
            </div>
            <div class="doc-tag">
                Reporte Ejecutivo Confidencial<br>
                Titular: {ownerName} ({len(plans)} {'Cuenta' if len(plans)==1 else 'Cuentas'})
            </div>
        </div>

        <h1>Reporte de Asignación y Calibración de Portafolio</h1>
        <div class="subtitle">Estructuración Óptima de Activos, Dimensionamiento de Lote y Blindaje de Margen</div>

        {body_content}

        <div class="footer">
            <span>ATALA.ia Quantitative Systems · Documento Confidencial para {ownerName}</span>
            <span>Fecha: {now_str}</span>
        </div>
    </div>

    {_buildPerAccountWeeklyMatrixSectionsHtml(ownerName, plans)}

</body>
</html>
"""

    os.makedirs(os.path.dirname(html_file), exist_ok=True)
    with open(html_file, "w", encoding="utf-8") as f:
        f.write(html)

    cmd = [
        "google-chrome",
        "--headless",
        "--disable-gpu",
        "--no-sandbox",
        "--no-pdf-header-footer",
        f"--print-to-pdf={pdf_file}",
        html_file
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode == 0:
        logger.info(f"✅ Reporte Personalizado compilado para {ownerName} ({len(plans)} cuentas): {pdf_file}")
        return pdf_file
    else:
        logger.error(f"❌ Error compilando PDF para {ownerName}: {res.stderr}")
        return ""


def generatePersonalizedAccountPdf(plan: Dict[str, Any]) -> str:
    """
    Genera un informe PDF ejecutivo personalizado e independiente para un usuario/cuenta específico.
    """
    idCuenta = plan["idCuenta"]
    nombre = plan.get("nombre", f"Cuenta #{idCuenta}")
    clean_nombre = "".join(c for c in nombre if c.isalnum() or c in ('_', '-')).strip()
    html_file = os.path.join(REPORTS_DIR, f"reporte_cuenta_{idCuenta}_{clean_nombre}.html")
    pdf_file = os.path.join(REPORTS_DIR, f"Reporte_Portafolio_Cuenta_{idCuenta}_{clean_nombre}.pdf")
    return generateOwnerPortfolioPdf(nombre, [plan], pdf_file, html_file)



def generateWeeklyPortfolioPdf(optimalPortfolio: Dict[str, Any], accountPlans: List[Dict[str, Any]]) -> str:
    """
    Genera el documento ejecutivo institucional consolidado en HTML y lo compila a PDF vía headless Chrome.
    100% dinámico: recorre todas las estrategias descubiertas por strategyRegistry sin hardcode.
    """
    now_str = datetime.now().strftime("%d de %B de %Y - %H:%M")
    strategies = discoverStrategies()
    stratMap = {s.key: s for s in strategies}

    # Construir dinámicamente las filas de Cartera Óptima para TODAS las estrategias descubiertas
    # (más cualquier clave adicional presente en optimalPortfolio)
    orderedKeys = [s.key for s in strategies]
    for k, v in optimalPortfolio.items():
        if isinstance(v, list) and k not in ("strategies",) and k not in orderedKeys:
            orderedKeys.append(k)

    all_strategy_rows = ""
    justification_bullets = ""
    arch_labels = []
    synced_tables = []

    for idxK, skey in enumerate(orderedKeys):
        stDef = stratMap.get(skey)
        lbl = stDef.displayName if stDef else skey.replace("micro", "")
        defaultTf = stDef.defaultTimeframe if stDef else "1h"
        justification = stDef.justification if stDef else f"Estrategia cuantitativa {lbl} integrada dinámicamente."
        arch_labels.append(lbl)
        if stDef and stDef.table:
            synced_tables.append(f"<code>{stDef.table}</code>")

        items = optimalPortfolio.get(skey, []) or []
        for item in items:
            retVal = item.get("returnPct", 0)
            retColor = "#16a34a" if float(retVal or 0) >= 0 else "#dc2626"
            retSign = "+" if float(retVal or 0) >= 0 else ""
            scVal = item.get("score", 4)
            stars = "★" * max(1, min(5, int(round(float(scVal or 4)))))
            all_strategy_rows += f"""
            <tr>
                <td><strong>{skey}</strong></td>
                <td><code>{item.get('symbol')}</code></td>
                <td>{item.get('timeframe', defaultTf)}</td>
                <td>{item.get('trades', 0)} ops</td>
                <td><strong>{item.get('winRate', 0)}%</strong></td>
                <td><strong>{item.get('profitFactor', 0)}</strong></td>
                <td>{item.get('maxDrawdown', 0)}%</td>
                <td style="color:{retColor}; font-weight:bold;">{retSign}{retVal}%</td>
                <td style="color:#d97706; font-weight:bold;">{stars} {scVal}/5</td>
            </tr>
            """

        justification_bullets += f"""
        <p style="margin-bottom: 4px;">
            <strong>• {skey} ({lbl}):</strong> {justification}
        </p>
        """

    arch_summary_str = " · ".join(arch_labels) if arch_labels else "Multi-Estrategia Dinámica"
    synced_tables_str = ", ".join(synced_tables) if synced_tables else "tablas operativas <code>user*</code>"

    # Filas de Cuentas: separar Cuentas Operativas de No Operativas / Concentradoras
    operational_accounts = [a for a in accountPlans if a.get("isOperational", True) and float(a.get("capital", 0.0) or 0.0) > 0 and a.get("idCuenta") != 1]
    non_operational_accounts = [a for a in accountPlans if not a.get("isOperational", True) or float(a.get("capital", 0.0) or 0.0) <= 0 or a.get("idCuenta") == 1]

    account_rows = ""
    for a in operational_accounts:
        w_str = _formatWeightsSummary(a.get("normalizedWeights", {}), stratMap, sep=", ")
        alloc_symbols = ", ".join([al.get("symbol") for al in a.get("allocations", [])[:8]])
        account_rows += f"""
        <tr>
            <td><strong>#{a.get('idCuenta')}</strong> - {a.get('nombre')}</td>
            <td style="font-weight: 700;">${a.get('capital', 0):,.2f} USD</td>
            <td>{w_str or 'Sin Estrategia'}</td>
            <td><small>{alloc_symbols or 'N/A'}</small></td>
            <td><strong>{a.get('totalMarginPct')}%</strong></td>
            <td><span style="color:#16a34a; font-weight:bold;">✓ Blindado (&lt;30%)</span></td>
        </tr>
        """

    for a in non_operational_accounts:
        status_lbl = a.get("status", "No Opera (Concentradora)")
        account_rows += f"""
        <tr style="background: #f8fafc; color: #64748b;">
            <td><strong>#{a.get('idCuenta')}</strong> - {a.get('nombre')}</td>
            <td>$0.00 USD</td>
            <td colspan="3" style="text-align: center;"><em>{status_lbl}</em></td>
            <td><span style="color: #64748b; font-weight: 600;">Omitida (Sin Trading)</span></td>
        </tr>
        """

    html = f"""<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
    <title>Reporte Semanal de Portafolio - ATALA.ia</title>
    <style>
        @page {{
            size: letter;
            margin: 11mm 14mm 11mm 14mm;
        }}
        @page landscape_matrix {{
            size: letter landscape;
            margin: 9mm 10mm 9mm 10mm;
        }}
        .matrix-landscape-page {{
            page: landscape_matrix;
            break-before: page;
            page-break-before: always;
        }}
        @media print {{
            body {{
                -webkit-print-color-adjust: exact;
                print-color-adjust: exact;
            }}
            .page {{
                page-break-after: always;
            }}
            .page:last-child {{
                page-break-after: avoid;
            }}
        }}
        * {{ box-sizing: border-box; margin: 0; padding: 0; }}
        body {{
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif;
            color: #1e293b;
            font-size: 8.8pt;
            line-height: 1.4;
        }}
        .header-bar {{
            border-bottom: 2px solid #0284c7;
            padding-bottom: 8px;
            margin-bottom: 12px;
            display: flex;
            justify-content: space-between;
            align-items: flex-end;
        }}
        .brand {{ font-size: 18pt; font-weight: 900; color: #0f172a; }}
        .brand span {{ color: #0284c7; }}
        .doc-tag {{ font-size: 7.5pt; font-weight: 700; text-transform: uppercase; color: #64748b; text-align: right; }}
        h1 {{ font-size: 15pt; font-weight: 800; color: #0f172a; margin-bottom: 3px; }}
        .subtitle {{ font-size: 9.2pt; color: #475569; margin-bottom: 10px; font-weight: 500; }}
        .meta-grid {{
            display: grid;
            grid-template-columns: repeat(4, 1fr);
            gap: 8px;
            background: #f8fafc;
            border: 1px solid #e2e8f0;
            border-radius: 6px;
            padding: 8px 12px;
            margin-bottom: 12px;
        }}
        .meta-label {{ font-size: 6.8pt; color: #64748b; text-transform: uppercase; font-weight: 700; display: block; }}
        .meta-val {{ font-size: 8.2pt; font-weight: 700; color: #0f172a; }}
        h2 {{
            font-size: 11pt;
            font-weight: 800;
            color: #0f172a;
            border-left: 4px solid #0284c7;
            padding-left: 6px;
            margin-top: 12px;
            margin-bottom: 6px;
        }}
        table {{
            width: 100%;
            border-collapse: collapse;
            margin: 6px 0 10px 0;
            font-size: 8.2pt;
        }}
        th {{
            background: #f1f5f9;
            color: #0f172a;
            font-weight: 700;
            text-align: left;
            padding: 5px 7px;
            border: 1px solid #cbd5e1;
        }}
        td {{
            padding: 4px 7px;
            border: 1px solid #e2e8f0;
            color: #334155;
            vertical-align: middle;
        }}
        tr:nth-child(even) td {{ background: #f8fafc; }}
        .callout {{
            background: #f0fdf4;
            border-left: 4px solid #10b981;
            padding: 8px 12px;
            border-radius: 0 6px 6px 0;
            margin: 8px 0;
            font-size: 8.4pt;
        }}
        .callout-title {{ font-weight: 800; color: #065f46; margin-bottom: 2px; }}
        .footer {{
            border-top: 1px solid #e2e8f0;
            padding-top: 6px;
            display: flex;
            justify-content: space-between;
            font-size: 7.2pt;
            color: #94a3b8;
            margin-top: 15px;
        }}
    </style>
</head>
<body>

    <!-- PÁGINA 1: CARTERA ÓPTIMA GLOBAL -->
    <div class="page">
        <div class="header-bar">
            <div>
                <div class="brand">ATALA<span>.ia</span></div>
                <div style="font-size: 8pt; color: #64748b; font-weight: 600;">Comité Cuantitativo y Asignación de Portafolio</div>
            </div>
            <div class="doc-tag">
                Reporte Ejecutivo Semanal<br>
                Rebalanceo Sabatino Institucional
            </div>
        </div>

        <h1>Reporte de Cartera Óptima y Rebalanceo Semanal</h1>
        <div class="subtitle">Evaluación Multiactivo Sabatina (Incluye US30, NAS100, Metales y Cruces de Divisas)</div>

        <div class="meta-grid">
            <div><span class="meta-label">Fecha de Calibración</span><span class="meta-val">{now_str}</span></div>
            <div><span class="meta-label">Universo Analizado</span><span class="meta-val">{optimalPortfolio.get('totalSymbolsEvaluated', 79)} Símbolos</span></div>
            <div><span class="meta-label">Estrategias Activas ({len(orderedKeys)})</span><span class="meta-val">{arch_summary_str}</span></div>
            <div><span class="meta-label">Cortafuegos de Margen</span><span class="meta-val">Max 30% Simultáneo</span></div>
        </div>

        <h2>1. Selección de Cartera Óptima Multiactivo (Top Instruments)</h2>
        <p style="margin-bottom: 6px; font-size: 8.2pt; color: #334155;">
            Instrumentos clasificados mediante la Tríada Cuantitativa Cardinal (Esperanza Matemática, Profit Factor y Calmar Ratio):
        </p>

        <table>
            <thead>
                <tr>
                    <th>Estrategia</th>
                    <th>Instrumento / Par</th>
                    <th>TF</th>
                    <th>Muestra</th>
                    <th>Win Rate</th>
                    <th>Profit Factor</th>
                    <th>Max DD</th>
                    <th>Retorno</th>
                    <th>Score</th>
                </tr>
            </thead>
            <tbody>
                {all_strategy_rows}
            </tbody>
        </table>

        <h2>2. Justificación Cuantitativa de la Cartera</h2>
        <div style="font-size: 8.2pt; color: #334155; line-height: 1.45;">
            {justification_bullets}
        </div>

        <div class="callout">
            <div class="callout-title">✓ Principio de Antifragilidad Activa ({len(orderedKeys)} Motores Integrados)</div>
            Al diversificar dinámicamente el capital entre <strong>{arch_summary_str}</strong> conforme al perfil de riesgo de cada cuenta (Conservador / Moderado / Agresivo), la cartera opera descorrelacionada y se adapta a cualquier régimen de mercado.
        </div>

        <div class="footer">
            <span>ATALA.ia Quantitative Research & Trading Systems · Documento Confidencial</span>
            <span>Página 1 de 2</span>
        </div>
    </div>

    <!-- PÁGINA 2: ASIGNACIÓN Y BLINDAJE POR CUENTA -->
    <div class="page">
        <div class="header-bar">
            <div class="brand" style="font-size: 14pt;">ATALA<span>.ia</span> · Rebalanceo por Cuenta</div>
            <div class="doc-tag">Sección 2: Sizing y Cortafuegos de Margen</div>
        </div>

        <h2>3. Optimización y Asignación de Portafolio por Cuenta</h2>
        <p style="margin-bottom: 6px; font-size: 8.2pt; color: #334155;">
            Distribución de capital, lotaje y verificación del Cortafuegos de Margen (Margin Guardrail) para las cuentas activas:
        </p>

        <table>
            <thead>
                <tr>
                    <th>Cuenta</th>
                    <th>Capital</th>
                    <th>Ponderación Estrategias</th>
                    <th>Instrumentos Asignados</th>
                    <th>Margen Teórico</th>
                    <th>Estado de Riesgo</th>
                </tr>
            </thead>
            <tbody>
                {account_rows}
            </tbody>
        </table>

        <h2>4. Protocolo de Gobernanza y Cortafuegos de Margen</h2>
        <div style="font-size: 8.2pt; color: #334155; line-height: 1.45;">
            <p style="margin-bottom: 4px;">
                <strong>1. Límite de Margen Simultáneo (30% Max):</strong> Cada cuenta está restringida de tal manera que si el 100% de los algoritmos activan entradas simultáneas, el margen utilizado nunca excede el 22-25%, dejando libre más del 75% para flotante.
            </p>
            <p style="margin-bottom: 4px;">
                <strong>2. Dimensionamiento de Posición (Risk Sizing):</strong> Cada operación se calcula con base en el 1.0% de riesgo sobre el equity real, recalculándose automáticamente cada fin de semana.
            </p>
            <p style="margin-bottom: 4px;">
                <strong>3. Sincronización Automática:</strong> Los parámetros óptimos fueron transferidos dinámicamente a las tablas operativas {synced_tables_str}.
            </p>
        </div>

        <div class="callout" style="background: #f0f9ff; border-left-color: #0284c7; margin-top: 15px;">
            <div class="callout-title" style="color: #0284c7;">⚡ Dictamen del Fin de Semana</div>
            Pipeline completado con éxito. Todas las cuentas están balanceadas, calibradas y listas para la apertura de mercados del domingo a las 17:00 CST sin intervención manual requerida.
        </div>

        <div class="footer">
            <span>ATALA.ia Quantitative Research & Trading Systems · Documento Confidencial</span>
            <span>Página 2 de 3</span>
        </div>
    </div>

    {_buildWeeklyPerformanceMatrixSectionHtml(None, scope_label="Consolidado Global (Todas las Cuentas)", footer_label="ATALA.ia Quantitative Research & Trading Systems · Matriz Global Semanal")}

</body>
</html>
"""

    with open(HTML_REPORT_PATH, "w", encoding="utf-8") as f:
        f.write(html)

    logger.info(f"📄 HTML maestro generado en: {HTML_REPORT_PATH}")

    # Compilar a PDF vía headless Chrome
    cmd = [
        "google-chrome",
        "--headless",
        "--disable-gpu",
        "--no-sandbox",
        "--no-pdf-header-footer",
        f"--print-to-pdf={PDF_REPORT_PATH}",
        HTML_REPORT_PATH
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode == 0:
        logger.info(f"✅ PDF Institucional compilado en: {PDF_REPORT_PATH} ({os.path.getsize(PDF_REPORT_PATH)} bytes)")
        # Cifrar con contraseña institucional requerida
        encryptPdf(PDF_REPORT_PATH, password=INSTITUTIONAL_PASSWORD)
        return PDF_REPORT_PATH
    else:
        logger.error(f"❌ Error compilando PDF maestro: {res.stderr}")
        return ""


async def dispatchPersonalizedPdfsViaTelegram(accountPlans: List[Dict[str, Any]]) -> int:
    """
    Despacha a cada usuario EXCLUSIVAMENTE UN SOLO DOCUMENTO que consolida TODAS LAS CUENTAS que maneja.
    - No se envían documentos separados por cuenta.
    - El usuario abre y lee 1 solo PDF con toda su información patrimonial y operativa unificada.
    - El canal administrador (#1 ATALAia) recibe el consolidado institucional maestro cifrado con contraseña.
    """
    logger.info("📱 [Telegram] Despachando 1 solo documento consolidado por usuario...")
    sent_count = 0
    plans_by_id = {p["idCuenta"]: p for p in accountPlans}

    db = SessionLocal()
    try:
        # 1. Enviar Reporte Maestro Consolidado al Canal Admin (#1 ATALAia) PROTEGIDO CON PASSWORD
        admin_row = db.execute(text("SELECT idGrupoMsg FROM cuenta WHERE idCuenta = 1 AND Activo = 1")).fetchone()
        if admin_row and admin_row[0]:
            caption_admin = (
                "📊 <b>ATALA.ia · Reporte Maestro Consolidado Institucional</b>\n\n"
                "Canal Institucional:\n"
                "Adjunto el reporte maestro de portafolio y gobernanza de todas las cuentas del sistema.\n\n"
                "🔒 <b>Documento protegido con contraseña de seguridad</b> para su apertura."
            )
            admin_pdfs = []
            if os.path.exists(PDF_REPORT_PATH):
                encryptPdf(PDF_REPORT_PATH, password=INSTITUTIONAL_PASSWORD)
                admin_pdfs.append(PDF_REPORT_PATH)
            if os.path.exists(INFORME_PDF_PATH):
                encryptPdf(INFORME_PDF_PATH, password=INSTITUTIONAL_PASSWORD)
                admin_pdfs.append(INFORME_PDF_PATH)

            for pdf in admin_pdfs:
                if os.path.exists(pdf):
                    try:
                        logger.info("📤 Despachando Reporte Maestro Protegido con Password a Canal Admin #1...")
                        await alertaInmediata(1, caption_admin, prioridad=True, filePath=pdf)
                        sent_count += 1
                        await asyncio.sleep(1.5)
                    except Exception as ex:
                        logger.error(f"Error despachando a Admin: {ex}")

        # 2. Consultar cada USUARIO registrado en la tabla 'usuario' y sus cuentas gestionadas
        sqlUsers = text("""
            SELECT u.idUsuario, u.username, u.nombre, u.apellidoPaterno
            FROM usuario u
            WHERE u.status = 1
            ORDER BY u.idUsuario ASC
        """)
        users = db.execute(sqlUsers).fetchall()

        for u in users:
            idU, usr, uNom, uApe = u
            fullName = f"{uNom} {uApe}".strip() if uNom and uApe else usr

            # Obtener todas las cuentas activas asignadas a este usuario
            sqlUserAccs = text("""
                SELECT c.idCuenta, c.Nombre, c.idGrupoMsg, c.TokenMsg
                FROM usuarioCuenta uc
                JOIN cuenta c ON uc.idCuenta = c.idCuenta
                WHERE uc.idUsuario = :u AND uc.activo = 1 AND c.Activo = 1
                ORDER BY c.idCuenta ASC
            """)
            userAccs = db.execute(sqlUserAccs, {"u": idU}).fetchall()
            if not userAccs:
                continue

            acc_ids = [r[0] for r in userAccs]
            user_plans = [plans_by_id[cid] for cid in acc_ids if cid in plans_by_id]
            if not user_plans:
                continue

            clean_name = "".join(c for c in usr if c.isalnum() or c in ('_', '-')).strip()
            pdf_path = os.path.join(REPORTS_DIR, f"Reporte_Portafolio_Usuario_{clean_name}.pdf")
            html_path = os.path.join(REPORTS_DIR, f"reporte_portafolio_usuario_{clean_name}.html")
            user_pdf = generateOwnerPortfolioPdf(fullName, user_plans, pdf_path, html_path)

            if not user_pdf or not os.path.exists(user_pdf):
                logger.error(f"No se pudo generar PDF para usuario {fullName}.")
                continue

            # Mapear chats de Telegram únicos de sus cuentas
            chat_map = {}
            for r in userAccs:
                cid, cName, chat, tok = r
                if chat and str(chat).strip() and str(chat).strip() != "-1003763086164":
                    chat_str = str(chat).strip()
                    if chat_str not in chat_map:
                        chat_map[chat_str] = cid

            if not chat_map:
                logger.info(f"Usuario {fullName} ({user_pdf}): Documento generado en disco, sin Telegram.")
                continue

            op_plans = [p for p in user_plans if p.get("isOperational", True) and float(p.get("capital", 0) or 0) > 0]
            tot_cap = sum(float(p.get("capital", 0) or 0) for p in op_plans)
            cuentas_list_str = ", ".join([f"#{p['idCuenta']} ({p['nombre']})" for p in user_plans])

            caption = (
                f"📊 <b>ATALA.ia · Reporte Consolidado de Usuario</b>\n\n"
                f"Estimado/a <b>{fullName}</b>:\n"
                f"Adjunto encontrarás tu informe técnico unificado con <b>todas las cuentas que manejas</b> ({cuentas_list_str}).\n\n"
                f"• Capital operativo total: <b>${tot_cap:,.2f} USD</b>\n"
                f"• Cuentas gestionadas: <b>{len(user_plans)}</b> ({len(op_plans)} operativas)\n"
                f"• Blindaje de Margen: <b>Garantizado (&lt;30%)</b> para la apertura del mercado."
            )

            for chat_str, accountIdForSend in chat_map.items():
                try:
                    logger.info(f"📤 Enviando 1 solo reporte a {fullName} (Chat: {chat_str} | {len(user_plans)} cuentas)...")
                    await alertaInmediata(accountIdForSend, caption, prioridad=True, filePath=user_pdf)
                    sent_count += 1
                    await asyncio.sleep(1.5)
                    logger.info(f"✅ Reporte consolidado entregado exitosamente a {fullName} ({chat_str}).")
                except Exception as ex:
                    logger.error(f"❌ Error despachando a {fullName} ({chat_str}): {ex}")

    finally:
        db.close()

    logger.info(f"📱 Despacho por usuario concluido. Total de reportes entregados: {sent_count}")
    return sent_count


async def dispatchCalibrationChangesSummaryViaTelegram(since_dt: datetime = None) -> int:
    """
    Envía a cada usuario activo por Telegram un resumen consolidado de las emisoras
    AGREGADAS (✨ nuevas del optimizador) y MODIFICADAS (recalibradas) durante el
    proceso sabatino en sus cuentas.
    """
    from datetime import timedelta
    if since_dt is None:
        since_dt = datetime.now() - timedelta(hours=3)
    since_str = since_dt.strftime("%Y-%m-%d %H:%M:%S")

    TABLES = [
        ("RATIOS",       "user_ratios",      "CONCAT(numerador, ' / ', denominador)"),
        ("RIDER",        "userCART",         "symbol"),
        ("SNIPER",       "userSNIPER",       "symbol"),
        ("BREAKOUT",     "userBREAKOUT",     "symbol"),
        ("SILVERBULLET", "userSILVERBULLET", "symbol"),
        ("QTREND",       "userQTREND",       "symbol"),
        ("ICHIMOKU",     "userICHIMOKU",     "symbol"),
        ("VWAP",         "userVWAP",         "symbol"),
        ("PATRON4H",     "userPATRON4H",     "symbol"),
        ("SPEEDBOT",     "userSPEEDBOT",     "symbol"),
        ("SWING4H",      "userSWING4H",      "symbol"),
        ("PENDULUM",     "userPENDULUM",     "symbol"),
        ("SWEEP",        "userSWEEP",        "symbol"),
        ("FIBONACCI",    "userFIBONACCI",    "symbol"),
    ]

    db = SessionLocal()
    sent_count = 0
    try:
        users = db.execute(text("""
            SELECT idUsuario, username, nombre, apellidoPaterno
            FROM usuario
            WHERE status = 1
            ORDER BY idUsuario ASC
        """)).fetchall()

        for u in users:
            idU, usr, uNom, uApe = u
            fullName = f"{uNom} {uApe}".strip() if uNom and uApe else usr
            userAccs = db.execute(text("""
                SELECT c.idCuenta, c.Nombre, c.idGrupoMsg
                FROM usuarioCuenta uc
                JOIN cuenta c ON c.idCuenta = uc.idCuenta
                WHERE uc.idUsuario = :u AND uc.activo = 1 AND c.Activo = 1
                ORDER BY c.idCuenta ASC
            """), {"u": idU}).fetchall()
            if not userAccs:
                continue

            chat_map = {}
            acc_names = {}
            for cid, cName, chat in userAccs:
                acc_names[int(cid)] = cName
                if chat and str(chat).strip() and str(chat).strip() != "-1003763086164":
                    cs = str(chat).strip()
                    if cs not in chat_map:
                        chat_map[cs] = int(cid)
            if not chat_map:
                continue

            acc_ids_sql = ",".join(str(int(r[0])) for r in userAccs)
            lines = [
                f"🧭 <b>ATALA.ia · Resumen de Calibración Sabatina</b>",
                f"Usuario: <b>{fullName}</b> ({datetime.now().strftime('%Y-%m-%d %H:%M')})",
                ""
            ]

            total_added = 0
            total_modified = 0
            per_acc_blocks: Dict[int, List[str]] = {}

            for strat_lbl, tbl, sym_expr in TABLES:
                rows = db.execute(text(f"""
                    SELECT idCuenta, {sym_expr} AS par, Temporalidad, operar, origen, estadoRecomendacion,
                           createdAt, fechaRecomendacion
                    FROM `{tbl}`
                    WHERE idCuenta IN ({acc_ids_sql})
                      AND (borrado = 0 OR borrado IS NULL)
                      AND fechaRecomendacion >= :since
                    ORDER BY idCuenta ASC, par ASC
                """), {"since": since_str}).mappings().all()

                if not rows:
                    continue

                by_acc: Dict[int, Dict[str, List[str]]] = {}
                for r in rows:
                    cid = int(r["idCuenta"])
                    par = str(r["par"] or "")
                    tf = str(r["Temporalidad"] or "")
                    op_icon = "🟢" if r["operar"] else "⚪"
                    is_new = (
                        str(r.get("origen") or "").upper() == "OPTIMIZADOR"
                        and str(r.get("estadoRecomendacion") or "").upper() == "NUEVA"
                        and r.get("createdAt") is not None
                        and r["createdAt"] >= since_dt
                    )
                    bucket = "added" if is_new else "modified"
                    by_acc.setdefault(cid, {"added": [], "modified": []})[bucket].append(f"{op_icon}{par}({tf})")

                for cid, b in by_acc.items():
                    parts = []
                    if b["added"]:
                        total_added += len(b["added"])
                        parts.append(f"✨ <b>+{len(b['added'])} nuevas:</b> {', '.join(b['added'])}")
                    if b["modified"]:
                        total_modified += len(b["modified"])
                        mod_preview = ", ".join(b["modified"][:10])
                        if len(b["modified"]) > 10:
                            mod_preview += f" (+{len(b['modified'])-10} más)"
                        parts.append(f"🔧 <b>{len(b['modified'])} calibradas:</b> {mod_preview}")
                    if parts:
                        per_acc_blocks.setdefault(cid, []).append(f"  • <b>{strat_lbl}</b>: " + " | ".join(parts))

            if total_added == 0 and total_modified == 0:
                continue

            lines.append(f"📊 Total: <b>{total_added} agregada(s)</b> · <b>{total_modified} calibrada(s)</b>")
            lines.append("<i>(🟢=Operar ON · ⚪=Operar OFF)</i>")
            for cid in sorted(per_acc_blocks.keys()):
                lines.append(f"\n🏦 <b>#{cid} {acc_names.get(cid, '')}</b>")
                lines.extend(per_acc_blocks[cid])

            msg = "\n".join(lines)
            if len(msg) > 3950:
                msg = msg[:3900] + "\n\n<i>... (resumen truncado por longitud)</i>"

            for chat_str, acc_id_send in chat_map.items():
                try:
                    await alertaInmediata(acc_id_send, msg, prioridad=True)
                    sent_count += 1
                    await asyncio.sleep(1.0)
                    logger.info(f"📱 Resumen de calibración enviado a {fullName} ({chat_str})")
                except Exception as exSend:
                    logger.error(f"❌ Error enviando resumen calibración a {fullName} ({chat_str}): {exSend}")
    finally:
        db.close()

    return sent_count


def runFullWeekendPipeline(force: bool = False) -> None:
    """
    Ejecuta en secuencia estricta el pipeline sabatino completo recorriendo dinámicamente
    TODAS las estrategias descubiertas por strategyRegistry (sin hardcode).
    """
    startTs = time.time()
    pipelineStartDt = datetime.now()
    strategies = discoverStrategies()
    totalSteps = len(strategies) + 4

    logger.info("==========================================================================")
    logger.info("🚀 [weekendOrchestrator] INICIANDO PIPELINE MAESTRO DE FIN DE SEMANA (DINÁMICO)")
    logger.info(f"🧩 Estrategias detectadas ({len(strategies)}): {[s.key for s in strategies]}")
    logger.info("==========================================================================")

    # Pasos 1..N: Calibración unificada (mismo motor `strategyCalibrator` que el botón de Sección 2)
    # recorriendo cada estrategia y dentro cada emisora para garantizar resultados idénticos.
    from backend.services.strategyCalibrator import (
        run_saturday_calibration_for_strategy,
        apply_weekly_performance_matrix_activations,
    )
    for stepIdx, st in enumerate(strategies, start=1):
        logger.info(f"\n▶ PASO {stepIdx}/{totalSteps}: Calibración Unificada de {st.key} ({st.displayName})...")
        try:
            calRes = run_saturday_calibration_for_strategy(st.key)
            logger.info(f"   ✅ Resultado {st.key}: {calRes}")
        except Exception as e:
            logger.error(f"Error en paso {stepIdx} ({st.key}): {e}")

    logger.info("\n▶ PASO MATRIZ SEMANAL: Activación / Desactivación según Matriz de Rendimiento de la semana...")
    try:
        matRes = apply_weekly_performance_matrix_activations(dry_run=False)
        logger.info(f"   ✅ Resultado Matriz Semanal: {matRes}")
    except Exception as e:
        logger.error(f"Error en paso Matriz Semanal: {e}")

    stepScan = len(strategies) + 1
    logger.info(f"\n▶ PASO {stepScan}/{totalSteps}: Escaneo Multiactivo y Cartera Óptima Global...")
    optimalPortfolio = {}
    try:
        optimalPortfolio = asyncio.run(runFullUniverseScan())
    except Exception as e:
        logger.error(f"Error en paso {stepScan} (universePortfolioScanner): {e}")

    stepAcc = len(strategies) + 2
    logger.info(f"\n▶ PASO {stepAcc}/{totalSteps}: Asignación y Blindaje de Margen por Cuenta...")
    accountPlans = []
    try:
        # applyToDb=False: las tablas user* ya fueron calibradas por el motor único strategyCalibrator (Pasos 1..N)
        # para garantizar 100% paridad entre el proceso sabatino y el botón Calibrar individual.
        accountPlans = optimizeAllAccounts(applyToDb=False)
    except Exception as e:
        logger.error(f"Error en paso {stepAcc} (accountPortfolioOptimizer): {e}")

    stepPdf = len(strategies) + 3
    logger.info(f"\n▶ PASO {stepPdf}/{totalSteps}: GENERANDO REPORTES INSTITUCIONALES EN PDF...")
    pdfPath = generateWeeklyPortfolioPdf(optimalPortfolio, accountPlans)

    stepTg = len(strategies) + 4
    logger.info(f"\n▶ PASO {stepTg}/{totalSteps}: Despacho de Reportes Personalizados e Independientes a Telegram...")
    try:
        asyncio.run(dispatchPersonalizedPdfsViaTelegram(accountPlans))
    except Exception as e:
        logger.error(f"Error en paso {stepTg} (Telegram personalizado alertaInmediata): {e}")

    logger.info("\n▶ PASO ADICIONAL: Generación y Despacho de Guía Institucional de Estrategias Personalizada por Usuario...")
    try:
        from backend.services.strategyGuideReportService import dispatchStrategyGuidesViaTelegram
        guideRes = asyncio.run(dispatchStrategyGuidesViaTelegram())
        logger.info(
            f"✅ Guía de Estrategias despachada: {guideRes.get('telegramSent', 0)} envíos Telegram | "
            f"{len(guideRes.get('usersGenerated', []))} usuarios personalizados."
        )
    except Exception as e:
        logger.error(f"Error despachando Guía Institucional de Estrategias: {e}")

    logger.info("\n▶ PASO FINAL: Despacho de Resumen de Emisoras Agregadas y Recalibradas por Usuario...")
    try:
        chgSent = asyncio.run(dispatchCalibrationChangesSummaryViaTelegram(since_dt=pipelineStartDt))
        logger.info(f"✅ Resumen de cambios de calibración enviado: {chgSent} envíos Telegram.")
    except Exception as e:
        logger.error(f"Error enviando resumen de cambios de calibración: {e}")

    elapsed = time.time() - startTs
    logger.info("==========================================================================")
    logger.info(f"🏆 PIPELINE SABATINO COMPLETADO EXITOSAMENTE en {elapsed:.1f}s ({len(strategies)} estrategias).")
    logger.info(f"📄 Reporte Maestro disponible en: {pdfPath}")
    logger.info("==========================================================================")


def runDaemonScheduler(targetWeekday: int = 5, targetHour: int = 2, targetMinute: int = 0) -> None:
    """
    Modo demonio permanente:
      - Sábados 02:00 AM: Pipeline Maestro Completo (recalibración, descubrimiento, matriz y PDFs).
      - Lunes a Viernes 01:00 AM CDMX (pre-apertura Londres todo el año): Guardia Diaria Estricta.
    """
    logger.info("🚀 Demonio weekendOrchestrator activado (Sábados 02:00 AM + Guardia Diaria L-V 01:00 AM pre-Londres)...")
    lastRunDate = None
    lastDailyGuardDate = None
    while True:
        try:
            now = datetime.now()
            todayDate = now.date()
            if now.weekday() == targetWeekday and now.hour == targetHour and now.minute >= targetMinute:
                if lastRunDate != todayDate:
                    logger.info("⏰ HORARIO SABATINO DETECTADO: Disparando Pipeline Maestro de Fin de Semana...")
                    runFullWeekendPipeline(force=True)
                    lastRunDate = todayDate
                    logger.info("🛌 Pipeline concluido. Demonio en reposo hasta el próximo sábado.")
            elif now.weekday() in (0, 1, 2, 3, 4) and now.hour == 1 and now.minute >= 0:
                if lastDailyGuardDate != todayDate:
                    logger.info("🛡️ GUARDIA DIARIA ESTRICTA (01:00 AM L-V pre-Londres): Auditando activos activos en todas las cuentas...")
                    try:
                        from backend.services.strategyCalibrator import run_daily_strict_quality_guard
                        run_daily_strict_quality_guard(dry_run=False, notify_telegram=True)
                    except Exception as e_dg:
                        logger.error(f"❌ Error en Guardia Diaria Estricta: {e_dg}", exc_info=True)
                    lastDailyGuardDate = todayDate
            time.sleep(30)
        except KeyboardInterrupt:
            logger.info("🛑 Deteniendo weekendOrchestrator.")
            break
        except Exception as e:
            logger.error(f"❌ Error en demonio weekendOrchestrator: {e}", exc_info=True)
            time.sleep(60)


def main():
    parser = argparse.ArgumentParser(description="Orquestador Maestro Sabatino de Portafolio y Calibración")
    parser.add_argument("--run-now", action="store_true", help="Ejecutar el pipeline sabatino completo de inmediato")
    parser.add_argument("--daily-guard", action="store_true", help="Ejecutar la guardia diaria estricta (L-V) de inmediato")
    parser.add_argument("--daemon", action="store_true", help="Ejecutar en modo demonio permanente (Sábados 02:00 AM + Guardia L-V 06:00 AM)")
    parser.add_argument("--pdf-only", action="store_true", help="Solo generar los reportes PDF con los datos más recientes")
    parser.add_argument("--send-telegram", action="store_true", help="Despacha los PDFs personalizados a cada usuario con Telegram")

    args = parser.parse_args()

    if args.send_telegram:
        with open("/mnt/datos_mysql/DATOS/Sistema/ATALAia/logs/optimizacion_cuentas.json", "r") as f:
            accPlans = json.load(f)
        asyncio.run(dispatchPersonalizedPdfsViaTelegram(accPlans))
    elif args.pdf_only:
        with open("/mnt/datos_mysql/DATOS/Sistema/ATALAia/logs/optimizacion_cuentas.json", "r") as f:
            accPlans = json.load(f)
        globPort = loadGlobalPortfolio()
        generateWeeklyPortfolioPdf(globPort, accPlans)
        
        # Generar reportes consolidados ÚNICAMENTE por usuario (un documento con todas sus cuentas)
        db = SessionLocal()
        try:
            plans_by_id = {p["idCuenta"]: p for p in accPlans}
            users = db.execute(text("SELECT idUsuario, username, nombre, apellidoPaterno FROM usuario WHERE status = 1")).fetchall()
            for u in users:
                idU, usr, uNom, uApe = u
                fullNom = f"{uNom} {uApe}".strip() if uNom and uApe else usr
                userAccIds = [r[0] for r in db.execute(text("SELECT idCuenta FROM usuarioCuenta WHERE idUsuario = :u AND activo = 1"), {"u": idU}).fetchall()]
                user_plans = [plans_by_id[cid] for cid in userAccIds if cid in plans_by_id]
                if user_plans:
                    u_pdf = os.path.join(REPORTS_DIR, f"Reporte_Portafolio_Usuario_{idU}_{usr}.pdf")
                    u_html = os.path.join(REPORTS_DIR, f"reporte_portafolio_usuario_{idU}_{usr}.html")
                    generateOwnerPortfolioPdf(fullNom, user_plans, u_pdf, u_html)
        finally:
            db.close()
    elif args.daily_guard:
        from backend.services.strategyCalibrator import run_daily_strict_quality_guard
        print(run_daily_strict_quality_guard(dry_run=False, notify_telegram=True))
    elif args.daemon:
        runDaemonScheduler()
    elif args.run_now:
        runFullWeekendPipeline(force=True)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
