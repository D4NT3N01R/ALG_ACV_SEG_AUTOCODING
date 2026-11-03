# -*- coding: utf-8 -*-
"""
DASHBOARD VISUAL HTML: RESUMEN EJECUTIVO MULTI-PAÍS (ACV 90%)
- Lee los Excels generados en PONDERACION_SALIDA.
- Extrae métricas de Summary y Cobertura de Categorías.
- Genera un dashboard visual con diseño limpio, tarjetas KPI y tablas coloreadas.
"""

import os
import glob
import pandas as pd
from datetime import datetime
from config import BASE_OUT_DIR, PAISES, UMBRAL_PAIS


def _limpiar_numero(val):
    if pd.isna(val) or val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).replace("$", "").replace(",", "").replace("%", "").strip()
    try:
        return float(s)
    except Exception:
        return 0.0


def extraer_datos_excel_pais(ruta_excel, pais):
    """Extrae las métricas del libro Excel generado para un país."""
    if not os.path.exists(ruta_excel):
        return None

    xl = pd.ExcelFile(ruta_excel)
    datos_pais = {
        "pais": pais,
        "archivo": os.path.basename(ruta_excel),
        "fases": [],
        "autocoding_90": [],
        "segmentos_90": [],
        "banded_90": [],
        "kpis": {
            "universo_skus": 0,
            "top90_skus": 0,
            "venta_total": 0.0,
            "autocoding_pct": 0.0,
            "cobertura_promedio": 0.0
        }
    }

    # 1. Lectura de la hoja Summary
    if "Summary" in xl.sheet_names:
        df_sum = pd.read_excel(xl, sheet_name="Summary", header=None)

        # Localizar fases de balanceo (Filas 5 a 12 aprox)
        for idx in range(len(df_sum)):
            val_a = str(df_sum.iloc[idx, 0]).strip()
            if "Universo 100%" in val_a:
                for f_idx in range(idx, min(idx + 8, len(df_sum))):
                    fase_nom = str(df_sum.iloc[f_idx, 0]).strip()
                    skus = int(_limpiar_numero(df_sum.iloc[f_idx, 2]))
                    venta = _limpiar_numero(df_sum.iloc[f_idx, 3])
                    pct = _limpiar_numero(df_sum.iloc[f_idx, 4])
                    if pct > 1.0:
                        pct /= 100.0

                    datos_pais["fases"].append({
                        "fase": fase_nom,
                        "skus": skus,
                        "venta": venta,
                        "pct": pct
                    })
                    if "Universo 100%" in fase_nom:
                        datos_pais["kpis"]["universo_skus"] = skus
                        datos_pais["kpis"]["venta_total"] = venta
                    elif "Portafolio Final Consolidado" in fase_nom:
                        datos_pais["kpis"]["top90_skus"] = skus
                break

        # Localizar Autocoding al 90%
        for idx in range(len(df_sum)):
            val_a = str(df_sum.iloc[idx, 0]).strip()
            if "AUTOCODIFICACIÓN (TOP 90%)" in val_a or "Autocodificación al 90%" in val_a:
                for a_idx in range(idx + 2, min(idx + 7, len(df_sum))):
                    lbl = str(df_sum.iloc[a_idx, 0]).strip()
                    if "Total" in lbl or lbl == "nan" or not lbl:
                        break
                    skus = int(_limpiar_numero(df_sum.iloc[a_idx, 1]))
                    pct = _limpiar_numero(df_sum.iloc[a_idx, 2])
                    if pct > 1.0:
                        pct /= 100.0
                    datos_pais["autocoding_90"].append({"label": lbl, "skus": skus, "pct": pct})
                    if "AUTOCODING" == lbl.upper():
                        datos_pais["kpis"]["autocoding_pct"] = pct
                break

        # Localizar Segmentos al 90%
        for idx in range(len(df_sum)):
            val_a = str(df_sum.iloc[idx, 0]).strip()
            if "SEGMENTACIÓN" in val_a and "TOP 90%" in val_a:
                for s_idx in range(idx + 2, min(idx + 15, len(df_sum))):
                    lbl = str(df_sum.iloc[s_idx, 0]).strip()
                    if "Total" in lbl or lbl == "nan" or not lbl:
                        break
                    skus = int(_limpiar_numero(df_sum.iloc[s_idx, 1]))
                    pct = _limpiar_numero(df_sum.iloc[s_idx, 2])
                    if pct > 1.0:
                        pct /= 100.0
                    datos_pais["segmentos_90"].append({"label": lbl, "skus": skus, "pct": pct})
                break

        # Localizar Banded Pack al 90%
        for idx in range(len(df_sum)):
            val_a = str(df_sum.iloc[idx, 0]).strip()
            if "BANDED PACK" in val_a and "TOP 90%" in val_a:
                for b_idx in range(idx + 2, min(idx + 5, len(df_sum))):
                    lbl = str(df_sum.iloc[b_idx, 0]).strip()
                    if "Total" in lbl or lbl == "nan" or not lbl:
                        break
                    skus = int(_limpiar_numero(df_sum.iloc[b_idx, 1]))
                    pct = _limpiar_numero(df_sum.iloc[b_idx, 2])
                    if pct > 1.0:
                        pct /= 100.0
                    datos_pais["banded_90"].append({"label": lbl, "skus": skus, "pct": pct})
                break

    # 2. Cobertura de Categorías
    if "items_al_90%_level_categoria" in xl.sheet_names:
        df_cat = pd.read_excel(xl, sheet_name="items_al_90%_level_categoria", skiprows=1)
        col_cob = next((c for c in df_cat.columns if "% Cobertura" in str(c) or "Cobertura Total" in str(c)), None)
        if col_cob:
            vals = pd.to_numeric(df_cat[col_cob].dropna(), errors="coerce").dropna()
            if len(vals) > 0:
                prom = vals.mean()
                datos_pais["kpis"]["cobertura_promedio"] = prom if prom <= 1.0 else prom / 100.0

    return datos_pais


def generar_html_dashboard():
    """Compila las métricas de todos los países y genera el HTML en BASE_OUT_DIR."""
    print("\n" + "=" * 80)
    print("GENERANDO DASHBOARD VISUAL HTML (RESUMEN ACV 90%)")
    print("=" * 80)

    lista_paises = []
    for pais in PAISES:
        ruta = os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Auditoria_Autocoding_Final.xlsx")
        res = extraer_datos_excel_pais(ruta, pais)
        if res:
            lista_paises.append(res)
        else:
            # Buscar cualquier archivo alternativo
            cands = glob.glob(os.path.join(BASE_OUT_DIR, f"*{pais}*.xlsx"))
            if cands:
                res = extraer_datos_excel_pais(cands[0], pais)
                if res:
                    lista_paises.append(res)

    if not lista_paises:
        print("[AVISO] No se encontraron archivos Excel procesados para generar el dashboard.")
        return None

    # Render de tarjetas por país
    cards_html = ""
    detalles_html = ""

    for item in lista_paises:
        p = item["pais"]
        k = item["kpis"]

        cob_pct = k["cobertura_promedio"] * 100.0
        color_cob = "#28a745" if cob_pct >= (UMBRAL_PAIS * 100 - 0.5) else "#dc3545"

        cards_html += f"""
        <div class="kpi-card" onclick="mostrarPais('{p}')">
            <div class="kpi-header">
                <span class="pais-badge">{p}</span>
                <span class="meta-tag">Meta: {UMBRAL_PAIS*100:.2f}%</span>
            </div>
            <div class="kpi-body">
                <div class="metric-group">
                    <div class="metric-label">SKUs en Top 90%</div>
                    <div class="metric-val text-primary">{k['top90_skus']:,}</div>
                    <div class="metric-sub">de {k['universo_skus']:,} Universo Total</div>
                </div>
                <div class="metric-group">
                    <div class="metric-label">Venta Total Mercado</div>
                    <div class="metric-val text-dark">${k['venta_total']:,.2f}</div>
                </div>
                <div class="metric-group">
                    <div class="metric-label">% Autocodificación Directa</div>
                    <div class="metric-val text-success">{k['autocoding_pct']*100:.2f}%</div>
                </div>
            </div>
            <div class="progress-bar-container">
                <div class="progress-bar-fill" style="width: {min(cob_pct, 100):.1f}%; background-color: {color_cob};"></div>
            </div>
            <div class="progress-label">Cobertura Promedio: <strong>{cob_pct:.2f}%</strong></div>
        </div>
        """

        # Tablas detalladas del país
        filas_fases = "".join([
            f"<tr><td>{f['fase']}</td><td class='text-right'>{f['skus']:,}</td><td class='text-right'>${f['venta']:,.2f}</td><td class='text-right font-bold'>{f['pct']*100:.2f}%</td></tr>"
            for f in item["fases"]
        ])

        def _get_badge_class(label):
            l = label.upper()
            if "AUTOCODING" == l: return "badge-green"
            if "POSIBLE" in l: return "badge-blue"
            if "MÁS DE UN SKU" in l: return "badge-yellow"
            if "PHARMA" in l: return "badge-purple"
            if "PERECEDEROS" in l: return "badge-gold"
            if "(IN)" in l: return "badge-green"
            if "(OUT)" in l: return "badge-orange"
            if "SURGERY" in l: return "badge-blue"
            if "NO MATCH" in l: return "badge-red"
            return "badge-gray"

        filas_auto = "".join([
            f"<tr><td><span class='badge {_get_badge_class(a['label'])}'>{a['label']}</span></td><td class='text-right'>{a['skus']:,}</td><td class='text-right font-bold'>{a['pct']*100:.2f}%</td></tr>"
            for a in item["autocoding_90"]
        ])

        filas_seg = "".join([
            f"<tr><td><span class='badge {_get_badge_class(s['label'])}'>{s['label']}</span></td><td class='text-right'>{s['skus']:,}</td><td class='text-right font-bold'>{s['pct']*100:.2f}%</td></tr>"
            for s in item["segmentos_90"]
        ])

        filas_bnd = "".join([
            f"<tr><td>{b['label']}</td><td class='text-right'>{b['skus']:,}</td><td class='text-right font-bold'>{b['pct']*100:.2f}%</td></tr>"
            for b in item["banded_90"]
        ])

        detalles_html += f"""
        <div id="detalle-{p}" class="pais-detalle-block">
            <h2 class="detalle-title">Reporte Detallado: {p} <small class="text-muted">({item['archivo']})</small></h2>
            
            <div class="tables-grid">
                <div class="table-card">
                    <h3>Fases de Balanceo Cap-and-Trade</h3>
                    <table class="styled-table">
                        <thead><tr><th>Fase</th><th class="text-right">SKUs</th><th class="text-right">Venta</th><th class="text-right">% Venta</th></tr></thead>
                        <tbody>{filas_fases}</tbody>
                    </table>
                </div>

                <div class="table-card">
                    <h3>Autocodificación (Top 90%)</h3>
                    <table class="styled-table">
                        <thead><tr><th>Estatus</th><th class="text-right">SKUs</th><th class="text-right">% Top 90</th></tr></thead>
                        <tbody>{filas_auto}</tbody>
                    </table>

                    <h3 style="margin-top: 25px;">Detección de Empaque / Banded Pack</h3>
                    <table class="styled-table">
                        <thead><tr><th>Empaque</th><th class="text-right">SKUs</th><th class="text-right">% Top 90</th></tr></thead>
                        <tbody>{filas_bnd}</tbody>
                    </table>
                </div>

                <div class="table-card" style="grid-column: span 2;">
                    <h3>Segmentación e Interpretación (Top 90%)</h3>
                    <table class="styled-table">
                        <thead><tr><th>Segmento</th><th class="text-right">SKUs</th><th class="text-right">% Top 90</th></tr></thead>
                        <tbody>{filas_seg}</tbody>
                    </table>
                </div>
            </div>
        </div>
        """

    primer_pais = lista_paises[0]["pais"]

    html_template = f"""<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>ACV 90% Executive Dashboard</title>
    <style>
        :root {{
            --primary: #1B365D;
            --secondary: #2F5597;
            --bg: #F4F6F9;
            --card-bg: #FFFFFF;
            --border: #E0E4E8;
            --text: #212529;
            --text-muted: #6C757D;
        }}
        * {{ box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif; }}
        body {{ background-color: var(--bg); color: var(--text); padding: 25px; }}
        .header {{ margin-bottom: 25px; display: flex; justify-content: space-between; align-items: flex-end; border-bottom: 2px solid var(--border); padding-bottom: 15px; }}
        .header h1 {{ font-size: 24px; color: var(--primary); font-weight: 700; }}
        .header .subtitle {{ font-size: 14px; color: var(--text-muted); margin-top: 4px; }}
        
        /* Grid de KPIs */
        .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 20px; margin-bottom: 30px; }}
        .kpi-card {{ background: var(--card-bg); border-radius: 8px; border: 1px solid var(--border); padding: 18px; box-shadow: 0 2px 4px rgba(0,0,0,0.04); cursor: pointer; transition: transform 0.15s, border-color 0.15s; }}
        .kpi-card:hover {{ transform: translateY(-3px); border-color: var(--secondary); }}
        .kpi-card.active {{ border: 2px solid var(--primary); background: #FCFDFF; }}
        .kpi-header {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; }}
        .pais-badge {{ font-size: 16px; font-weight: 800; color: white; background: var(--primary); padding: 4px 10px; border-radius: 4px; }}
        .meta-tag {{ font-size: 12px; font-weight: 600; color: var(--text-muted); }}
        .metric-group {{ margin-bottom: 10px; }}
        .metric-label {{ font-size: 11px; text-transform: uppercase; color: var(--text-muted); font-weight: 600; letter-spacing: 0.5px; }}
        .metric-val {{ font-size: 20px; font-weight: 700; margin-top: 2px; }}
        .metric-sub {{ font-size: 11px; color: var(--text-muted); }}
        
        .progress-bar-container {{ height: 8px; background: #E9ECEF; border-radius: 4px; overflow: hidden; margin-top: 12px; }}
        .progress-bar-fill {{ height: 100%; border-radius: 4px; }}
        .progress-label {{ font-size: 12px; margin-top: 6px; text-align: right; color: var(--text-muted); }}

        /* Bloques de Detalle */
        .pais-detalle-block {{ display: none; background: var(--card-bg); border-radius: 8px; border: 1px solid var(--border); padding: 25px; box-shadow: 0 2px 8px rgba(0,0,0,0.05); }}
        .pais-detalle-block.active {{ display: block; }}
        .detalle-title {{ font-size: 20px; color: var(--primary); margin-bottom: 20px; border-bottom: 1px solid var(--border); padding-bottom: 10px; }}
        
        .tables-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 25px; }}
        .table-card h3 {{ font-size: 14px; font-weight: 700; margin-bottom: 10px; color: var(--secondary); }}
        
        /* Tablas */
        .styled-table {{ width: 100%; border-collapse: collapse; font-size: 12px; }}
        .styled-table th {{ background: #F8F9FA; border-bottom: 2px solid var(--border); padding: 8px 10px; text-align: left; font-weight: 600; color: var(--text-muted); }}
        .styled-table td {{ padding: 8px 10px; border-bottom: 1px solid #EDF0F2; }}
        .styled-table tr:hover {{ background-color: #F8FAFC; }}
        
        /* Colores y Badges idénticos a los Excels */
        .badge {{ display: inline-block; padding: 2px 8px; border-radius: 3px; font-size: 11px; font-weight: 600; }}
        .badge-green {{ background-color: #C6EFCE; color: #006100; }}
        .badge-blue {{ background-color: #DDEBF7; color: #1F4E78; }}
        .badge-yellow {{ background-color: #FFF2CC; color: #7F6000; }}
        .badge-orange {{ background-color: #FCE4D6; color: #C65911; }}
        .badge-purple {{ background-color: #E1D5E7; color: #371435; }}
        .badge-gold {{ background-color: #FFF2CC; color: #7F6000; }}
        .badge-red {{ background-color: #F8CECC; color: #B85450; }}
        .badge-gray {{ background-color: #F2F2F2; color: #595959; }}
        
        .text-right {{ text-align: right; }}
        .text-primary {{ color: var(--primary); }}
        .text-success {{ color: #28a745; }}
        .text-dark {{ color: #212529; }}
        .font-bold {{ font-weight: 700; }}
    </style>
</head>
<body>
    <div class="header">
        <div>
            <h1>Dashboard Ejecutivo: Auditoría ACV 90% (Cap-and-Trade)</h1>
            <div class="subtitle">Generado el {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | Archivos auditados en <code>{BASE_OUT_DIR}/</code></div>
        </div>
    </div>

    <!-- KPI CARDS POR PAÍS -->
    <div class="kpi-grid">
        {cards_html}
    </div>

    <!-- DETALLES DE TABLAS POR PAÍS -->
    {detalles_html}

    <script>
        function mostrarPais(pais) {{
            document.querySelectorAll('.kpi-card').forEach(c => c.classList.remove('active'));
            document.querySelectorAll('.pais-detalle-block').forEach(d => d.classList.remove('active'));
            
            const elCard = Array.from(document.querySelectorAll('.kpi-card')).find(c => c.innerText.includes(pais));
            if (elCard) elCard.classList.add('active');
            
            const elDetalle = document.getElementById('detalle-' + pais);
            if (elDetalle) elDetalle.classList.add('active');
        }}
        // Activar el primer país por defecto
        mostrarPais('{primer_pais}');
    </script>
</body>
</html>
"""

    out_html = os.path.join(BASE_OUT_DIR, "Dashboard_Resumen_ACV_90.html")
    with open(out_html, "w", encoding="utf-8") as f:
        f.write(html_template)

    print(f"-> [ÉXITO] Dashboard HTML generado en: {os.path.abspath(out_html)}")
    return out_html


if __name__ == "__main__":
    generar_html_dashboard()