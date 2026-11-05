# -*- coding: utf-8 -*-
"""
DASHBOARD VISUAL HTML EMAIL-READY (OPTIMIZADO PARA OUTLOOK / WORD ENGINE)
- Detecta dinámicamente la semana de cada país desde el nombre del archivo Excel generado.
- Asigna a cada fila y desglose la semana real correspondiente (ej. W86, W87).
- Compatible con Outlook: diseño lineal de una columna y estilos inline.
"""

import os
import re
import glob
import pandas as pd
from datetime import datetime
from config import BASE_OUT_DIR, PAISES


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


def extraer_semana_de_nombre(nombre_archivo):
    """Extrae la etiqueta de semana (ej: W86, W92) del nombre del Excel."""
    m = re.search(r'_(W\d+)', nombre_archivo, re.IGNORECASE)
    if m:
        return m.group(1).upper()
    m2 = re.search(r'_(W[A-Za-z0-9]+)', nombre_archivo, re.IGNORECASE)
    if m2:
        return m2.group(1).upper()
    return "S/D"


def resolver_ultimo_excel_pais(pais):
    """Localiza el archivo Excel más reciente del país en BASE_OUT_DIR."""
    patron = os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Auditoria_Autocoding_Final*.xlsx")
    candidatos = glob.glob(patron)
    if not candidatos:
        return None
    # Priorizar el archivo modificado más recientemente
    candidatos.sort(key=os.path.getmtime, reverse=True)
    return candidatos[0]


def extraer_datos_excel_pais(ruta_excel, pais, semana_forzada=None):
    if not os.path.exists(ruta_excel):
        return None

    nombre_archivo = os.path.basename(ruta_excel)
    semana_pais = semana_forzada if semana_forzada else extraer_semana_de_nombre(nombre_archivo)

    xl = pd.ExcelFile(ruta_excel)
    datos_pais = {
        "pais": pais,
        "semana": semana_pais,
        "archivo": nombre_archivo,
        "autocoding_90": [],
        "segmentos_90": [],
        "banded_90": [],
        "kpis": {
            "universo_skus": 0,
            "top90_skus": 0,
            "venta_total": 0.0,
            "venta_top90": 0.0,
            "autocoding_pct": 0.0,
            "cobertura_real": 0.0
        }
    }

    if "Summary" in xl.sheet_names:
        df_sum = pd.read_excel(xl, sheet_name="Summary", header=None)

        # 1. KPIs Fases
        for idx in range(len(df_sum)):
            val_a = str(df_sum.iloc[idx, 0]).strip()
            if "Universo 100%" in val_a:
                datos_pais["kpis"]["universo_skus"] = int(_limpiar_numero(df_sum.iloc[idx, 2]))
                datos_pais["kpis"]["venta_total"] = _limpiar_numero(df_sum.iloc[idx, 3])
                for f_idx in range(idx, min(idx + 8, len(df_sum))):
                    nom = str(df_sum.iloc[f_idx, 0]).strip()
                    if "Portafolio Final Consolidado" in nom:
                        datos_pais["kpis"]["top90_skus"] = int(_limpiar_numero(df_sum.iloc[f_idx, 2]))
                        datos_pais["kpis"]["venta_top90"] = _limpiar_numero(df_sum.iloc[f_idx, 3])
                        pct = _limpiar_numero(df_sum.iloc[f_idx, 4])
                        datos_pais["kpis"]["cobertura_real"] = pct if pct <= 1.0 else pct / 100.0
                break

        # 2. Autocoding
        for idx in range(len(df_sum)):
            val_a = str(df_sum.iloc[idx, 0]).strip()
            if "AUTOCODIFICACIÓN (TOP 90%)" in val_a:
                for a_idx in range(idx + 2, min(idx + 7, len(df_sum))):
                    lbl = str(df_sum.iloc[a_idx, 0]).strip()
                    if "Total" in lbl or lbl == "nan" or not lbl:
                        break
                    skus = int(_limpiar_numero(df_sum.iloc[a_idx, 1]))
                    pct = _limpiar_numero(df_sum.iloc[a_idx, 2])
                    if pct > 1.0:
                        pct /= 100.0
                    datos_pais["autocoding_90"].append({"label": lbl, "skus": skus, "pct": pct})
                    if lbl.upper() == "AUTOCODING":
                        datos_pais["kpis"]["autocoding_pct"] = pct
                break

        # 3. Segmentación Top 90%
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

        # 4. Banded Pack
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

    return datos_pais


def generar_html_dashboard(mapa_semanas=None):
    """
    Genera el HTML usando el mapa de semanas {pais: 'W86', ...} 
    o leyéndolo automáticamente del nombre del archivo.
    """
    mapa_semanas = mapa_semanas or {}
    print("\n" + "=" * 80)
    print("GENERANDO DASHBOARD EMAIL-READY (CON SEMANAS REALES POR PAÍS)")
    print("=" * 80)

    lista_paises = []
    for pais in PAISES:
        ruta = resolver_ultimo_excel_pais(pais)
        if ruta:
            semana_forzada = mapa_semanas.get(pais)
            res = extraer_datos_excel_pais(ruta, pais, semana_forzada=semana_forzada)
            if res:
                lista_paises.append(res)

    if not lista_paises:
        print("[AVISO] No se encontraron archivos para generar el reporte.")
        return None

    # Estilos compatibles con Outlook
    f_family = "font-family: 'Segoe UI', Calibri, Arial, sans-serif;"
    c_border = "border: 1px solid #D1D5DB;"
    td_base = f"{f_family} font-size: 12px; color: #1F2937; padding: 7px 10px; {c_border}"
    th_base = f"{f_family} font-size: 12px; font-weight: bold; color: #FFFFFF; background-color: #1F4E78; padding: 8px 10px; {c_border}"
    sec_base = f"{f_family} font-size: 11px; font-weight: bold; color: #1F4E78; background-color: #EBF1F6; padding: 6px 10px; {c_border} text-transform: uppercase;"

    # 1. Tabla Macro: cada país muestra su propia semana extraída
    filas_macro = ""
    for item in lista_paises:
        p = item["pais"]
        k = item["kpis"]
        sem = item["semana"]
        cob_pct = k["cobertura_real"] * 100.0

        filas_macro += f"""
        <tr>
            <td style="{td_base} text-align: center; font-weight: bold; background-color: #F9FAFB;">{p}</td>
            <td style="{td_base} text-align: center; font-weight: bold; color: #1F4E78;">{sem}</td>
            <td style="{td_base} text-align: right; font-weight: bold;">{k['top90_skus']:,}</td>
            <td style="{td_base} text-align: right; color: #6B7280;">{k['universo_skus']:,}</td>
            <td style="{td_base} text-align: right;">${k['venta_top90']:,.2f}</td>
            <td style="{td_base} text-align: right; font-weight: bold; background-color: #E8F5E9; color: #2E7D32;">{k['autocoding_pct']*100:.2f}%</td>
            <td style="{td_base} text-align: right; font-weight: bold;">{cob_pct:.2f}%</td>
        </tr>
        """

    # 2. Desglose Unificado por País
    tablas_desglose = ""
    for item in lista_paises:
        p = item["pais"]
        sem = item["semana"]

        filas_auto = ""
        for a in item["autocoding_90"]:
            is_auto = a["label"].upper() == "AUTOCODING"
            bg_cell = "background-color: #E8F5E9; color: #2E7D32; font-weight: bold;" if is_auto else ""
            filas_auto += f"""
            <tr>
                <td style="{td_base} padding-left: 20px; {bg_cell}">{a['label']}</td>
                <td style="{td_base} text-align: right; {bg_cell}">{a['skus']:,}</td>
                <td style="{td_base} text-align: right; {bg_cell}">{a['pct']*100:.2f}%</td>
            </tr>
            """

        filas_seg = ""
        for s in item["segmentos_90"]:
            filas_seg += f"""
            <tr>
                <td style="{td_base} padding-left: 20px;">{s['label']}</td>
                <td style="{td_base} text-align: right;">{s['skus']:,}</td>
                <td style="{td_base} text-align: right; font-weight: bold;">{s['pct']*100:.2f}%</td>
            </tr>
            """

        filas_bnd = ""
        for b in item["banded_90"]:
            filas_bnd += f"""
            <tr>
                <td style="{td_base} padding-left: 20px;">{b['label']}</td>
                <td style="{td_base} text-align: right;">{b['skus']:,}</td>
                <td style="{td_base} text-align: right; font-weight: bold;">{b['pct']*100:.2f}%</td>
            </tr>
            """

        tablas_desglose += f"""
        <table width="100%" cellpadding="0" cellspacing="0" border="0" style="margin-top: 25px; border-collapse: collapse; max-width: 680px;">
            <tr>
                <th colspan="3" style="{th_base} text-align: left; font-size: 13px;">
                    DESGLOSE OPERATIVO: {p} ({sem})
                </th>
            </tr>
            
            <!-- SECCIÓN 1: AUTOCODING -->
            <tr><td colspan="3" style="{sec_base}">1. Estatus de Autocodificación (Top 90%)</td></tr>
            <tr style="background-color: #F9FAFB;">
                <td style="{td_base} font-weight: bold; width: 60%;">Concepto</td>
                <td style="{td_base} text-align: right; font-weight: bold; width: 20%;">SKUs</td>
                <td style="{td_base} text-align: right; font-weight: bold; width: 20%;">% Top 90</td>
            </tr>
            {filas_auto}

            <!-- SECCIÓN 2: SEGMENTOS -->
            <tr><td colspan="3" style="{sec_base}">2. Segmentación / Interpretación (Top 90%)</td></tr>
            <tr style="background-color: #F9FAFB;">
                <td style="{td_base} font-weight: bold;">Segmento</td>
                <td style="{td_base} text-align: right; font-weight: bold;">SKUs</td>
                <td style="{td_base} text-align: right; font-weight: bold;">% Top 90</td>
            </tr>
            {filas_seg}

            <!-- SECCIÓN 3: EMPAQUE -->
            <tr><td colspan="3" style="{sec_base}">3. Detección de Empaque (Top 90%)</td></tr>
            <tr style="background-color: #F9FAFB;">
                <td style="{td_base} font-weight: bold;">Tipo Empaque</td>
                <td style="{td_base} text-align: right; font-weight: bold;">SKUs</td>
                <td style="{td_base} text-align: right; font-weight: bold;">% Top 90</td>
            </tr>
            {filas_bnd}
        </table>
        """

    # Identificar semanas únicas presentes en los datos
    semanas_detectadas = sorted(list({item["semana"] for item in lista_paises if item["semana"] != "S/D"}))
    tag_header = ", ".join(semanas_detectadas) if semanas_detectadas else "Semana Activa"

    cuerpo = f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"></head>
<body style="margin: 0; padding: 20px; background-color: #FFFFFF; {f_family}">
    
    <div style="max-width: 680px; margin-bottom: 15px; border-bottom: 2px solid #1F4E78; padding-bottom: 8px;">
        <div style="font-size: 18px; font-weight: bold; color: #1F4E78;">Reporte Semanal: Balanceo ACV 90.99%</div>
        <div style="font-size: 11px; color: #6B7280; margin-top: 2px;">
            Ejecución correspondiente a: <strong>{tag_header}</strong> | Fecha: {datetime.now().strftime('%Y-%m-%d %H:%M')}
        </div>
    </div>

    <!-- 1. RESUMEN MACRO -->
    <table width="100%" cellpadding="0" cellspacing="0" border="0" style="border-collapse: collapse; max-width: 680px;">
        <thead>
            <tr>
                <th style="{th_base}">País</th>
                <th style="{th_base}">Semana</th>
                <th style="{th_base} text-align: right;">SKUs 90%</th>
                <th style="{th_base} text-align: right;">SKUs Totales</th>
                <th style="{th_base} text-align: right;">Venta 90%</th>
                <th style="{th_base} text-align: right;">% Autocoding</th>
                <th style="{th_base} text-align: right;">Cobertura</th>
            </tr>
        </thead>
        <tbody>
            {filas_macro}
        </tbody>
    </table>

    <!-- 2. DESGLOSES UNIFICADOS -->
    {tablas_desglose}

    <div style="font-size: 10px; color: #9CA3AF; margin-top: 25px; max-width: 680px; border-top: 1px solid #E5E7EB; padding-top: 6px;">
        Procesamiento automático DuckDB Cap-and-Trade. Archivos Excel completos disponibles en <code>{BASE_OUT_DIR}/</code>.
    </div>
</body>
</html>
"""

    sufijo_archivo = "_".join(semanas_detectadas) if semanas_detectadas else "Semanal"
    out_html = os.path.join(BASE_OUT_DIR, f"Dashboard_Resumen_ACV_90_{sufijo_archivo}.html")
    with open(out_html, "w", encoding="utf-8") as f:
        f.write(cuerpo)

    print(f"-> [OK] HTML generado exitosamente en: {os.path.abspath(out_html)}")
    return out_html


if __name__ == "__main__":
    generar_html_dashboard()