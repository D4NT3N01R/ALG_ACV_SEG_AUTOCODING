# -*- coding: utf-8 -*-
"""
CONSTRUCTOR DE REPORTES EXCEL OFICIALES (XLSXWRITER)
- Sin tocar DuckDB: se divide df_cat en 2 secciones dentro de la misma hoja 'items_al_90%_level_categoria'.
- 2 Gráficas separadas en pestañas dedicadas:
    1. 'Grafica_Standard_IN': Solo categorías Estándar e IN (sin huecos de OUT).
    2. 'Grafica_OUT': Solo categorías OUT (sin huecos de Estándar/IN).
- Fondo blanco puro (hide_gridlines(2)) y bordes corporativos solo en tablas.
- Particionamiento dinámico con FILAS_MAX_POR_HOJA para catálogos masivos.
"""

import os
import xlsxwriter
import duckdb
import pandas as pd
from datetime import datetime

from config import (
    BASE_OUT_DIR,
    FILAS_MAX_POR_HOJA,
    UMBRAL_PAIS,
    PAISES
)


class ExcelReportBuilder:
    def __init__(self, out_path: str = None, filtro_pais: str = None, *args, **kwargs):
        if filtro_pais:
            self.filtro_pais = filtro_pais.upper()
        elif PAISES:
            self.filtro_pais = PAISES[0].upper()
        else:
            self.filtro_pais = "URY"

        if out_path:
            self.ruta_archivo = out_path
        else:
            os.makedirs(BASE_OUT_DIR, exist_ok=True)
            self.ruta_archivo = os.path.join(
                BASE_OUT_DIR, 
                f"MELI_{self.filtro_pais}_Auditoria_Autocoding_Final.xlsx"
            )

        dir_padre = os.path.dirname(os.path.abspath(self.ruta_archivo))
        if dir_padre:
            os.makedirs(dir_padre, exist_ok=True)

        print(f"\n-> Generando Excel oficial: {os.path.basename(self.ruta_archivo)}")
        self.wb = xlsxwriter.Workbook(self.ruta_archivo, {'constant_memory': False})
        self._init_formatos()

    def _init_formatos(self):
        """Inicializa la paleta corporativa y estilos con bordes visibles."""
        self.fmt_title = self.wb.add_format({
            'bold': True, 'font_size': 14, 'font_color': '#1B365D', 'valign': 'vcenter'
        })
        self.fmt_sec_hdr = self.wb.add_format({
            'bold': True, 'bg_color': '#1B365D', 'font_color': 'white',
            'align': 'left', 'valign': 'vcenter', 'font_size': 11, 'border': 1
        })
        self.fmt_tbl_hdr = self.wb.add_format({
            'bold': True, 'bg_color': '#2F5597', 'font_color': 'white',
            'align': 'center', 'valign': 'vcenter', 'border': 1, 'font_size': 9
        })

        # Celdas base (con bordes para resaltar sobre el fondo blanco)
        self.fmt_txt = self.wb.add_format({'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_center = self.wb.add_format({'font_size': 9, 'border': 1, 'align': 'center', 'valign': 'vcenter'})
        self.fmt_c = self.wb.add_format({'num_format': '$#,##0.00', 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_p = self.wb.add_format({'num_format': '0.00%', 'font_size': 9, 'border': 1, 'valign': 'vcenter', 'align': 'right'})
        self.fmt_int = self.wb.add_format({'num_format': '#,##0', 'font_size': 9, 'border': 1, 'valign': 'vcenter', 'align': 'right'})

        self.fmt_total_c = self.wb.add_format({'bold': True, 'num_format': '$#,##0.00', 'font_size': 9, 'border': 1, 'bg_color': '#D9E1F2', 'valign': 'vcenter'})
        self.fmt_total_int = self.wb.add_format({'bold': True, 'num_format': '#,##0', 'font_size': 9, 'border': 1, 'bg_color': '#D9E1F2', 'valign': 'vcenter', 'align': 'right'})
        self.fmt_total_lbl = self.wb.add_format({'bold': True, 'font_size': 9, 'border': 1, 'bg_color': '#D9E1F2', 'valign': 'vcenter'})

        # Colores Status_Autocoding
        self.fmt_auto = self.wb.add_format({'bg_color': '#E2EFDA', 'font_color': '#375623', 'bold': True, 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_posible = self.wb.add_format({'bg_color': '#DDEBF7', 'font_color': '#1F4E78', 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_multi = self.wb.add_format({'bg_color': '#FFF2CC', 'font_color': '#7F6000', 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_single = self.wb.add_format({'bg_color': '#F2F2F2', 'font_color': '#595959', 'font_size': 9, 'border': 1, 'valign': 'vcenter'})

        # Colores Interpretación / Segmentos
        self.fmt_d = self.wb.add_format({'bg_color': '#C6EFCE', 'font_color': '#006100', 'bold': True, 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_s25 = self.wb.add_format({'bg_color': '#FCE4D6', 'font_color': '#C65911', 'bold': True, 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_surg = self.wb.add_format({'bg_color': '#D9E1F2', 'font_color': '#203764', 'bold': True, 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_pharma = self.wb.add_format({'bg_color': '#E1D5E7', 'font_color': '#371435', 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_perec = self.wb.add_format({'bg_color': '#FFF2CC', 'font_color': '#7F6000', 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_nomatch = self.wb.add_format({'bg_color': '#F8CECC', 'font_color': '#B85450', 'font_size': 9, 'border': 1, 'valign': 'vcenter'})
        self.fmt_hf = self.wb.add_format({'font_size': 9, 'border': 1, 'valign': 'vcenter'})

    def _fmt_status(self, val):
        s = str(val).strip().upper()
        if s == 'AUTOCODING': return self.fmt_auto
        if 'POSIBLE AUTOCODING' in s: return self.fmt_posible
        if 'MÁS DE UN SKU' in s: return self.fmt_multi
        return self.fmt_single

    def _fmt_seg(self, val):
        s = str(val).strip()
        if s in ('(IN)-Standard-Autocoding_surgery', '(IN)'): return self.fmt_d
        if s in ('(OUT)-Standard-Autocoding_surgery', '(OUT)'): return self.fmt_s25
        if 'Standard-Autocoding_surgery' in s: return self.fmt_surg
        if s.startswith('PHARMA'): return self.fmt_pharma
        if s.startswith('PERECEDEROS'): return self.fmt_perec
        if s == 'NO MATCH': return self.fmt_nomatch
        return self.fmt_hf

    # -------------------------------------------------------------------------
    # 1. SUMMARY
    # -------------------------------------------------------------------------
    def construir_summary(self, con: duckdb.DuckDBPyConnection):
        """Genera la carátula ejecutiva con las fases de balanceo y tablas cruzadas."""
        ws = self.wb.add_worksheet("Summary")
        ws.set_tab_color('#1B365D')
        ws.hide_gridlines(2)

        ws.merge_range("A1:G1", f"REPORTE EJECUTIVO DE BALANCEO Y AUTOCODIFICACIÓN ({self.filtro_pais})", self.fmt_title)
        ws.write("A2", f"Fecha de Proceso: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", self.fmt_txt)

        # I. Matriz de Balanceo ACV
        ws.merge_range("A4:E4", "I. FASES DE BALANCEO CAP-AND-TRADE (PARETO NACIONAL VS CATEGORÍA NIQ)", self.fmt_sec_hdr)
        hdrs_bal = ["Fase del Proceso", "Descripción", "SKUs", "Venta Valor ($)", "% Venta Mercado"]
        for c_idx, h in enumerate(hdrs_bal):
            ws.write(4, c_idx, h, self.fmt_tbl_hdr)

        tot_uni = con.execute("SELECT COUNT(*), COALESCE(SUM(Venta_Total), 0.0) FROM pareto_nacional_full").fetchone()
        tot_p90 = con.execute("SELECT COUNT(*), COALESCE(SUM(Venta_Total), 0.0) FROM pareto_nacional_full WHERE En_Pareto_Nacional = 1").fetchone()
        tot_sincat = con.execute("SELECT COUNT(*), COALESCE(SUM(Venta_Total), 0.0) FROM skus_90_sin_categoria").fetchone()
        tot_ini = con.execute("SELECT COUNT(*), COALESCE(SUM(Venta_Total), 0.0) FROM base_balanceo_inicial").fetchone()
        tot_ced = con.execute("SELECT COUNT(*), COALESCE(SUM(Venta_Total), 0.0) FROM pareto_categorizado_acum WHERE Es_Excedente_Recorte = 1").fetchone()
        tot_org = con.execute("SELECT COUNT(*), COALESCE(SUM(Venta_Total), 0.0) FROM pareto_categorizado_acum WHERE Es_Excedente_Recorte = 0").fetchone()
        tot_abs = con.execute("SELECT COUNT(*), COALESCE(SUM(Venta_Total), 0.0) FROM deficit_candidates_ranked").fetchone()
        tot_fin = con.execute("SELECT COUNT(*), COALESCE(SUM(\"Venta Valor\"), 0.0) FROM aud_items_90").fetchone()

        v_base = tot_uni[1] if tot_uni[1] > 0 else 1.0

        fases = [
            ("Universo 100% Bruto", "Catálogo unificado y transaccionado en Oracle", tot_uni[0], tot_uni[1], tot_uni[1] / v_base),
            (f"Pareto Nacional ({UMBRAL_PAIS*100:.2f}%)", "Corte nacional acumulado por valor de venta", tot_p90[0], tot_p90[1], tot_p90[1] / v_base),
            ("Aislamiento Sin Categoría", "SKUs en Top 90% sin correspondencia en NIQ", tot_sincat[0], tot_sincat[1], tot_sincat[1] / v_base),
            ("Base Categorizada Inicial", "Base nacional clasificada en categorías NIQ", tot_ini[0], tot_ini[1], tot_ini[1] / v_base),
            ("Donantes Excedentes Cedidos", "SKUs que superan la meta de su categoría (Bolsa)", tot_ced[0], tot_ced[1], tot_ced[1] / v_base),
            ("Base Orgánica Conservada", "SKUs retenidos dentro de la cuota de su categoría", tot_org[0], tot_org[1], tot_org[0] / v_base),
            ("Absorbidos por Déficit", "SKUs absorbidos fuera del 90% para rescatar categorías", tot_abs[0], tot_abs[1], tot_abs[1] / v_base),
            ("Portafolio Final Consolidado (90%)", "Base final equilibrada para auditoría LPC", tot_fin[0], tot_fin[1], tot_fin[1] / v_base),
        ]

        for r_idx, f in enumerate(fases):
            fila = 5 + r_idx
            ws.write(fila, 0, f[0], self.fmt_txt)
            ws.write(fila, 1, f[1], self.fmt_txt)
            ws.write(fila, 2, f[2], self.fmt_int)
            ws.write(fila, 3, f[3], self.fmt_c)
            ws.write(fila, 4, f[4], self.fmt_p)

        # II. Autocodificación
        r_ini = 15
        ws.merge_range(r_ini, 0, r_ini, 2, "II. AUTOCODIFICACIÓN (TOP 90%)", self.fmt_sec_hdr)
        ws.merge_range(r_ini, 4, r_ini, 6, "AUTOCODIFICACIÓN (UNIVERSO TOTAL)", self.fmt_sec_hdr)

        for c, h in enumerate(["Estatus", "SKUs", "% Top 90"]): ws.write(r_ini + 1, c, h, self.fmt_tbl_hdr)
        for c, h in enumerate(["Estatus", "SKUs", "% Total"]): ws.write(r_ini + 1, c + 4, h, self.fmt_tbl_hdr)

        df_a90 = con.execute("SELECT Row_Labels, Count_of_Descripcion_MELI, Pct_Top90 FROM summary_autocoding_90").fetchdf()
        df_atot = con.execute("SELECT Row_Labels, Count_of_Descripcion_MELI, Pct_Total FROM summary_autocoding_total").fetchdf()

        for idx, row in df_a90.iterrows():
            f = r_ini + 2 + idx
            ws.write(f, 0, row['Row_Labels'], self._fmt_status(row['Row_Labels']))
            ws.write(f, 1, row['Count_of_Descripcion_MELI'], self.fmt_int)
            ws.write(f, 2, row['Pct_Top90'], self.fmt_p)

        for idx, row in df_atot.iterrows():
            f = r_ini + 2 + idx
            ws.write(f, 4, row['Row_Labels'], self._fmt_status(row['Row_Labels']))
            ws.write(f, 5, row['Count_of_Descripcion_MELI'], self.fmt_int)
            ws.write(f, 6, row['Pct_Total'], self.fmt_p)

        f_tot_a = r_ini + 2 + len(df_a90)
        ws.write(f_tot_a, 0, "Total General", self.fmt_total_lbl)
        ws.write(f_tot_a, 1, df_a90['Count_of_Descripcion_MELI'].sum(), self.fmt_total_int)
        ws.write(f_tot_a, 2, 1.0, self.fmt_p)

        ws.write(f_tot_a, 4, "Total General", self.fmt_total_lbl)
        ws.write(f_tot_a, 5, df_atot['Count_of_Descripcion_MELI'].sum(), self.fmt_total_int)
        ws.write(f_tot_a, 6, 1.0, self.fmt_p)

        # III. Segmentación
        r_seg = f_tot_a + 3
        ws.merge_range(r_seg, 0, r_seg, 2, "III. SEGMENTACIÓN / INTERPRETACIÓN (TOP 90%)", self.fmt_sec_hdr)
        ws.merge_range(r_seg, 4, r_seg, 6, "SEGMENTACIÓN / INTERPRETACIÓN (TOTAL)", self.fmt_sec_hdr)

        for c, h in enumerate(["Interpretación", "SKUs", "% Top 90"]): ws.write(r_seg + 1, c, h, self.fmt_tbl_hdr)
        for c, h in enumerate(["Interpretación", "SKUs", "% Total"]): ws.write(r_seg + 1, c + 4, h, self.fmt_tbl_hdr)

        df_s90 = con.execute("SELECT Row_Labels, Count_of_SKUs, Pct_Top90 FROM summary_segmentos_90").fetchdf()
        df_stot = con.execute("SELECT Row_Labels, Count_of_SKUs, Pct_Total FROM summary_segmentos_total").fetchdf()

        for idx, row in df_s90.iterrows():
            f = r_seg + 2 + idx
            ws.write(f, 0, row['Row_Labels'], self._fmt_seg(row['Row_Labels']))
            ws.write(f, 1, row['Count_of_SKUs'], self.fmt_int)
            ws.write(f, 2, row['Pct_Top90'], self.fmt_p)

        for idx, row in df_stot.iterrows():
            f = r_seg + 2 + idx
            ws.write(f, 4, row['Row_Labels'], self._fmt_seg(row['Row_Labels']))
            ws.write(f, 5, row['Count_of_SKUs'], self.fmt_int)
            ws.write(f, 6, row['Pct_Total'], self.fmt_p)

        max_rows_seg = max(len(df_s90), len(df_stot))
        f_tot_s = r_seg + 2 + max_rows_seg
        ws.write(f_tot_s, 0, "Total General", self.fmt_total_lbl)
        ws.write(f_tot_s, 1, df_s90['Count_of_SKUs'].sum(), self.fmt_total_int)
        ws.write(f_tot_s, 2, 1.0, self.fmt_p)

        ws.write(f_tot_s, 4, "Total General", self.fmt_total_lbl)
        ws.write(f_tot_s, 5, df_stot['Count_of_SKUs'].sum(), self.fmt_total_int)
        ws.write(f_tot_s, 6, 1.0, self.fmt_p)

        # IV. Banded Pack
        r_bnd = f_tot_s + 3
        ws.merge_range(r_bnd, 0, r_bnd, 2, "IV. POSIBLE BANDED PACK (TOP 90%)", self.fmt_sec_hdr)
        ws.merge_range(r_bnd, 4, r_bnd, 6, "POSIBLE BANDED PACK (TOTAL)", self.fmt_sec_hdr)

        for c, h in enumerate(["Tipo Empaque", "SKUs", "% Top 90"]): ws.write(r_bnd + 1, c, h, self.fmt_tbl_hdr)
        for c, h in enumerate(["Tipo Empaque", "SKUs", "% Total"]): ws.write(r_bnd + 1, c + 4, h, self.fmt_tbl_hdr)

        df_b90 = con.execute("SELECT Row_Labels, Count_of_SKUs, Pct_Top90 FROM summary_banded_90").fetchdf()
        df_btot = con.execute("SELECT Row_Labels, Count_of_SKUs, Pct_Total FROM summary_banded_total").fetchdf()

        for idx, row in df_b90.iterrows():
            f = r_bnd + 2 + idx
            ws.write(f, 0, row['Row_Labels'], self.fmt_txt)
            ws.write(f, 1, row['Count_of_SKUs'], self.fmt_int)
            ws.write(f, 2, row['Pct_Top90'], self.fmt_p)

        for idx, row in df_btot.iterrows():
            f = r_bnd + 2 + idx
            ws.write(f, 4, row['Row_Labels'], self.fmt_txt)
            ws.write(f, 5, row['Count_of_SKUs'], self.fmt_int)
            ws.write(f, 6, row['Pct_Total'], self.fmt_p)

        f_tot_b = r_bnd + 2 + max(len(df_b90), len(df_btot))
        ws.write(f_tot_b, 0, "Total General", self.fmt_total_lbl)
        ws.write(f_tot_b, 1, df_b90['Count_of_SKUs'].sum(), self.fmt_total_int)
        ws.write(f_tot_b, 2, 1.0, self.fmt_p)

        ws.write(f_tot_b, 4, "Total General", self.fmt_total_lbl)
        ws.write(f_tot_b, 5, df_btot['Count_of_SKUs'].sum(), self.fmt_total_int)
        ws.write(f_tot_b, 6, 1.0, self.fmt_p)

        ws.set_column("A:A", 36)
        ws.set_column("B:B", 42)
        ws.set_column("C:C", 16)
        ws.set_column("D:D", 22)
        ws.set_column("E:E", 36)
        ws.set_column("F:F", 16)
        ws.set_column("G:G", 16)
        print("-> Hoja 'Summary' generada exitosamente.")

    # -------------------------------------------------------------------------
    # 2. MÉTRICAS POR CATEGORÍA + 2 GRÁFICAS TOTALMENTE AISLADAS
    # -------------------------------------------------------------------------
    def construir_hoja_metricas_categoria(self, con: duckdb.DuckDBPyConnection):
        """Separa los datos en 2 sub-tablas en la misma hoja y genera 2 gráficas aisladas."""
        sheet_data = "items_al_90%_level_categoria"
        ws_data = self.wb.add_worksheet(sheet_data)
        ws_data.set_tab_color('#7030A0')
        ws_data.hide_gridlines(2)

        df_cat = con.execute("SELECT * FROM items_al_90_level_categoria").fetchdf().fillna(0)

        # Criterio estricto de aislamiento:
        # Son OUT las categorías cuyo nombre empieza por (OUT) o que solo tienen cobertura en OUT
        es_out = df_cat['Categoria NielsenIQ'].str.upper().str.contains(r'^\s*\(OUT\)') | (
            (df_cat['% OUT'] > 0) & (df_cat['% Estándar'] == 0) & (df_cat['% IN'] == 0)
        )

        df_std_in = df_cat[~es_out].copy().reset_index(drop=True)
        df_out = df_cat[es_out].copy().reset_index(drop=True)

        n_std = len(df_std_in)
        n_out = len(df_out)

        # ---------------------------------------------------------------------
        # SECCIÓN 1: TABLA ESTÁNDAR + IN (Comienza en fila 0)
        # ---------------------------------------------------------------------
        ws_data.merge_range("A1:L1", "  1. COBERTURA ACV POR CATEGORÍA: ESTÁNDAR + IN", self.fmt_sec_hdr)
        for col_idx, col_name in enumerate(df_std_in.columns):
            ws_data.write(1, col_idx, col_name, self.fmt_tbl_hdr)

        for row_idx, row in df_std_in.iterrows():
            for col_idx, val in enumerate(row):
                col_name = df_std_in.columns[col_idx]
                if "%" in col_name or "Meta" in col_name: fmt = self.fmt_p
                elif "Venta" in col_name: fmt = self.fmt_c
                elif "SKU" in col_name: fmt = self.fmt_int
                else: fmt = self.fmt_txt
                ws_data.write(row_idx + 2, col_idx, val, fmt)

        # ---------------------------------------------------------------------
        # SECCIÓN 2: TABLA HIJOS OUT (Comienza después de la Tabla 1)
        # ---------------------------------------------------------------------
        fila_out_hdr = n_std + 4  # Índice Python 0-based
        ws_data.merge_range(f"A{fila_out_hdr + 1}:L{fila_out_hdr + 1}", "  2. COBERTURA ACV POR CATEGORÍA: HIJOS OUT", self.fmt_sec_hdr)
        for col_idx, col_name in enumerate(df_out.columns):
            ws_data.write(fila_out_hdr + 1, col_idx, col_name, self.fmt_tbl_hdr)

        for row_idx, row in df_out.iterrows():
            for col_idx, val in enumerate(row):
                col_name = df_out.columns[col_idx]
                if "%" in col_name or "Meta" in col_name: fmt = self.fmt_p
                elif "Venta" in col_name: fmt = self.fmt_c
                elif "SKU" in col_name: fmt = self.fmt_int
                else: fmt = self.fmt_txt
                ws_data.write(fila_out_hdr + 2 + row_idx, col_idx, val, fmt)

        ws_data.set_column("A:A", 38)
        ws_data.set_column("B:L", 16)
        print(f"-> Hoja '{sheet_data}' generada con 2 subtablas ({n_std} Standard/IN y {n_out} OUT).")

        # =====================================================================
        # GRÁFICA 1: ESTÁNDAR + IN (Pestaña Dedicada, Rango de Tabla 1)
        # =====================================================================
        if n_std > 0:
            ws_chart1 = self.wb.add_worksheet("Grafica_Standard_IN")
            ws_chart1.set_tab_color('#1B365D')
            ws_chart1.hide_gridlines(2)

            chart_std_in = self.wb.add_chart({'type': 'column', 'subtype': 'stacked'})
            rango_cats_std = f"='{sheet_data}'!$A$3:$A${n_std + 2}"

            # 1. Estándar (Verde)
            chart_std_in.add_series({
                'name':       f"='{sheet_data}'!$H$2",
                'categories': rango_cats_std,
                'values':     f"='{sheet_data}'!$H$3:$H${n_std + 2}",
                'fill':       {'color': '#70AD47'}
            })

            # 2. IN (Amarillo / Ocre)
            chart_std_in.add_series({
                'name':       f"='{sheet_data}'!$I$2",
                'categories': rango_cats_std,
                'values':     f"='{sheet_data}'!$I$3:$I${n_std + 2}",
                'fill':       {'color': '#FFC000'}
            })

            # Línea de Meta 90.99%
            line_meta1 = self.wb.add_chart({'type': 'line'})
            line_meta1.add_series({
                'name':       f"='{sheet_data}'!$L$2",
                'categories': rango_cats_std,
                'values':     f"='{sheet_data}'!$L$3:$L${n_std + 2}",
                'line':       {'color': '#C00000', 'width': 2.25, 'dash_type': 'dash'},
                'marker':     {'type': 'none'}
            })
            chart_std_in.combine(line_meta1)

            chart_std_in.set_title({
                'name': f'Balanceo y Cobertura ACV: ESTÁNDAR + IN vs Meta {UMBRAL_PAIS*100:.2f}% [{self.filtro_pais}]'
            })
            chart_std_in.set_x_axis({
                'name': 'Categoría NielsenIQ',
                'label_position': 'low',
                'text_rotation': -90,
                'num_font': {'size': 8}
            })
            chart_std_in.set_y_axis({
                'name': '% ACV Cubierto',
                'max': 1.15,
                'min': 0.0,
                'num_format': '0%'
            })
            chart_std_in.set_legend({'position': 'top'})

            ancho_std = max(1800, n_std * 34)
            chart_std_in.set_size({'width': ancho_std, 'height': 750})
            ws_chart1.insert_chart('B2', chart_std_in)

        # =====================================================================
        # GRÁFICA 2: EXCLUSIVA OUT (Pestaña Dedicada, Rango de Tabla 2)
        # =====================================================================
        if n_out > 0:
            ws_chart2 = self.wb.add_worksheet("Grafica_OUT")
            ws_chart2.set_tab_color('#E06666')
            ws_chart2.hide_gridlines(2)

            chart_out = self.wb.add_chart({'type': 'column'})

            # Rango exacto de la sub-tabla 2 en Excel
            r_start_out = fila_out_hdr + 3
            r_end_out = fila_out_hdr + 2 + n_out
            rango_cats_out = f"='{sheet_data}'!$A${r_start_out}:$A${r_end_out}"

            # OUT (Rosa / Rojo Suave)
            chart_out.add_series({
                'name':       f"='{sheet_data}'!$J${fila_out_hdr + 2}",
                'categories': rango_cats_out,
                'values':     f"='{sheet_data}'!$J${r_start_out}:$J${r_end_out}",
                'fill':       {'color': '#E06666'}
            })

            # Línea de Meta 90.99%
            line_meta2 = self.wb.add_chart({'type': 'line'})
            line_meta2.add_series({
                'name':       f"='{sheet_data}'!$L${fila_out_hdr + 2}",
                'categories': rango_cats_out,
                'values':     f"='{sheet_data}'!$L${r_start_out}:$L${r_end_out}",
                'line':       {'color': '#C00000', 'width': 2.25, 'dash_type': 'dash'},
                'marker':     {'type': 'none'}
            })
            chart_out.combine(line_meta2)

            chart_out.set_title({
                'name': f'Cobertura ACV: Hijos OUT vs Meta {UMBRAL_PAIS*100:.2f}% [{self.filtro_pais}]'
            })
            chart_out.set_x_axis({
                'name': 'Categoría NielsenIQ (Hijos OUT)',
                'label_position': 'low',
                'text_rotation': -45,  # Al ser pocas categorías, a -45° quedan legibles y ejecutivas
                'num_font': {'size': 9}
            })
            chart_out.set_y_axis({
                'name': '% ACV Cubierto',
                'max': 1.15,
                'min': 0.0,
                'num_format': '0%'
            })
            chart_out.set_legend({'position': 'top'})

            # Ancho proporcional para que las pocas barras no se deformen
            ancho_out = max(800, n_out * 140)
            chart_out.set_size({'width': ancho_out, 'height': 650})
            ws_chart2.insert_chart('B2', chart_out)

            print(f"-> Gráficas generadas: 'Grafica_Standard_IN' ({n_std} barras) y 'Grafica_OUT' ({n_out} barras).")

    # -------------------------------------------------------------------------
    # 3. DETALLE DE ITEMS (construir_hoja_items)
    # -------------------------------------------------------------------------
    def construir_hoja_items(self, con: duckdb.DuckDBPyConnection, tabla_origen: str, nombre_hoja: str, tab_color: str = None):
        """Vuelca los registros de auditoría aplicando particionamiento dinámico por FILAS_MAX_POR_HOJA."""
        if not tab_color:
            tab_color = "#2F5597" if "90" in nombre_hoja or "90" in tabla_origen else "#595959"

        cols = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM {tabla_origen}").fetchall()]

        idx_status = cols.index("Status_Autocoding") if "Status_Autocoding" in cols else -1
        idx_interp = cols.index("Interpretación") if "Interpretación" in cols else -1
        idx_venta  = cols.index("Venta Valor") if "Venta Valor" in cols else -1
        idx_res    = cols.index("Resultado esperado") if "Resultado esperado" in cols else -1
        idx_pred   = cols.index("Items to predict LPC_Eber") if "Items to predict LPC_Eber" in cols else -1
        idx_band   = cols.index("Posible Banded Pack") if "Posible Banded Pack" in cols else -1

        tot_filas = con.execute(f"SELECT COUNT(*) FROM {tabla_origen}").fetchone()[0]
        limite_filas = FILAS_MAX_POR_HOJA if FILAS_MAX_POR_HOJA else 1_000_000
        num_particiones = (tot_filas + limite_filas - 1) // limite_filas if tot_filas > 0 else 1

        def _crear_hoja(p_num):
            hoja_nombre = f"{nombre_hoja[:24]}_P{p_num}" if num_particiones > 1 else nombre_hoja
            ws_part = self.wb.add_worksheet(hoja_nombre)
            ws_part.set_tab_color(tab_color)
            ws_part.hide_gridlines(2)
            for c_idx, col_name in enumerate(cols):
                ws_part.write(0, c_idx, col_name, self.fmt_tbl_hdr)
            ws_part.set_column("A:A", 18)  # SKU
            ws_part.set_column("B:B", 18)  # EAN
            ws_part.set_column("C:C", 30)  # LPC
            ws_part.set_column("D:D", 14)  # Item_Type
            ws_part.set_column("E:E", 14)  # NanKey
            ws_part.set_column("F:F", 16)  # Venta Valor
            ws_part.set_column("G:G", 35)  # Status_Autocoding
            ws_part.set_column("H:H", 45)  # Descripcion_MELI
            ws_part.set_column("I:I", 30)  # Depto Meli
            ws_part.set_column("J:K", 28)  # Categorías NIQ
            ws_part.set_column("L:O", 18)  # Interpretaciones y flags
            return ws_part

        part = 1
        ws = _crear_hoja(part)
        fila_excel = 1
        chunk_size = 50_000

        cur = con.cursor()
        cur.execute(f"SELECT * FROM {tabla_origen}")

        while True:
            bloque = cur.fetchmany(chunk_size)
            if not bloque:
                break

            for fila in bloque:
                if fila_excel > limite_filas:
                    part += 1
                    ws = _crear_hoja(part)
                    fila_excel = 1

                for c_idx, val in enumerate(fila):
                    if c_idx == idx_status:
                        fmt = self._fmt_status(val)
                    elif c_idx == idx_interp:
                        fmt = self._fmt_seg(val)
                    elif c_idx == idx_venta:
                        fmt = self.fmt_c
                    elif c_idx in (idx_res, idx_pred, idx_band):
                        fmt = self.fmt_center
                    else:
                        fmt = self.fmt_txt
                    ws.write(fila_excel, c_idx, val, fmt)
                fila_excel += 1

        cur.close()

        if num_particiones > 1:
            print(f"-> Tabla '{tabla_origen}' dividida en {num_particiones} hojas ({tot_filas:,} registros, límite {limite_filas:,}).")
        else:
            print(f"-> Hoja '{nombre_hoja}' generada ({tot_filas:,} registros).")

    # Métodos compatibles
    def construir_detalle_90(self, con: duckdb.DuckDBPyConnection):
        self.construir_hoja_items(con, "aud_items_90", "Items_al_90%", "#2F5597")

    def construir_detalle_total(self, con: duckdb.DuckDBPyConnection):
        self.construir_hoja_items(con, "aud_items_tot", "Total_de_Items", "#595959")

    # -------------------------------------------------------------------------
    # 4. CIERRE Y GUARDADO
    # -------------------------------------------------------------------------
    def guardar(self):
        self.wb.close()
        print("\n" + "=" * 80)
        print(f"[REPORTE FINALIZADO CON ÉXITO]")
        print(f"Ubicación: {os.path.abspath(self.ruta_archivo)}")
        print("=" * 80)

    def close(self):
        self.guardar()