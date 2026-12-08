# -*- coding: utf-8 -*-
"""
COMPARATIVO SEMANAL VS BASE 12 SEMANAS (WK35-WK46 2026)
- Compara la semana recién procesada contra el Excel histórico de 12 semanas en:
  PONDERACION_SALIDA/WK35-WK46 2026/
- Soporta dos modos:
    1) Integrado en Fase 2 (con_vivo=engine.con): cero re-lectura del Excel semanal.
    2) Independiente / Menú [4] (con_vivo=None): lee el último Excel semanal en PONDERACION_SALIDA.
- Exporta PONDERACION_SALIDA/MELI_{PAIS}_Nuevos_{NIVEL}_{SEMANA}_vs_WK35_WK46.xlsx
"""

import csv
import glob
import os
import re
import tempfile
import time
import duckdb
import xlsxwriter
from python_calamine import CalamineWorkbook

from config import BASE_OUT_DIR, PAISES

CARPETA_12WKS = os.path.join(BASE_OUT_DIR, "WK35-WK46 2026")
NIVEL_DEFAULT = "90"                  # Opciones: "90" | "TOTAL"
COMPARAR_CONTRA_UNIVERSO_12WK = True  # True: valida contra TOTAL (100%) de las 12wks si existe -> nuevos nuevos reales
MAX_FILAS_EXCEL = 1_048_575


def _clean(v) -> str:
    return "" if v is None else re.sub(r"[\x00-\x08\x0B-\x0C\x0E-\x1F]", "", str(v).strip())


def _norm_key(sku: str) -> str:
    s = re.sub(r"[^0-9A-Z]", "", sku.upper())
    s = re.sub(r"^0*ML[A-Z]", "", s)
    return s.lstrip("0")


def _expr_key_sql(col_sql: str) -> str:
    return (
        f"LTRIM(REGEXP_REPLACE("
        f"REGEXP_REPLACE(UPPER(COALESCE(CAST({col_sql} AS VARCHAR), '')), '[^0-9A-Z]', '', 'g'), "
        f"'^0*ML[A-Z]', ''), '0')"
    )


def _hojas(wb: CalamineWorkbook, nivel: str) -> list:
    n = nivel.strip().upper()
    if n == "TOTAL":
        return [h for h in wb.sheet_names if "TOTAL" in h.upper() and "ITEM" in h.upper()]
    return [h for h in wb.sheet_names if "90" in h and "CATEGORIA" not in h.upper() and "LEVEL" not in h.upper()]


def _resolver_excel_12wks(pais: str) -> str | None:
    if not os.path.isdir(CARPETA_12WKS):
        return None
    exacto = os.path.join(CARPETA_12WKS, f"MELI_{pais}_Auditoria_Autocoding_Final_2026_WK35_WK46.xlsx")
    if os.path.exists(exacto):
        return exacto
    candidatos = [
        f for f in glob.glob(os.path.join(CARPETA_12WKS, f"*{pais}*.xlsx"))
        if not os.path.basename(f).startswith("~$")
        and "NUEVOS" not in os.path.basename(f).upper()
    ]
    if not candidatos:
        return None
    candidatos.sort(key=os.path.getmtime, reverse=True)
    return candidatos[0]


def _resolver_excel_semanal(pais: str, semana_tag: str = None) -> tuple:
    """Localiza el Excel semanal más reciente del país en BASE_OUT_DIR."""
    if semana_tag:
        exacto = os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Auditoria_Autocoding_Final_{semana_tag}.xlsx")
        if os.path.exists(exacto):
            return exacto, semana_tag

    patron = os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Auditoria_Autocoding_Final_W*.xlsx")
    candidatos = [
        f for f in glob.glob(patron)
        if not os.path.basename(f).startswith("~$")
        and "WK35" not in os.path.basename(f).upper()
    ]
    if not candidatos:
        return None, semana_tag or "SEM"
    candidatos.sort(key=os.path.getmtime, reverse=True)
    ruta = candidatos[0]
    m = re.search(r"_(W\d+)", os.path.basename(ruta), re.IGNORECASE)
    tag = m.group(1).upper() if m else (semana_tag or "SEM")
    return ruta, tag


def _cargar_skus_base_12wks(con, ruta_12wks: str, nivel: str) -> tuple:
    """Carga los SKUs del archivo de 12 semanas en la tabla '_comp_hist_skus'."""
    wb = CalamineWorkbook.from_path(ruta_12wks)

    # Priorizar TOTAL (100%) de las 12 semanas para asegurar nuevos nuevos absolutos
    if COMPARAR_CONTRA_UNIVERSO_12WK:
        hojas = _hojas(wb, "TOTAL")
        nivel_ref = "TOTAL (100%)"
        if not hojas:
            hojas = _hojas(wb, "90")
            nivel_ref = "90% (sin hoja Total en 12wks)"
    else:
        hojas = _hojas(wb, nivel)
        nivel_ref = f"{nivel}%"

    if not hojas:
        raise ValueError(f"Sin hojas válidas en '{ruta_12wks}'. Hojas: {wb.sheet_names}")

    fd, tmp_h = tempfile.mkstemp(suffix=".csv")
    os.close(fd)
    try:
        with open(tmp_h, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["KEY_SKU"])
            for h in hojas:
                it = iter(wb.get_sheet_by_name(h).to_python())
                hdr = [_clean(c).upper() for c in next(it)]
                idx_s = next(i for i, c in enumerate(hdr) if "SKU" in c)
                for row in it:
                    if row and len(row) > idx_s:
                        k = _norm_key(_clean(row[idx_s]))
                        if k:
                            w.writerow([k])
        tmp_sql = tmp_h.replace("\\", "/")
        con.execute(f"""
            CREATE OR REPLACE TABLE _comp_hist_skus AS
            SELECT DISTINCT KEY_SKU
            FROM read_csv_auto('{tmp_sql}', all_varchar=true, header=true)
            WHERE KEY_SKU != '';
        """)
    finally:
        if os.path.exists(tmp_h):
            os.remove(tmp_h)

    tot_base = con.execute("SELECT COUNT(*) FROM _comp_hist_skus").fetchone()[0]
    return tot_base, nivel_ref


def _cargar_semana_desde_excel(con, ruta_sem: str, nivel: str) -> tuple:
    """Carga la semana procesada desde Excel en '_comp_wk_act' (modo standalone)."""
    wb = CalamineWorkbook.from_path(ruta_sem)
    hojas = _hojas(wb, nivel)
    if not hojas:
        raise ValueError(f"Sin hojas para NIVEL='{nivel}' en '{ruta_sem}': {wb.sheet_names}")

    fd, tmp_w = tempfile.mkstemp(suffix=".csv")
    os.close(fd)
    headers = []
    try:
        with open(tmp_w, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            for idx_h, h in enumerate(hojas):
                it = iter(wb.get_sheet_by_name(h).to_python())
                hdr_raw = [_clean(c) for c in next(it)]
                if idx_h == 0:
                    headers = [c if c else f"COL_{i}" for i, c in enumerate(hdr_raw)]
                    w.writerow(["__KEY__"] + headers)
                idx_s = next(i for i, c in enumerate(hdr_raw) if "SKU" in c.upper())
                n_cols = len(headers)
                for row in it:
                    if not row or len(row) <= idx_s:
                        continue
                    sku = _clean(row[idx_s])
                    if not sku:
                        continue
                    w.writerow([_norm_key(sku)] + [_clean(row[i]) if i < len(row) else "" for i in range(n_cols)])
        tmp_sql = tmp_w.replace("\\", "/")
        con.execute(f"""
            CREATE OR REPLACE TABLE _comp_wk_act AS
            SELECT * FROM read_csv_auto('{tmp_sql}', all_varchar=true, header=true);
        """)
    finally:
        if os.path.exists(tmp_w):
            os.remove(tmp_w)

    return "_comp_wk_act", headers, '"__KEY__"'


def comparar_semana_vs_12wks(
    pais: str,
    semana_tag: str = None,
    nivel: str = NIVEL_DEFAULT,
    con_vivo: duckdb.DuckDBPyConnection = None,
    ruta_excel_semanal: str = None,
) -> str | None:
    """
    Compara la semana procesada contra el Excel de 12 semanas (WK35-WK46 2026)
    y exporta únicamente los SKUs nuevos nuevos reales.
    """
    t0 = time.time()
    pais = pais.strip().upper()
    nivel = nivel.strip().upper()

    ruta_12wks = _resolver_excel_12wks(pais)
    if not ruta_12wks:
        print(f"[OMITIDO COMP 12WKS | {pais}] No se encontró Excel base en '{CARPETA_12WKS}'.")
        return None

    es_con_propia = con_vivo is None
    con = duckdb.connect() if es_con_propia else con_vivo
    if es_con_propia:
        con.execute("PRAGMA threads = 8;")

    try:
        # 1) Cargar SKUs de las 12 semanas (WK35-WK46 2026)
        tot_12wks, nivel_ref_12wks = _cargar_skus_base_12wks(con, ruta_12wks, nivel)

        # 2) Resolver fuente de la semana procesada (en memoria desde Fase 2 o Excel en disco)
        if con_vivo is not None:
            tabla_wk = "aud_items_90" if nivel == "90" else "aud_items_tot"
            headers = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {tabla_wk}").fetchall()]
            col_sku = next(c for c in headers if "SKU" in c.upper())
            expr_key_wk = _expr_key_sql(f'w."{col_sku}"')
            tag_sem = semana_tag or "SEM"
        else:
            if ruta_excel_semanal and os.path.exists(ruta_excel_semanal):
                ruta_sem = ruta_excel_semanal
                m = re.search(r"_(W\d+)", os.path.basename(ruta_sem), re.IGNORECASE)
                tag_sem = semana_tag or (m.group(1).upper() if m else "SEM")
            else:
                ruta_sem, tag_sem = _resolver_excel_semanal(pais, semana_tag=semana_tag)
            if not ruta_sem:
                print(f"[OMITIDO COMP 12WKS | {pais}] No se encontró Excel semanal en '{BASE_OUT_DIR}'.")
                return None
            tabla_wk, headers, expr_key_wk = _cargar_semana_desde_excel(con, ruta_sem, nivel)

        # 3) Filtrar estrictamente los nuevos nuevos reales (LEFT JOIN ... WHERE IS NULL)
        cols_sel = ", ".join(f'w."{c}"' for c in headers)
        con.execute(f"""
            CREATE OR REPLACE TABLE _comp_nuevos AS
            SELECT {cols_sel}
            FROM {tabla_wk} w
            LEFT JOIN _comp_hist_skus h ON {expr_key_wk} = h.KEY_SKU
            WHERE h.KEY_SKU IS NULL;
        """)

        col_vta = next((c for c in headers if "VENTA" in c.upper()), None)
        vta_expr = f'COALESCE(SUM(TRY_CAST("{col_vta}" AS DOUBLE)), 0.0)' if col_vta else "0.0"

        tot_wk, vta_wk = con.execute(f"SELECT COUNT(*), {vta_expr} FROM {tabla_wk}").fetchone()
        tot_new, vta_new = con.execute(f"SELECT COUNT(*), {vta_expr} FROM _comp_nuevos").fetchone()
        pct_new = (tot_new / tot_wk) if tot_wk else 0.0

        # 4) Exportar Excel (Summary + Items_Nuevos paginado)
        os.makedirs(BASE_OUT_DIR, exist_ok=True)
        out_xlsx = os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Nuevos_{nivel}_{tag_sem}_vs_WK35_WK46.xlsx")

        wb_out = xlsxwriter.Workbook(
            out_xlsx,
            {"constant_memory": True, "strings_to_urls": False, "strings_to_formulas": False},
        )
        f_hdr = wb_out.add_format({"bold": True, "font_color": "#FFFFFF", "bg_color": "#1F497D", "border": 1})
        f_txt = wb_out.add_format({"border": 1})
        f_int = wb_out.add_format({"num_format": "#,##0", "border": 1})
        f_pct = wb_out.add_format({"num_format": "0.00%", "border": 1})
        f_mon = wb_out.add_format({"num_format": "$#,##0.00", "border": 1})

        ws_sum = wb_out.add_worksheet("Summary")
        ws_sum.hide_gridlines(2)
        ws_sum.set_column("A:A", 42)
        ws_sum.set_column("B:B", 48)
        ws_sum.write_row(0, 0, ["Métrica", "Valor"], f_hdr)
        ws_sum.write(1, 0, "País", f_txt); ws_sum.write(1, 1, pais, f_txt)
        ws_sum.write(2, 0, "Semana Evaluada", f_txt); ws_sum.write(2, 1, f"{tag_sem} (Nivel {nivel})", f_txt)
        ws_sum.write(3, 0, "Base Comparativa (12 semanas)", f_txt); ws_sum.write(3, 1, f"{os.path.basename(ruta_12wks)} [{nivel_ref_12wks}]", f_txt)
        ws_sum.write(4, 0, "SKUs Únicos en Base 12 Semanas", f_txt); ws_sum.write(4, 1, tot_12wks, f_int)
        ws_sum.write(5, 0, f"Total SKUs {tag_sem} ({nivel})", f_txt); ws_sum.write(5, 1, tot_wk, f_int)
        ws_sum.write(6, 0, "SKUs Ya Existentes en 12 Semanas", f_txt); ws_sum.write(6, 1, tot_wk - tot_new, f_int)
        ws_sum.write(7, 0, "SKUs Nuevos Reales (Excluyentes)", f_txt); ws_sum.write(7, 1, tot_new, f_int)
        ws_sum.write(8, 0, "% Nuevos sobre Semana", f_txt); ws_sum.write(8, 1, pct_new, f_pct)
        if col_vta:
            ws_sum.write(9, 0, f"Venta Valor Total {tag_sem}", f_txt); ws_sum.write(9, 1, vta_wk, f_mon)
            ws_sum.write(10, 0, "Venta Valor SKUs Nuevos Reales", f_txt); ws_sum.write(10, 1, vta_new, f_mon)

        cur = con.execute("SELECT * FROM _comp_nuevos")
        parte, fila_ws = 1, 1
        ws = wb_out.add_worksheet("Items_Nuevos")
        ws.hide_gridlines(2)
        ws.write_row(0, 0, headers, f_hdr)

        while True:
            chunk = cur.fetchmany(50_000)
            if not chunk:
                break
            for row in chunk:
                if fila_ws >= MAX_FILAS_EXCEL:
                    parte += 1
                    ws = wb_out.add_worksheet(f"Items_Nuevos_P{parte}")
                    ws.hide_gridlines(2)
                    ws.write_row(0, 0, headers, f_hdr)
                    fila_ws = 1
                ws.write_row(fila_ws, 0, [("" if v is None else v) for v in row])
                fila_ws += 1

        wb_out.close()

        print(
            f"[OK NUEVOS {pais} | {tag_sem} vs 12WKS ({nivel_ref_12wks})] {time.time() - t0:.1f}s | "
            f"Semana: {tot_wk:,} | Nuevos Reales: {tot_new:,} ({pct_new*100:.2f}%) -> {out_xlsx}"
        )
        return out_xlsx

    finally:
        con.execute("DROP TABLE IF EXISTS _comp_hist_skus;")
        con.execute("DROP TABLE IF EXISTS _comp_nuevos;")
        con.execute("DROP TABLE IF EXISTS _comp_wk_act;")
        if es_con_propia:
            con.close()


def main():
    lista_paises = [PAISES] if isinstance(PAISES, str) else PAISES
    for p in lista_paises:
        comparar_semana_vs_12wks(p.strip().upper(), nivel=NIVEL_DEFAULT)


if __name__ == "__main__":
    main()