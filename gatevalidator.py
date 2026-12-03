# -*- coding: utf-8 -*-
"""
VALIDADOR DE GATES DE FASE 1 (CIRCUIT BREAKERS)
- Gate 1: Control estricto de NANKEY <= 0 (-1) post-rescate XCODES.
- Gate 2: Comparación WKOLD vs WKNEW (variaciones en NANKEY o Descripción normalizada)
          + verificación contra el 90/90 de la semana anterior (Snapshot Parquet o Calamine).
- Si ambos gates pasan: exporta el archivo Nuevo RR29 (Parquet + CSV opcional) para Sam.
"""

import csv
import os
import re
import tempfile
import time
import duckdb
import xlsxwriter
from python_calamine import CalamineWorkbook

from config import periodo_a_semana
from state_manager import (
    obtener_referencia_90_anterior,
    obtener_wkold_para_comparar,
    registrar_fase1,
    ruta_nuevo_rr29,
    ruta_reporte_gate,
)

# Expresión DuckDB para llave canónica de SKU (match entre 13 dígitos, sin ceros y prefijos MLx)
EXPR_KEY_SKU = (
    "LTRIM(REGEXP_REPLACE(UPPER(TRIM(COALESCE(CAST({col} AS VARCHAR), ''))), "
    "'^0*ML[A-Z]|[^0-9A-Z]', '', 'g'), '0')"
)

# Normalización de descripción para evitar falsos positivos por espacios/acentos/mayúsculas
EXPR_NORM_DESC = (
    "REGEXP_REPLACE("
    "TRANSLATE(UPPER(TRIM(COALESCE(CAST({col} AS VARCHAR), ''))), "
    "'ÁÉÍÓÚÜÑÇáéíóúüñç', 'AEIOUUNCaeiouunc'), "
    "'\\s+', ' ', 'g')"
)


def _clean_cell(v) -> str:
    return "" if v is None else re.sub(r"[\x00-\x08\x0B-\x0C\x0E-\x1F]", "", str(v).strip())


def _norm_key_py(sku: str) -> str:
    s = re.sub(r"[^0-9A-Z]", "", sku.upper())
    s = re.sub(r"^0*ML[A-Z]", "", s)
    return s.lstrip("0")


def _cargar_90_anterior(con, tipo_ref: str, ruta_ref: str) -> int:
    """Carga los SKUs del 90/90 anterior en la tabla DuckDB 'ref_90_prev'."""
    if tipo_ref == "PARQUET":
        pq_sql = ruta_ref.replace("\\", "/")
        cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{pq_sql}') LIMIT 1").fetchall()]
        col_sku = next((c for c in cols if any(k in c.upper() for k in ("SKU", "UPC", "CREF"))), cols[0])
        expr_k = EXPR_KEY_SKU.format(col=f'"{col_sku}"')
        con.execute(f"""
            CREATE OR REPLACE TABLE ref_90_prev AS
            SELECT DISTINCT {expr_k} AS KEY_SKU
            FROM read_parquet('{pq_sql}')
            WHERE {expr_k} != '';
        """)
    elif tipo_ref == "EXCEL":
        wb = CalamineWorkbook.from_path(ruta_ref)
        hojas_90 = [
            h for h in wb.sheet_names
            if "90" in h and "CATEGORIA" not in h.upper() and "LEVEL" not in h.upper()
        ]
        if not hojas_90:
            raise ValueError(f"No se hallaron hojas 90% en '{ruta_ref}': {wb.sheet_names}")

        fd, tmp_csv = tempfile.mkstemp(suffix=".csv")
        os.close(fd)
        try:
            with open(tmp_csv, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["KEY_SKU"])
                for h in hojas_90:
                    it = iter(wb.get_sheet_by_name(h).to_python())
                    hdr = [_clean_cell(c).upper() for c in next(it)]
                    idx_sku = next(i for i, c in enumerate(hdr) if "SKU" in c)
                    for row in it:
                        if row and len(row) > idx_sku:
                            k = _norm_key_py(_clean_cell(row[idx_sku]))
                            if k:
                                w.writerow([k])
            tmp_sql = tmp_csv.replace("\\", "/")
            con.execute(f"""
                CREATE OR REPLACE TABLE ref_90_prev AS
                SELECT DISTINCT KEY_SKU
                FROM read_csv_auto('{tmp_sql}', all_varchar=true, header=true)
                WHERE KEY_SKU != '';
            """)
        finally:
            if os.path.exists(tmp_csv):
                os.remove(tmp_csv)
    else:
        con.execute("CREATE OR REPLACE TABLE ref_90_prev (KEY_SKU VARCHAR);")

    return con.execute("SELECT COUNT(*) FROM ref_90_prev").fetchone()[0]


def _exportar_excel_gate2(con, out_xlsx: str, pais: str, p_old: int, p_new: int):
    """Exporta reporte ejecutivo del Gate 2 (pestaña de bloqueo 90/90 + todas las variaciones)."""
    wb = xlsxwriter.Workbook(out_xlsx, {"strings_to_urls": False, "strings_to_formulas": False})
    f_hdr = wb.add_format({"bold": True, "font_color": "#FFFFFF", "bg_color": "#1B365D", "border": 1})
    f_red = wb.add_format({"bg_color": "#F8CECC", "font_color": "#9C0006", "bold": True, "border": 1})
    f_txt = wb.add_format({"border": 1})
    f_num = wb.add_format({"num_format": "$#,##0.00", "border": 1})

    headers = [
        "SKU_UPC", "CB_RAW", "EN_90_90_ANTERIOR", "TIPO_ANOMALIA",
        "NANKEY_WKOLD", "NANKEY_WKNEW",
        "DESCRIPCION_WKOLD", "DESCRIPCION_WKNEW",
        "VENTA_WKOLD", "VENTA_WKNEW",
    ]

    def _volcar(nombre_hoja: str, query_sql: str, tab_color: str):
        ws = wb.add_worksheet(nombre_hoja)
        ws.set_tab_color(tab_color)
        ws.hide_gridlines(2)
        ws.freeze_panes(1, 0)
        ws.write_row(0, 0, headers, f_hdr)
        filas = con.execute(query_sql).fetchall()
        for r_i, row in enumerate(filas, start=1):
            for c_i, val in enumerate(row):
                if c_i == 2 and val == "SI":
                    fmt = f_red
                elif c_i in (8, 9):
                    fmt = f_num
                else:
                    fmt = f_txt
                ws.write(r_i, c_i, val, fmt)
        ws.set_column("A:B", 18)
        ws.set_column("C:D", 24)
        ws.set_column("E:F", 16)
        ws.set_column("G:H", 46)
        ws.set_column("I:J", 16)
        return len(filas)

    _volcar(
        "Bloqueo_En_90_90",
        "SELECT * FROM anomalias_gate2 WHERE EN_90_90_ANTERIOR = 'SI' ORDER BY VENTA_WKNEW DESC",
        "#C00000",
    )
    _volcar(
        "Todas_Variaciones",
        "SELECT * FROM anomalias_gate2 ORDER BY EN_90_90_ANTERIOR DESC, VENTA_WKNEW DESC",
        "#2F5597",
    )
    wb.close()


def ejecutar_gates_fase1(
    pais: str,
    period_id: int,
    ruta_wknew: str,
    permitir_bypass_gate1: bool = False,
    exportar_csv_sam: bool = True,
) -> tuple:
    """
    Ejecuta Gate 1 y Gate 2 en secuencia.
    Retorna: (aprobado: bool, estatus: str, resumen: dict)
    """
    t0 = time.time()
    pais = pais.strip().upper()
    sem_new = periodo_a_semana(period_id)
    wknew_sql = ruta_wknew.replace("\\", "/")

    print("\n" + "=" * 85)
    print(f"VALIDACIÓN DE GATES FASE 1: {pais} | W{sem_new} (P{period_id})")
    print("=" * 85, flush=True)

    con = duckdb.connect()
    con.execute("PRAGMA threads = 8;")

    # =========================================================================
    # GATE 1: ¿Existen NANKEY = -1 tras rescate XCODES?
    # =========================================================================
    res_g1 = con.execute(f"""
        SELECT COUNT(*), COALESCE(ROUND(SUM(VTS_VALOR), 2), 0.0)
        FROM read_parquet('{wknew_sql}')
        WHERE TRY_CAST(NANKEY AS BIGINT) <= 0 OR NANKEY IS NULL
    """).fetchone()
    n_neg1, vta_neg1 = int(res_g1[0]), float(res_g1[1])

    ruta_rep_g1 = None
    if n_neg1 > 0:
        ruta_rep_g1 = ruta_reporte_gate(pais, period_id, "GATE1_NANKEY_MENOS1", ext="csv")
        rep_g1_sql = ruta_rep_g1.replace("\\", "/")
        con.execute(f"""
            COPY (
                SELECT * FROM read_parquet('{wknew_sql}')
                WHERE TRY_CAST(NANKEY AS BIGINT) <= 0 OR NANKEY IS NULL
                ORDER BY VTS_VALOR DESC
            ) TO '{rep_g1_sql}' (HEADER, DELIMITER ',');
        """)

        if not permitir_bypass_gate1:
            print(f"[GATE 1 - STAND BY] Se detectaron {n_neg1:,} filas aún en NANKEY = -1 (${vta_neg1:,.2f}).")
            print(f"  -> Evidencia para OGRDS/Ángel: {os.path.abspath(ruta_rep_g1)}")
            print("  -> Flujo detenido en STAND BY hasta corrección en OGRDS.", flush=True)
            registrar_fase1(
                pais=pais,
                period_id=period_id,
                ruta_parquet=ruta_wknew,
                estatus="STAND_BY_GATE1",
                detalle_gate=f"{n_neg1} filas en -1 (${vta_neg1:,.2f}) | {ruta_rep_g1}",
            )
            con.close()
            return False, "STAND_BY_GATE1", {
                "neg1_count": n_neg1,
                "neg1_venta": vta_neg1,
                "reporte_gate1": ruta_rep_g1,
            }
        else:
            print(f"[GATE 1 - BYPASS ACTIVO] {n_neg1:,} filas en -1 exportadas a '{ruta_rep_g1}'. Continuando a Gate 2...", flush=True)
    else:
        print("[GATE 1 - OK] 0 filas con NANKEY = -1.", flush=True)

    # =========================================================================
    # GATE 2: Comparación WKOLD vs WKNEW (SKU -> NANKEY / Descripción) + 90/90
    # =========================================================================
    wkold_info = obtener_wkold_para_comparar(pais, period_id)
    n_var_tot, n_var_90 = 0, 0
    ruta_rep_g2 = None

    if not wkold_info:
        print("[GATE 2 - LÍNEA BASE] No existe WKOLD previo en historial para este país. Se aprueba como base inicial.", flush=True)
    else:
        p_old = int(wkold_info["period_id"])
        sem_old = periodo_a_semana(p_old)
        wkold_sql = wkold_info["ruta_parquet"].replace("\\", "/")
        print(f"-> [GATE 2] Comparando WKOLD W{sem_old} (P{p_old}) vs WKNEW W{sem_new} (P{period_id})...", flush=True)

        expr_k = EXPR_KEY_SKU.format(col="UPC")
        expr_d = EXPR_NORM_DESC.format(col="AC_CREFDESCRIPTION")

        # Colapsar cada semana a 1 fila por SKU (tomando mayor venta si hubiera 2 sufijos)
        con.execute(f"""
            CREATE OR REPLACE TABLE wk_old_sku AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT
                    {expr_k} AS KEY_SKU,
                    UPC, CB_RAW,
                    CAST(NANKEY AS BIGINT) AS NANKEY,
                    COALESCE(AC_CREFDESCRIPTION, '') AS DESC_RAW,
                    {expr_d} AS DESC_NORM,
                    SUM(VTS_VALOR) OVER (PARTITION BY {expr_k}) AS VENTA_SKU,
                    ROW_NUMBER() OVER (PARTITION BY {expr_k} ORDER BY PERIODOS DESC, VTS_VALOR DESC) AS rn
                FROM read_parquet('{wkold_sql}')
            ) WHERE rn = 1;
        """)

        con.execute(f"""
            CREATE OR REPLACE TABLE wk_new_sku AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT
                    {expr_k} AS KEY_SKU,
                    UPC, CB_RAW,
                    CAST(NANKEY AS BIGINT) AS NANKEY,
                    COALESCE(AC_CREFDESCRIPTION, '') AS DESC_RAW,
                    {expr_d} AS DESC_NORM,
                    SUM(VTS_VALOR) OVER (PARTITION BY {expr_k}) AS VENTA_SKU,
                    ROW_NUMBER() OVER (PARTITION BY {expr_k} ORDER BY PERIODOS DESC, VTS_VALOR DESC) AS rn
                FROM read_parquet('{wknew_sql}')
            ) WHERE rn = 1;
        """)

        # Detectar SKUs comunes con variación en NANKEY o Descripción normalizada
        con.execute("""
            CREATE OR REPLACE TABLE vars_raw AS
            SELECT
                n.KEY_SKU,
                n.UPC AS SKU_UPC,
                n.CB_RAW,
                CASE
                    WHEN o.NANKEY != n.NANKEY AND o.DESC_NORM != n.DESC_NORM THEN 'CAMBIO NANKEY + DESCRIPCION'
                    WHEN o.NANKEY != n.NANKEY THEN 'CAMBIO NANKEY'
                    ELSE 'CAMBIO DESCRIPCION'
                END AS TIPO_ANOMALIA,
                o.NANKEY AS NANKEY_WKOLD,
                n.NANKEY AS NANKEY_WKNEW,
                o.DESC_RAW AS DESCRIPCION_WKOLD,
                n.DESC_RAW AS DESCRIPCION_WKNEW,
                ROUND(o.VENTA_SKU, 2) AS VENTA_WKOLD,
                ROUND(n.VENTA_SKU, 2) AS VENTA_WKNEW
            FROM wk_new_sku n
            INNER JOIN wk_old_sku o ON n.KEY_SKU = o.KEY_SKU
            WHERE o.NANKEY != n.NANKEY
               OR o.DESC_NORM != n.DESC_NORM;
        """)

        n_var_tot = con.execute("SELECT COUNT(*) FROM vars_raw").fetchone()[0]

        if n_var_tot == 0:
            print("[GATE 2 - OK] 0 variaciones en NANKEY ni Descripción respecto a WKOLD.", flush=True)
        else:
            tipo_90, ruta_90 = obtener_referencia_90_anterior(pais, period_actual=period_id)
            if not tipo_90:
                print(f"[GATE 2 - AVISO] {n_var_tot:,} variaciones detectadas, pero no hay archivo 90/90 previo para cruzar. Aprobando con alerta.", flush=True)
            else:
                n_ref90 = _cargar_90_anterior(con, tipo_90, ruta_90)
                print(f"  -> {n_var_tot:,} variaciones detectadas. Cruzando contra 90/90 previo ({tipo_90}: {n_ref90:,} SKUs)...", flush=True)

                con.execute("""
                    CREATE OR REPLACE TABLE anomalias_gate2 AS
                    SELECT
                        v.SKU_UPC,
                        v.CB_RAW,
                        CASE WHEN r.KEY_SKU IS NOT NULL THEN 'SI' ELSE 'NO' END AS EN_90_90_ANTERIOR,
                        v.TIPO_ANOMALIA,
                        v.NANKEY_WKOLD,
                        v.NANKEY_WKNEW,
                        v.DESCRIPCION_WKOLD,
                        v.DESCRIPCION_WKNEW,
                        v.VENTA_WKOLD,
                        v.VENTA_WKNEW
                    FROM vars_raw v
                    LEFT JOIN ref_90_prev r ON v.KEY_SKU = r.KEY_SKU;
                """)

                n_var_90 = con.execute(
                    "SELECT COUNT(*) FROM anomalias_gate2 WHERE EN_90_90_ANTERIOR = 'SI'"
                ).fetchone()[0]

                ruta_rep_g2 = ruta_reporte_gate(pais, period_id, "GATE2_ANOMALIAS_WK", ext="xlsx")
                _exportar_excel_gate2(con, ruta_rep_g2, pais, p_old, period_id)

                if n_var_90 > 0:
                    print(f"[GATE 2 - STAND BY] ¡BLOQUEO! {n_var_90:,} de {n_var_tot:,} SKUs con anomalía pertenecen al 90/90 anterior.")
                    print(f"  -> Reporte de diagnóstico: {os.path.abspath(ruta_rep_g2)}")
                    print("  -> Flujo detenido en STAND BY hasta revisión/corrección.", flush=True)
                    registrar_fase1(
                        pais=pais,
                        period_id=period_id,
                        ruta_parquet=ruta_wknew,
                        estatus="STAND_BY_GATE2",
                        detalle_gate=f"{n_var_90} anomalías en 90/90 (de {n_var_tot} totales) | {ruta_rep_g2}",
                    )
                    con.close()
                    return False, "STAND_BY_GATE2", {
                        "var_totales": n_var_tot,
                        "var_en_90": n_var_90,
                        "reporte_gate2": ruta_rep_g2,
                    }
                else:
                    print(f"[GATE 2 - OK] {n_var_tot:,} variaciones detectadas pero 0 pertenecen al 90/90 previo.")
                    print(f"  -> Log informativo guardado en: {os.path.abspath(ruta_rep_g2)}", flush=True)

    # =========================================================================
    # EXPORTACIÓN DEL NUEVO RR29 (APROBADO PARA SAM -> EDWIN)
    # =========================================================================
    out_rr29_pq = ruta_nuevo_rr29(pais, period_id, ext="parquet")
    out_pq_sql = out_rr29_pq.replace("\\", "/")
    con.execute(f"COPY (SELECT * FROM read_parquet('{wknew_sql}')) TO '{out_pq_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);")

    out_rr29_csv = None
    if exportar_csv_sam:
        out_rr29_csv = ruta_nuevo_rr29(pais, period_id, ext="csv")
        out_csv_sql = out_rr29_csv.replace("\\", "/")
        con.execute(f"COPY (SELECT * FROM read_parquet('{wknew_sql}')) TO '{out_csv_sql}' (HEADER, DELIMITER ',');")

    con.close()

    registrar_fase1(
        pais=pais,
        period_id=period_id,
        ruta_parquet=ruta_wknew,
        estatus="APROBADO",
        ruta_rr29=out_rr29_pq,
        detalle_gate=f"OK ({time.time() - t0:.1f}s) | var_tot={n_var_tot} | var_90={n_var_90}",
    )

    print("\n" + "=" * 85)
    print(f"[FASE 1 APROBADA - NUEVO RR29 LISTO] {pais} W{sem_new} (P{period_id}) en {time.time() - t0:.1f}s")
    print(f"  -> Parquet : {os.path.abspath(out_rr29_pq)}")
    if out_rr29_csv:
        print(f"  -> CSV Sam : {os.path.abspath(out_rr29_csv)}")
    print("  -> Siguiente paso manual: Pasar a Sam (CAT NIQ OGRDS) -> Edwin (Predicción) -> Sam (Reponer CAT NIQ).")
    print("=" * 85, flush=True)

    return True, "APROBADO", {
        "ruta_rr29_parquet": out_rr29_pq,
        "ruta_rr29_csv": out_rr29_csv,
        "neg1_count": n_neg1,
        "var_totales": n_var_tot,
        "var_en_90": n_var_90,
        "reporte_gate1": ruta_rep_g1,
        "reporte_gate2": ruta_rep_g2,
    }


if __name__ == "__main__":
    # Prueba directa sobre la última extracción ejecutada en el paso anterior
    from config import PAISES
    from state_manager import cargar_estado
    import glob

    pais_test = PAISES[0].strip().upper()
    archivos = sorted(glob.glob(os.path.join("HISTORIAL_ORACLE", pais_test, "*.parquet")), key=os.path.getmtime, reverse=True)
    if not archivos:
        print(f"[AVISO] Corre primero 'python .\\ext_oracle_data.py' para generar el Parquet de {pais_test}.")
    else:
        ruta = archivos[0]
        m = re.search(r"_P(\d{4})", os.path.basename(ruta))
        pid = int(m.group(1)) if m else 2446
        ejecutar_gates_fase1(pais_test, pid, ruta)