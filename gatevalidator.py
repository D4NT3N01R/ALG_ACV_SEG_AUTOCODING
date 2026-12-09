# -*- coding: utf-8 -*-
"""
VALIDADOR DE GATES DE FASE 1 (CIRCUIT BREAKERS)
- Gate 1: Control estricto de NANKEY <= 0 (-1) post-rescate XCODES.
- Gate 2: Comparación WKOLD vs WKNEW (variaciones en NANKEY o Descripción normalizada)
          + verificación contra el 90/90 de la semana anterior (Snapshot Parquet o Calamine).
- Si ambos gates pasan: exporta el archivo Nuevo RR29 (Parquet + CSV opcional) para Sam.
"""
import shutil
import csv
import os
import re
import tempfile
import time
import duckdb
import xlsxwriter
from python_calamine import CalamineWorkbook
from difflib import SequenceMatcher
from datetime import datetime

UMBRAL_SIMILITUD_GATE2 = 0.90  # >= 90% se considera variación menor del mismo producto



from config import periodo_a_semana, DIR_GATES_REPORTES, MAPA_PAIS_COMPLETO, etiqueta_semana_anual
from state_manager import (
    obtener_referencia_90_anterior,
    obtener_wkold_para_comparar,
    registrar_fase1,
    ruta_nuevo_rr29,
    ruta_reporte_gate,
)
def _similitud_desc(a: str, b: str) -> float:
    return SequenceMatcher(None, a or "", b or "").ratio()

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
    f_pct = wb.add_format({"num_format": "0.0%", "border": 1, "align": "right"})

    headers = [
        "SKU_UPC", "CB_RAW", "EN_90_90_ANTERIOR", "TIPO_ANOMALIA",
        "NANKEY_WKOLD", "NANKEY_WKNEW",
        "DESCRIPCION_WKOLD", "DESCRIPCION_WKNEW",
        "SIMILITUD_DESC", "VENTA_WKOLD", "VENTA_WKNEW",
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
                elif c_i == 8:
                    fmt = f_pct
                elif c_i in (9, 10):
                    fmt = f_num
                else:
                    fmt = f_txt
                ws.write(r_i, c_i, val, fmt)
        ws.set_column("A:B", 18)
        ws.set_column("C:D", 24)
        ws.set_column("E:F", 16)
        ws.set_column("G:H", 46)
        ws.set_column("I:I", 14)
        ws.set_column("J:K", 16)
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

def _actualizar_acumulado_gate2(con, pais: str, p_old: int, p_new: int) -> str:
    """Agrega las anomalías de la semana al CSV acumulado del país (sin duplicar si se re-corre el mismo periodo)."""
    ruta_acum = os.path.join(DIR_GATES_REPORTES, pais, f"GATE2_ACUMULADO_ANOMALIAS_{pais}.csv")
    os.makedirs(os.path.dirname(ruta_acum), exist_ok=True)
    acum_sql = ruta_acum.replace("\\", "/")

    sem_old = etiqueta_semana_anual(p_old)
    sem_new = etiqueta_semana_anual(p_new)
    fecha_hoy = datetime.now().strftime("%Y-%m-%d %H:%M")

    con.execute(f"""
        CREATE OR REPLACE TABLE acum_semana_actual AS
        SELECT
            '{pais}' AS PAIS,
            '{sem_old}' AS SEMANA_OLD,
            '{sem_new}' AS SEMANA_NEW,
            {int(p_new)} AS PERIOD_NEW,
            '{fecha_hoy}' AS FECHA_EJECUCION,
            *
        FROM anomalias_gate2;
    """)

    if os.path.exists(ruta_acum):
        con.execute(f"""
            CREATE OR REPLACE TABLE acum_final AS
            SELECT * FROM read_csv_auto('{acum_sql}', all_varchar=true, header=true)
            WHERE TRY_CAST(PERIOD_NEW AS BIGINT) != {int(p_new)}
            UNION ALL BY NAME
            SELECT * FROM acum_semana_actual;
        """)
    else:
        con.execute("CREATE OR REPLACE TABLE acum_final AS SELECT * FROM acum_semana_actual;")

    con.execute(f"""
        COPY (
            SELECT * FROM acum_final
            ORDER BY TRY_CAST(PERIOD_NEW AS BIGINT) DESC, EN_90_90_ANTERIOR DESC, TRY_CAST(VENTA_WKNEW AS DOUBLE) DESC
        ) TO '{acum_sql}' (HEADER, DELIMITER ',');
    """)
    return ruta_acum

def ejecutar_gates_fase1(
    pais: str,
    period_id: int,
    ruta_wknew: str,
) -> tuple:
    """
    Ejecuta Gate 1 (estricto sin bypass) y Gate 2 (NANKEY o Descripción con similitud < 90%).
    Si ambos pasan: exporta el Nuevo RR29 únicamente en CSV.
    """
    t0 = time.time()
    pais = pais.strip().upper()
    sem_new = periodo_a_semana(period_id)
    wknew_sql = ruta_wknew.replace("\\", "/")

    print("\n" + "=" * 85)
    print(f"VALIDACIÓN DE GATES FASE 1: {pais} | {sem_new} (P{period_id})")
    print("=" * 85, flush=True)

    con = duckdb.connect()
    con.execute("PRAGMA threads = 8;")
    con.create_function("similitud_desc", _similitud_desc, ["VARCHAR", "VARCHAR"], "DOUBLE")

    # =========================================================================
    # GATE 1: Estricto (si quedan NANKEY = -1 tras XCODES, se exportan y detiene)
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

        print(f"[GATE 1 - STAND BY] {n_neg1:,} filas aún en NANKEY = -1 (${vta_neg1:,.2f}).")
        print(f"  -> Evidencia para chequeo: {os.path.abspath(ruta_rep_g1)}")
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

    print("[GATE 1 - OK] 0 filas con NANKEY = -1.", flush=True)

    # =========================================================================
    # GATE 2: WKOLD vs WKNEW (NANKEY distinto o Descripción con similitud < 90%)
    # =========================================================================
    wkold_info = obtener_wkold_para_comparar(pais, period_id)
    n_var_tot, n_var_90 = 0, 0
    ruta_rep_g2 = None

    if not wkold_info:
        print("[GATE 2 - LÍNEA BASE] No existe WKOLD previo en historial para este país. Se aprueba como base inicial.", flush=True)
    else:
        p_old = int(wkold_info["period_id"])
        sem_old = etiqueta_semana_anual(p_old)
        wkold_sql = wkold_info["ruta_parquet"].replace("\\", "/")
        print(f"-> [GATE 2] Comparando WKOLD {sem_old} (P{p_old}) vs WKNEW {sem_new} (P{period_id}) [Umbral desc >= {UMBRAL_SIMILITUD_GATE2*100:.0f}%]...", flush=True)

        expr_k = EXPR_KEY_SKU.format(col="UPC")
        expr_d = EXPR_NORM_DESC.format(col="AC_CREFDESCRIPTION")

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

        # Solo evaluamos similitud en pares donde el texto cambió; cambios >= 90% se descartan como ruido
        con.execute(f"""
            CREATE OR REPLACE TABLE vars_raw AS
            WITH difs AS (
                SELECT
                    n.KEY_SKU,
                    n.UPC AS SKU_UPC,
                    n.CB_RAW,
                    o.NANKEY AS NANKEY_WKOLD,
                    n.NANKEY AS NANKEY_WKNEW,
                    o.DESC_RAW AS DESCRIPCION_WKOLD,
                    n.DESC_RAW AS DESCRIPCION_WKNEW,
                    CASE
                        WHEN o.DESC_NORM = n.DESC_NORM THEN 1.0
                        ELSE ROUND(similitud_desc(o.DESC_NORM, n.DESC_NORM), 4)
                    END AS SIMILITUD_DESC,
                    ROUND(o.VENTA_SKU, 2) AS VENTA_WKOLD,
                    ROUND(n.VENTA_SKU, 2) AS VENTA_WKNEW
                FROM wk_new_sku n
                INNER JOIN wk_old_sku o ON n.KEY_SKU = o.KEY_SKU
                WHERE o.NANKEY != n.NANKEY
                   OR o.DESC_NORM != n.DESC_NORM
            )
            SELECT
                KEY_SKU, SKU_UPC, CB_RAW,
                CASE
                    WHEN NANKEY_WKOLD != NANKEY_WKNEW AND SIMILITUD_DESC < {UMBRAL_SIMILITUD_GATE2}
                        THEN 'CAMBIO NANKEY + DESCRIPCION'
                    WHEN NANKEY_WKOLD != NANKEY_WKNEW
                        THEN 'CAMBIO NANKEY'
                    ELSE 'CAMBIO DESCRIPCION'
                END AS TIPO_ANOMALIA,
                NANKEY_WKOLD, NANKEY_WKNEW,
                DESCRIPCION_WKOLD, DESCRIPCION_WKNEW,
                SIMILITUD_DESC, VENTA_WKOLD, VENTA_WKNEW
            FROM difs
            WHERE NANKEY_WKOLD != NANKEY_WKNEW
               OR SIMILITUD_DESC < {UMBRAL_SIMILITUD_GATE2};
        """)

        n_var_tot = con.execute("SELECT COUNT(*) FROM vars_raw").fetchone()[0]

        if n_var_tot == 0:
            print("[GATE 2 - OK] 0 anomalías reales en NANKEY ni Descripción (< 90% similitud).", flush=True)
        else:
            tipo_90, ruta_90 = obtener_referencia_90_anterior(pais, period_actual=period_id)
            if not tipo_90:
                print(f"[GATE 2 - AVISO] {n_var_tot:,} anomalías detectadas, pero no hay archivo 90/90 previo para cruzar. Aprobando con alerta.", flush=True)
            else:
                n_ref90 = _cargar_90_anterior(con, tipo_90, ruta_90)
                print(f"  -> {n_var_tot:,} anomalías reales detectadas. Cruzando contra 90/90 previo ({tipo_90}: {n_ref90:,} SKUs)...", flush=True)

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
                        v.SIMILITUD_DESC,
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
                ruta_acum_g2 = _actualizar_acumulado_gate2(con, pais, p_old, period_id)

                if n_var_90 > 0:
                    print(f"[GATE 2 - ALERTA NO BLOQUEANTE] {n_var_90:,} de {n_var_tot:,} SKUs con anomalía pertenecen al 90/90 anterior.")
                    print(f"  -> Reporte semanal  : {os.path.abspath(ruta_rep_g2)}")
                    print(f"  -> Acumulado país   : {os.path.abspath(ruta_acum_g2)}")
                    print("  -> El flujo continúa para generar el Nuevo RR29.", flush=True)
                else:
                    print(f"[GATE 2 - OK] {n_var_tot:,} anomalías detectadas pero 0 pertenecen al 90/90 previo.")
                    print(f"  -> Reporte semanal  : {os.path.abspath(ruta_rep_g2)}")
                    print(f"  -> Acumulado país   : {os.path.abspath(ruta_acum_g2)}", flush=True)
   # =========================================================================
    # EXPORTACIÓN DEL NUEVO RR29 (LOCAL TEMP -> COPIA EN BLOQUES 4MB A RED)
    # =========================================================================
    iso2 = MAPA_PAIS_COMPLETO.get(pais, {}).get("iso2", pais[:2])
    mapa_nombre_pais = {
        "AR": "ARGENTINA", "BR": "BRAZIL", "CL": "CHILE",
        "CO": "COLOMBIA", "MX": "MEXICO", "PE": "PERU", "UY": "URUGUAY",
    }
    country_rr29 = mapa_nombre_pais.get(iso2, pais)
    proc_grp_desc = f"MELI 1P 3P ({iso2})"

    print("-> [RR29 1/3] Generando CSV temporal en disco local...", flush=True)
    fd_tmp, tmp_csv = tempfile.mkstemp(suffix=".csv")
    os.close(fd_tmp)
    tmp_csv_sql = tmp_csv.replace("\\", "/")

    try:
        con.execute(f"""
            COPY (
                SELECT
                    UPC                                         AS "External Code",
                    NANKEY                                      AS "NAN Key",
                    '{country_rr29}'                            AS "Country",
                    COALESCE(ID_CADENA, '')                     AS "Processing Group Code",
                    '{proc_grp_desc}'                           AS "Processing Group Description",
                    COALESCE(PC, '')                            AS "PC/LPC",
                    COALESCE(AC_CREFDESCRIPTION, '')            AS "Best External Description",
                    COALESCE(AC_CREFDEPTCODE, '')               AS "Department Code",
                    COALESCE(AC_CREFDEPTDESCRIPTION, '')        AS "Department Description",
                    ''                                          AS "Supplier Description",
                    ROUND(VTS_VALOR / NULLIF(UNIDADES, 0), 2)   AS "Price",
                    COALESCE(EAN_FROM_MELI, '')                 AS "Predicted Barcode",
                    ITEM_TYPE                                   AS "Item Type"
                FROM read_parquet('{wknew_sql}')
            ) TO '{tmp_csv_sql}' (HEADER, DELIMITER ',');
        """)
        tam_mb = os.path.getsize(tmp_csv) / (1024 * 1024)
        print(f"-> [RR29 2/3] CSV listo ({tam_mb:.2f} MB). Subiendo a servidor...", flush=True)

        out_rr29_csv = ruta_nuevo_rr29(pais, period_id, ext="csv")
        t_cp = time.time()
        with open(tmp_csv, "rb") as f_src, open(out_rr29_csv, "wb") as f_dst:
            shutil.copyfileobj(f_src, f_dst, length=4 * 1024 * 1024)
        print(f"-> [RR29 3/3] Subido en {time.time() - t_cp:.2f}s -> {out_rr29_csv}", flush=True)
    finally:
        if os.path.exists(tmp_csv):
            os.remove(tmp_csv)
    con.close()

    registrar_fase1(
        pais=pais,
        period_id=period_id,
        ruta_parquet=ruta_wknew,
        estatus="APROBADO",
        ruta_rr29=out_rr29_csv,
        detalle_gate=f"OK ({time.time() - t0:.1f}s) | var_tot={n_var_tot} | var_90={n_var_90}",
    )

    print("\n" + "=" * 85)
    print(f"[FASE 1 APROBADA - NUEVO RR29 LISTO] {pais} W{sem_new} (P{period_id}) en {time.time() - t0:.1f}s")
    print(f"  -> CSV Sam : {os.path.abspath(out_rr29_csv)}")
    print("  -> Siguiente paso manual: Pasar a Sam (CAT NIQ OGRDS) -> Edwin (Predicción) -> Sam (Reponer CAT NIQ).")
    print("=" * 85, flush=True)

    return True, "APROBADO", {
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