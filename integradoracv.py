# -*- coding: utf-8 -*-
"""
INTEGRADOR ACV V3.1: CRUCE ORACLE PARQUET + PARQUET VALIDACIÓN EDWIN/SAM (DIRECTO EN MEMORIA)
- Detecta y lee directamente VALIDACION_LPC_{ISO2}*.parquet (cero CSV intermedio).
- Restaura formatear_lpc_5_digitos() y la cascada oficial de norecup_2.py para:
    * LPC (OGRDs)
    * LPC_SUGERIDA_Y_NORMALIZADA (normalizada a 5 dígitos + prefijos IN/OUT + subcódigos)
    * LPC_FINAL_SUGERIDA
    * STATUS_RECUPERADO
- Aprovecha los campos enriquecidos de Fase 1 (EAN_FROM_MELI, PC, CATEGORIA, ITEM_TYPE) como respaldo.
"""

import glob
import os
import re
import time
from functools import lru_cache

import duckdb
import pandas as pd

from config import FILE_LPC_REF, MAPA_ISO, PAISES, DIR_ENTRADA_FASE2

QUITAR_SUBCODIGO = False
INVALIDOS_SQL = "('', 'NAN', 'NONE', 'NULL', '<NA>', 'SIN CLASIFICAR', 'NO MATCH', 'REVISAR', 'OUT MARKET')"


@lru_cache(maxsize=65536)
def _formatear_lpc_5_digitos(lpc_str: str) -> str:
    """Replica exacta de formatear_lpc_5_digitos() de norecup_2.py."""
    if lpc_str is None:
        return ""
    s = re.sub(r"\s+", " ", str(lpc_str).strip())
    if not s or s.upper() in {"NAN", "NONE", "NULL", "<NA>"}:
        return ""
    pref_io = ""
    m_io = re.match(r"^(\((?:IN|OUT)\))\s*(.*)$", s, flags=re.IGNORECASE)
    if m_io:
        pref_io = m_io.group(1).upper() + " "
        s = m_io.group(2).strip()
    s = re.sub(r"^(\d+)\s*[-/]\s*(\d+)", r"\1-\2", s)
    izquierda, resto = s.split(" ", 1) if " " in s else (s, "")
    m_sub = re.match(r"^(\d+)(?:[-/](\d+))?$", izquierda.strip())
    if m_sub:
        num_base = int(m_sub.group(1))
        sub_cod = m_sub.group(2)
        cod_final = f"{num_base:05d}" if (QUITAR_SUBCODIGO or not sub_cod) else f"{num_base:05d}-{sub_cod}"
        return f"{pref_io}{cod_final} {resto.strip().upper()}".strip()
    return f"{pref_io}{s.upper()}".strip()


def _limpiar_sql(expr: str) -> str:
    """Convierte vacíos, 'nan', 'None' o '<NA>' en NULL y limpia '.0' final."""
    if expr == "NULL":
        return "NULL"
    return (
        f"CASE WHEN UPPER(TRIM(COALESCE(TRY_CAST({expr} AS VARCHAR), ''))) "
        f"IN ('', 'NAN', 'NONE', 'NULL', '<NA>') THEN NULL "
        f"ELSE REGEXP_REPLACE(TRIM(TRY_CAST({expr} AS VARCHAR)), '\\.0$', '') END"
    )


def _col_tiene_datos(con, col_expr: str) -> bool:
    if not col_expr or col_expr == "NULL":
        return False
    res = con.execute(
        f"SELECT 1 FROM raw_lpc_source WHERE {_limpiar_sql(col_expr)} IS NOT NULL LIMIT 1"
    ).fetchone()
    return res is not None


def _resolver_archivo_validacion(pais: str, iso2: str, ruta_manual: str = None) -> tuple:
    """Resuelve (tipo, ruta) priorizando el Parquet de Edwin/Sam."""
    if ruta_manual:
        if not os.path.exists(ruta_manual):
            raise FileNotFoundError(f"No existe la ruta manual indicada: '{ruta_manual}'")
        ext = os.path.splitext(ruta_manual)[1].lower()
        tipo = "PARQUET" if ext == ".parquet" else ("CSV" if ext == ".csv" else "EXCEL")
        return tipo, ruta_manual
    if DIR_ENTRADA_FASE2 and os.path.isdir(DIR_ENTRADA_FASE2):
        patrones_red = [
            os.path.join(DIR_ENTRADA_FASE2, pais, "*.parquet"),
            os.path.join(DIR_ENTRADA_FASE2, iso2, "*.parquet"),
            os.path.join(DIR_ENTRADA_FASE2, f"*{iso2}*.parquet"),
            os.path.join(DIR_ENTRADA_FASE2, f"*{pais}*.parquet"),
        ]
        for pat in patrones_red:
            matches = [f for f in glob.glob(pat) if os.path.isfile(f) and not os.path.basename(f).startswith("~$")]
            if matches:
                matches.sort(key=os.path.getmtime, reverse=True)
                return "PARQUET", matches[0]

    patrones_pq = [
        f"VALIDACION_LPC_{iso2}*ACTUALIZADO*.parquet",
        f"VALIDACION_LPC_{pais}*Catalogo_RR29*.parquet",
        f"VALIDACION_LPC_{iso2}*.parquet",
        f"VALIDACION_LPC_{pais}*.parquet",
    ]
    for pat in patrones_pq:
        matches = [f for f in glob.glob(pat) if os.path.isfile(f) and not os.path.basename(f).startswith("~$")]
        if matches:
            matches.sort(key=os.path.getmtime, reverse=True)
            return "PARQUET", matches[0]

    for csv_cand in (f"LPC_MELI_{pais}.csv", f"LPC_MELI_{pais}.CSV"):
        if os.path.exists(csv_cand):
            return "CSV", csv_cand

    if os.path.exists(FILE_LPC_REF):
        return "EXCEL", FILE_LPC_REF

    raise FileNotFoundError(
        f"No se encontró Parquet de validación (VALIDACION_LPC_{iso2}*.parquet), "
        f"CSV (LPC_MELI_{pais}.csv) ni '{FILE_LPC_REF}'."
    )


def integrar_acv(pais: str = None, ruta_oracle: str = None, ruta_validacion: str = None) -> str:
    t0 = time.time()
    pais = pais.strip().upper() if pais else PAISES[0].strip().upper()
    iso2 = MAPA_ISO.get(pais, pais[:2])

    print("\n" + "=" * 80)
    print(f"INTEGRACIÓN ACV DIRECTA (FASE 1 + VALIDACIÓN EDWIN/SAM): {pais}")
    print("=" * 80)

    # 1. Localizar Parquet de extracción Oracle (Fase 1)
    archivo_oracle = ruta_oracle if (ruta_oracle and os.path.exists(ruta_oracle)) else f"extraccionoracle{pais}.parquet"
    if not os.path.exists(archivo_oracle):
        if os.path.exists("extraccionoracle.parquet"):
            archivo_oracle = "extraccionoracle.parquet"
        else:
            raise FileNotFoundError(f"No se encontró '{archivo_oracle}' para {pais}.")
    oracle_sql = archivo_oracle.replace("\\", "/")
    print(f"-> Base Oracle detectada : {archivo_oracle}")

    con = duckdb.connect()
    con.execute("PRAGMA threads = 8; PRAGMA memory_limit = '14GB'; PRAGMA preserve_insertion_order = false;")
    con.create_function("formatear_lpc_5", _formatear_lpc_5_digitos, ["VARCHAR"], "VARCHAR")

    # 2. Cargar catálogo de validación (Parquet directo en memoria / CSV / Excel respaldo)
    tipo_val, archivo_val = _resolver_archivo_validacion(pais, iso2, ruta_manual=ruta_validacion)
    val_sql = archivo_val.replace("\\", "/")

    if tipo_val == "PARQUET":
        print(f"-> [DIRECTO EN MEMORIA] Parquet validación: {archivo_val}")
        try:
            con.execute(f"CREATE OR REPLACE TABLE raw_lpc_source AS SELECT * FROM read_parquet('{val_sql}');")
        except Exception:
            df_red = pd.read_parquet(archivo_val)
            con.register("df_red_t", df_red)
            con.execute("CREATE OR REPLACE TABLE raw_lpc_source AS SELECT * FROM df_red_t;")
            con.unregister("df_red_t")
    elif tipo_val == "CSV":
        print(f"-> Catálogo LPC (CSV respaldo): {archivo_val}")
        con.execute(f"CREATE OR REPLACE TABLE raw_lpc_source AS SELECT * FROM read_csv_auto('{val_sql}', all_varchar=true, header=true);")
    else:
        print(f"-> Catálogo LPC (Excel maestro respaldo): {archivo_val}")
        xl = pd.ExcelFile(archivo_val)
        hoja_obj = next((h for h in xl.sheet_names if h.strip().upper() in [pais, iso2]), xl.sheet_names[0])
        df_lpc_raw = pd.read_excel(xl, sheet_name=hoja_obj, dtype=str).fillna("")
        con.register("df_lpc_t", df_lpc_raw)
        con.execute("CREATE OR REPLACE TABLE raw_lpc_source AS SELECT * FROM df_lpc_t;")
        con.unregister("df_lpc_t")

    info_lpc = con.execute("DESCRIBE SELECT * FROM raw_lpc_source").fetchall()
    cols_lpc_norm = {re.sub(r"\s+", " ", row[0].strip().upper()): row[0] for row in info_lpc}

    def find_col(exact_list, partial_list=None, exclude_list=None):
        excl = [e.upper() for e in (exclude_list or [])]
        for p in exact_list:
            p_norm = re.sub(r"\s+", " ", p.strip().upper())
            if p_norm in cols_lpc_norm:
                return f'"{cols_lpc_norm[p_norm]}"'
        if partial_list:
            for k, real in cols_lpc_norm.items():
                if any(e in k for e in excl):
                    continue
                if any(p.upper() in k for p in partial_list):
                    return f'"{real}"'
        return None

    c_sku = find_col(
        ["SKU- INTERNAL CODE", "SKU - INTERNAL CODE", "EXTERNAL CODE", "EXTERNAL_CODE", "SKU", "ITEM_CODE", "ITEM CODE"],
        ["SKU", "EXTERNAL"],
        exclude_list=["URL", "DESC"],
    )
    c_desc = find_col(
        ["DESCRIPCION_MELI", "DESCRIPCION_PRODUCTO", "DESCRIPCION PRODUCTO", "BEST EXTERNAL DESCRIPTION", "DESCRIPTION", "DESCRIPCION"],
        ["DESCRIPCION_MELI", "DESCRIPCION_PRODUCTO", "BEST EXTERNAL"],
    ) or next(
        (f'"{real}"' for k, real in cols_lpc_norm.items() if "DESC" in k and not any(x in k for x in ("GROUP", "DEPT", "SUPPLIER", "CAT"))),
        "NULL",
    )
    c_lpc = find_col(
        ["LPC- FROM OGRDS LOADS", "LPC - FROM OGRDS LOADS", "LPC_ORIGEN", "PC/LPC", "LPC", "CODIGO LPC"],
        ["OGRD", "LPC_ORIGEN", "PC/LPC"],
        exclude_list=["SUGER", "FINAL", "ARMON", "PROPUESTA", "EIM", "RECOMEND"],
    ) or "NULL"
    c_typ = find_col(["ITEM_TYPE", "ITEM TYPE", "ITEMTYPE"], ["ITEM_TYPE", "ITEM TYPE"]) or "NULL"

    # Categoría NIQ: prioriza columna con datos reales (evita elegir una columna vacía)
    c_cat = None
    for cand in ("CATEGORIA_NIQ", "CATEGORIA NIQ", "NIQ_CATEGORY", "CATEGORIA CORRECTA", "CONSOLIDADO"):
        c_try = find_col([cand])
        if c_try and _col_tiene_datos(con, c_try):
            c_cat = c_try
            break
    if not c_cat:
        c_cat = find_col([], ["CATEGORIA_NIQ", "CAT_NIQ"], exclude_list=["MELI", "COMPLETA"]) or "NULL"

    c_pbc = find_col(
        ["EAN- FROM MELI", "EAN - FROM MELI", "EAN_FROM_MELI", "PREDICTED BARCODE", "PREDICTED_BARCODE", "BARCODE", "EAN"],
        ["BARCODE", "EAN"],
    ) or "NULL"
    c_nan = find_col(["NANKEY", "NAN KEY", "NAN_KEY", "ITEM KEY"], ["NAN"]) or "NULL"
    c_dept = find_col(
        ["CATEGORIA_COMPLETA_MELI", "CATEGORIA_MELI", "DEPARTMENT DESCRIPTION", "DEPARTMENT_DESCRIPTION", "DEPARTMENT"],
        ["COMPLETA_MELI", "CATEGORIA_MELI", "DEPART"],
    ) or "NULL"

    # Columnas de propuesta (lógica fiel a norecup_2.py)
    c_arm = find_col(
        ["LPC SUGERIDA_Y_NORMALIZADA", "LPC_SUGERIDA_Y_NORMALIZADA", "LPC_ARMONIZADA", "LPC ARMONIZADA", "LPC_EIM_RECOMENDADA"],
        ["ARMONIZADA", "SUGERIDA_Y_NORMALIZADA"],
    ) or "NULL"
    c_prop = find_col(
        ["LPC_FINAL_SUGERIDA", "LPC FINAL SUGERIDA", "LPC_FINAL_PROPUESTA", "LPC FINAL PROPUESTA"],
        ["FINAL_PROPUESTA", "FINAL_SUGERIDA"],
    ) or "NULL"
    c_prop_niq = find_col(
        ["LPC_PROPUESTA_NIQ", "PROPUESTA NIQ", "PROPUESTA_NIQ"],
        ["PROPUESTA NIQ", "PROPUESTA_NIQ"],
    ) or "NULL"
    c_resf = find_col(
        ["RESULTADO_FINAL", "RESULTADO FINAL", "RESULTADO_AUTOMATIZACION", "RESULTADO AUTOMATIZACION"],
        ["RESULTADO FINAL", "RESULTADO AUTOMATIZACION"],
    ) or "NULL"
    c_st_rec = find_col(
        ["STATUS_RECUPERADO", "STATUS RECUPERADO", "ESTATUS_RECUPERADO"],
        ["STATUS_RECUPERADO", "ESTATUS_RECUPERADO"],
    ) or "NULL"

    if not c_sku:
        raise KeyError(f"No se encontró columna SKU en '{archivo_val}'. Columnas: {list(cols_lpc_norm.values())}")

    has_arm = _col_tiene_datos(con, c_arm)
    has_prop = _col_tiene_datos(con, c_prop)
    has_niq = _col_tiene_datos(con, c_prop_niq)
    has_resf = _col_tiene_datos(con, c_resf)

    if has_arm:
        c_lili_raw = c_arm
    elif has_prop:
        c_lili_raw = c_prop
    elif has_resf:
        c_lili_raw = c_resf
    else:
        c_lili_raw = "NULL"

    # Detección de STANDARD (idéntica a mask_std de norecup_2.py)
    std_cols = []
    for cand in ("ESTATUS", "STATUS"):
        c_try = find_col([cand], exclude_list=["RECUPERADO", "AUTOCOD"])
        if c_try and _col_tiene_datos(con, c_try):
            std_cols.append(c_try)
            break
    if not std_cols:
        for cand in ("HOJA", "FUENTE_PROPUESTA", "FUENTE PROPUESTA"):
            c_try = find_col([cand])
            if c_try and _col_tiene_datos(con, c_try):
                std_cols.append(c_try)
    if std_cols:
        expr_es_std = " OR ".join(
            f"CONTAINS(UPPER(TRIM(COALESCE(TRY_CAST({c} AS VARCHAR), ''))), 'STANDAR')" for c in std_cols
        )
    elif c_typ != "NULL":
        expr_es_std = f"CONTAINS(UPPER(TRIM(COALESCE(TRY_CAST({c_typ} AS VARCHAR), ''))), 'STANDAR')"
    else:
        expr_es_std = "FALSE"

    print(
        f"   * Mapeo -> SKU={c_sku} | LPC_OGRDS={c_lpc} | CAT_NIQ={c_cat} | "
        f"LPC_ARM={c_arm} | LPC_FIN={c_prop} | PROP_NIQ={c_prop_niq} | ST_REC={c_st_rec}"
    )

    has_arm_sql = "TRUE" if has_arm else "FALSE"
    has_prop_sql = "TRUE" if has_prop else "FALSE"
    has_niq_sql = "TRUE" if has_niq else "FALSE"

    # 3. Limpiar catálogo, aplicar cascada norecup_2 y normalizar LPC a 5 dígitos
    con.execute(f"""
    CREATE OR REPLACE TABLE maestro_lpc_base AS
    WITH prep AS (
        SELECT
            REGEXP_REPLACE(UPPER(COALESCE({_limpiar_sql(c_sku)}, '')), '[^0-9A-Z]', '', 'g') AS SKU_CLEAN,
            {_limpiar_sql(c_cat)} AS CATEGORIA_NIQ,
            {_limpiar_sql(c_pbc)} AS PREDICTED_BARCODE,
            {_limpiar_sql(c_nan)} AS NANKEY,
            {_limpiar_sql(c_dept)} AS DEPARTMENT_DESCRIPTION,
            {_limpiar_sql(c_desc)} AS DESC_LPC,
            {_limpiar_sql(c_lpc)} AS V_ORIG,
            {_limpiar_sql(c_typ)} AS ITEM_TYPE,
            {_limpiar_sql(c_lili_raw)} AS V_LILI,
            {_limpiar_sql(c_prop)} AS V_PROP,
            {_limpiar_sql(c_prop_niq)} AS V_NIQ,
            {_limpiar_sql(c_st_rec)} AS V_ST_REC,
            ({expr_es_std}) AS ES_STD
        FROM raw_lpc_source
        WHERE COALESCE({_limpiar_sql(c_sku)}, '') != ''
    )
    SELECT
        SKU_CLEAN,
        CATEGORIA_NIQ,
        PREDICTED_BARCODE,
        NANKEY,
        DEPARTMENT_DESCRIPTION,
        DESC_LPC,
        NULLIF(formatear_lpc_5(V_ORIG), '') AS LPC,
        ITEM_TYPE,
        NULLIF(formatear_lpc_5(
            CASE
                WHEN ES_STD THEN
                    CASE
                        WHEN {has_arm_sql}  AND UPPER(COALESCE(V_LILI, '')) NOT IN {INVALIDOS_SQL} THEN V_LILI
                        WHEN {has_niq_sql}  AND UPPER(COALESCE(V_NIQ,  '')) NOT IN {INVALIDOS_SQL} THEN V_NIQ
                        WHEN {has_prop_sql} AND UPPER(COALESCE(V_LILI, '')) NOT IN {INVALIDOS_SQL} THEN V_LILI
                        ELSE V_ORIG
                    END
                WHEN UPPER(COALESCE(V_LILI, '')) NOT IN {INVALIDOS_SQL} THEN V_LILI
                ELSE V_ORIG
            END
        ), '') AS LPC_SUG_NORM,
        COALESCE(V_PROP, V_LILI) AS LPC_FINAL_SUG,
        COALESCE(
            V_ST_REC,
            CASE
                WHEN ES_STD THEN
                    CASE
                        WHEN {has_arm_sql}  AND UPPER(COALESCE(V_LILI, '')) NOT IN {INVALIDOS_SQL} THEN 'LPC ARMONIZADA (STANDARD)'
                        WHEN {has_niq_sql}  AND UPPER(COALESCE(V_NIQ,  '')) NOT IN {INVALIDOS_SQL} THEN 'PROPUESTA NIQ (STANDARD)'
                        WHEN {has_prop_sql} AND UPPER(COALESCE(V_LILI, '')) NOT IN {INVALIDOS_SQL} THEN 'LPC FINAL PROPUESTA'
                        ELSE 'CONSERVADO ORIGINAL'
                    END
                WHEN UPPER(COALESCE(V_LILI, '')) NOT IN {INVALIDOS_SQL} THEN 'LPC FINAL PROPUESTA'
                ELSE 'CONSERVADO ORIGINAL'
            END
        ) AS STATUS_REC
    FROM prep;
    """)

    con.execute("""
    CREATE OR REPLACE TABLE dic_lpc_unificado AS
    WITH llaves_expandidas AS (
        SELECT
            LTRIM(REGEXP_REPLACE(SKU_CLEAN, '^0*ML[A-Z]', ''), '0') AS LLAVE,
            1 AS PRIO,
            CATEGORIA_NIQ, PREDICTED_BARCODE, NANKEY, DEPARTMENT_DESCRIPTION, DESC_LPC,
            LPC, ITEM_TYPE, LPC_SUG_NORM, LPC_FINAL_SUG, STATUS_REC
        FROM maestro_lpc_base
        WHERE LTRIM(REGEXP_REPLACE(SKU_CLEAN, '^0*ML[A-Z]', ''), '0') != ''

        UNION ALL

        SELECT
            LTRIM(REGEXP_REPLACE(PREDICTED_BARCODE, '[^0-9]', '', 'g'), '0') AS LLAVE,
            2 AS PRIO,
            CATEGORIA_NIQ, PREDICTED_BARCODE, NANKEY, DEPARTMENT_DESCRIPTION, DESC_LPC,
            LPC, ITEM_TYPE, LPC_SUG_NORM, LPC_FINAL_SUG, STATUS_REC
        FROM maestro_lpc_base
        WHERE PREDICTED_BARCODE IS NOT NULL
          AND UPPER(PREDICTED_BARCODE) NOT IN ('', '0', 'SIN EAN', 'NULL', 'NAN')
          AND LTRIM(REGEXP_REPLACE(PREDICTED_BARCODE, '[^0-9]', '', 'g'), '0') != ''
    )
    SELECT
        LLAVE,
        ARG_MIN(CATEGORIA_NIQ, PRIO) AS CATEGORIA_NIQ,
        ARG_MIN(PREDICTED_BARCODE, PRIO) AS PREDICTED_BARCODE,
        ARG_MIN(NANKEY, PRIO) AS NANKEY,
        ARG_MIN(DEPARTMENT_DESCRIPTION, PRIO) AS DEPARTMENT_DESCRIPTION,
        ARG_MIN(DESC_LPC, PRIO) AS DESC_LPC,
        ARG_MIN(LPC, PRIO) AS LPC,
        ARG_MIN(ITEM_TYPE, PRIO) AS ITEM_TYPE,
        ARG_MIN(LPC_SUG_NORM, PRIO) AS LPC_SUG_NORM,
        ARG_MIN(LPC_FINAL_SUG, PRIO) AS LPC_FINAL_SUG,
        ARG_MIN(STATUS_REC, PRIO) AS STATUS_REC
    FROM llaves_expandidas
    GROUP BY LLAVE;
    """)

    con.execute("""
    CREATE OR REPLACE TABLE dic_lpc_nankey AS
    SELECT
        LTRIM(NANKEY, '0') AS KEY_NAN,
        MAX(CATEGORIA_NIQ) AS CATEGORIA_NIQ,
        MAX(PREDICTED_BARCODE) AS PREDICTED_BARCODE,
        MAX(NANKEY) AS NANKEY,
        MAX(DEPARTMENT_DESCRIPTION) AS DEPARTMENT_DESCRIPTION,
        MAX(DESC_LPC) AS DESC_LPC,
        MAX(LPC) AS LPC,
        MAX(ITEM_TYPE) AS ITEM_TYPE,
        MAX(LPC_SUG_NORM) AS LPC_SUG_NORM,
        MAX(LPC_FINAL_SUG) AS LPC_FINAL_SUG,
        MAX(STATUS_REC) AS STATUS_REC
    FROM maestro_lpc_base
    WHERE NANKEY IS NOT NULL AND TRY_CAST(NANKEY AS BIGINT) > 0 AND LTRIM(NANKEY, '0') != ''
    GROUP BY KEY_NAN;
    """)

    con.execute("DROP TABLE raw_lpc_source; DROP TABLE maestro_lpc_base;")

    # 4. Pre-agrupar Oracle por SKU único aprovechando columnas enriquecidas de Fase 1
    info_oracle = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{oracle_sql}')").fetchall()
    cols_ora = {row[0].strip().upper(): row[0].strip() for row in info_oracle}

    def col_ora(posibles, default="NULL"):
        for p in posibles:
            if p.upper() in cols_ora:
                return f'"{cols_ora[p.upper()]}"'
        return default

    r_sku  = col_ora(["UPC", "SKU", "EXTERNAL_CODE", "AC_CREF"], f'"{list(cols_ora.values())[0]}"')
    r_vta  = col_ora(["VTS_VALOR", "VENTA", "VENTAS", "VALOR"], f'"{list(cols_ora.values())[1]}"')
    r_cad  = col_ora(["ID_CADENA", "CADENA"], "'SIN_CADENA'")
    r_nan  = col_ora(["NANKEY", "NAN_KEY", "NAN KEY"])
    r_desc = col_ora(["AC_CREFDESCRIPTION"])
    r_dept = col_ora(["AC_CREFDEPTDESCRIPTION"])
    r_ean  = col_ora(["EAN_FROM_MELI"])
    r_pc   = col_ora(["PC"])
    r_cat  = col_ora(["CATEGORIA"])
    r_ityp = col_ora(["ITEM_TYPE"])

    con.execute(f"""
    CREATE OR REPLACE TABLE oracle_skus_unicos AS
    WITH base_raw AS (
        SELECT
            REGEXP_REPLACE(UPPER(COALESCE({_limpiar_sql(r_sku)}, '0')), '[^0-9A-Z]', '', 'g') AS SKU_CLEAN,
            {_limpiar_sql(r_cad)} AS ID_CADENA,
            {_limpiar_sql(r_nan)} AS NANKEY_ORACLE,
            {_limpiar_sql(r_desc)} AS DESC_ORACLE,
            {_limpiar_sql(r_dept)} AS DEPT_ORACLE,
            {_limpiar_sql(r_ean)} AS EAN_ORACLE,
            {_limpiar_sql(r_pc)} AS PC_ORACLE,
            {_limpiar_sql(r_cat)} AS CAT_ORACLE,
            {_limpiar_sql(r_ityp)} AS ITEM_TYPE_ORACLE,
            TRY_CAST({r_vta} AS DOUBLE) AS VENTA
        FROM read_parquet('{oracle_sql}')
        WHERE TRY_CAST({r_vta} AS DOUBLE) > 0
    )
    SELECT
        CASE WHEN LENGTH(SKU_CLEAN) < 13 THEN LPAD(SKU_CLEAN, 13, '0') ELSE SKU_CLEAN END AS SKU_NORM,
        LTRIM(REGEXP_REPLACE(SKU_CLEAN, '^0*ML[A-Z]', ''), '0') AS LLAVE_BUSQUEDA,
        COALESCE(MAX(ID_CADENA), 'SIN_CADENA') AS ID_CADENA,
        MAX(CASE WHEN TRY_CAST(NANKEY_ORACLE AS BIGINT) > 0 THEN NANKEY_ORACLE ELSE NULL END) AS NANKEY_ORACLE_OK,
        MAX(NANKEY_ORACLE) AS NANKEY_ORACLE_RAW,
        LTRIM(MAX(CASE WHEN TRY_CAST(NANKEY_ORACLE AS BIGINT) > 0 THEN NANKEY_ORACLE ELSE NULL END), '0') AS KEY_NAN,
        MAX(DESC_ORACLE) AS DESC_ORACLE,
        MAX(DEPT_ORACLE) AS DEPT_ORACLE,
        MAX(EAN_ORACLE) AS EAN_ORACLE,
        MAX(PC_ORACLE) AS PC_ORACLE,
        MAX(CAT_ORACLE) AS CAT_ORACLE,
        MAX(ITEM_TYPE_ORACLE) AS ITEM_TYPE_ORACLE,
        ROUND(SUM(VENTA), 2) AS VTS_VALOR
    FROM base_raw
    GROUP BY 1, 2;
    """)

    archivo_salida = f"base_balanceo_acv{pais}.parquet"
    temp_output = archivo_salida + ".tmp"

    con.execute(f"""
    COPY (
        SELECT
            raw.ID_CADENA,
            raw.SKU_NORM AS SKU,
            CASE
                WHEN COALESCE(d1.PREDICTED_BARCODE, d2.PREDICTED_BARCODE, raw.EAN_ORACLE) IS NOT NULL
                     AND TRIM(COALESCE(d1.PREDICTED_BARCODE, d2.PREDICTED_BARCODE, raw.EAN_ORACLE)) NOT IN ('', '0', 'SIN EAN', 'NULL', 'NaN')
                    THEN TRIM(COALESCE(d1.PREDICTED_BARCODE, d2.PREDICTED_BARCODE, raw.EAN_ORACLE))
                ELSE 'SIN EAN'
            END AS PREDICTED_BARCODE,
            COALESCE(d1.DESC_LPC, d2.DESC_LPC, raw.DESC_ORACLE, 'SKU_' || raw.SKU_NORM) AS DESCRIPCION_PRODUCTO,
            COALESCE(
                NULLIF(TRIM(COALESCE(d1.CATEGORIA_NIQ, d2.CATEGORIA_NIQ, raw.CAT_ORACLE)), ''),
                'CATEGORIA_NO_IDENTIFICADA'
            ) AS CATEGORIA_NIQ,
            COALESCE(
                NULLIF(TRIM(COALESCE(d1.DEPARTMENT_DESCRIPTION, d2.DEPARTMENT_DESCRIPTION, raw.DEPT_ORACLE)), ''),
                'SIN CATEGORIA'
            ) AS DEPARTMENT_DESCRIPTION,
            COALESCE(raw.NANKEY_ORACLE_OK, d1.NANKEY, d2.NANKEY, raw.NANKEY_ORACLE_RAW) AS NANKEY,
            raw.VTS_VALOR,
            NULLIF(formatear_lpc_5(COALESCE(d1.LPC, d2.LPC, raw.PC_ORACLE)), '') AS LPC,
            NULLIF(TRIM(COALESCE(d1.ITEM_TYPE, d2.ITEM_TYPE, raw.ITEM_TYPE_ORACLE)), '') AS ITEM_TYPE,
            COALESCE(formatear_lpc_5(COALESCE(d1.LPC_SUG_NORM, d2.LPC_SUG_NORM)), '') AS LPC_SUGERIDA_Y_NORMALIZADA,
            COALESCE(d1.LPC_FINAL_SUG, d2.LPC_FINAL_SUG, '') AS LPC_FINAL_SUGERIDA,
            COALESCE(d1.STATUS_REC, d2.STATUS_REC, '') AS STATUS_RECUPERADO
        FROM oracle_skus_unicos raw
        LEFT JOIN dic_lpc_unificado d1 ON raw.LLAVE_BUSQUEDA = d1.LLAVE
        LEFT JOIN dic_lpc_nankey    d2 ON raw.KEY_NAN = d2.KEY_NAN
    ) TO '{temp_output}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)

    if os.path.exists(archivo_salida):
        os.remove(archivo_salida)
    os.rename(temp_output, archivo_salida)

    res = con.execute(f"""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE CATEGORIA_NIQ != 'CATEGORIA_NO_IDENTIFICADA'),
            COUNT(*) FILTER (WHERE COALESCE(LPC_SUGERIDA_Y_NORMALIZADA, '') != ''),
            ROUND(SUM(VTS_VALOR), 2)
        FROM read_parquet('{archivo_salida}');
    """).fetchone()

    muestra = [
        r[0] for r in con.execute(f"""
            SELECT DISTINCT LPC_SUGERIDA_Y_NORMALIZADA
            FROM read_parquet('{archivo_salida}')
            WHERE COALESCE(LPC_SUGERIDA_Y_NORMALIZADA, '') != ''
            LIMIT 3
        """).fetchall()
    ]

    con.close()
    print(
        f"[ÉXITO INTEGRACIÓN] {archivo_salida}: {res[0]:,} SKUs únicos | "
        f"Con CAT_NIQ: {res[1]:,} ({res[1]/max(res[0],1)*100:.2f}%) | "
        f"Con LPC Sugerida: {res[2]:,} | Venta: ${res[3]:,.2f} ({time.time() - t0:.2f} s)"
    )
    print(f"   * Muestra 5 dígitos: {muestra}")
    return archivo_salida


def main():
    integrar_acv()


if __name__ == "__main__":
    main()