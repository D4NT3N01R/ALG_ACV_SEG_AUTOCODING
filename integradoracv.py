# -*- coding: utf-8 -*-
"""
INTEGRADOR ACV: CRUCE ORACLE PARQUET + CATÁLOGO MAESTRO LPC (ALTO RENDIMIENTO)
- Unifica llaves de búsqueda (SKU, SKU sin ceros/ML, EAN, NanKey) en un índice único con prioridad.
- Ejecuta un solo Hash Join directo en DuckDB (evita productos cartesianos y desborde de RAM en Brasil).
- Exporta base_balanceo_acv{PAIS}.parquet a nivel SKU único (1 fila por SKU).
"""

import os
import time
import duckdb
import pandas as pd

from config import (
    PAISES,
    FILE_LPC_REF,
    MAPA_ISO
)


def integrar_acv(pais: str = None):
    t0 = time.time()
    pais = pais.strip().upper() if pais else PAISES[0].strip().upper()
    iso2 = MAPA_ISO.get(pais, pais[:2])

    print("\n" + "=" * 80)
    print(f"INTEGRACIÓN ACV CON CATÁLOGO LPC ({pais})")
    print("=" * 80)

    # 1. Localizar extracción de Oracle
    archivo_oracle = f"extraccionoracle{pais}.parquet"
    if not os.path.exists(archivo_oracle):
        if os.path.exists("extraccionoracle.parquet"):
            archivo_oracle = "extraccionoracle.parquet"
        else:
            raise FileNotFoundError(f"No se encontró '{archivo_oracle}' para {pais}.")

    print(f"-> Base Oracle detectada: {archivo_oracle}")

    con = duckdb.connect()
    con.execute("PRAGMA threads = 8;")
    con.execute("PRAGMA memory_limit = '14GB';")
    con.execute("PRAGMA preserve_insertion_order = false;")

    # 2. Cargar catálogo LPC
    ar_ref_csv = f"LPC_MELI_{pais}.csv"
    if os.path.exists(ar_ref_csv):
        print(f"-> Catálogo LPC (CSV dedicado): {ar_ref_csv}")
        con.execute(f"""
            CREATE OR REPLACE TABLE raw_lpc_source AS
            SELECT * FROM read_csv_auto('{ar_ref_csv}', all_varchar=true, header=true);
        """)
    elif os.path.exists(FILE_LPC_REF):
        print(f"-> Catálogo LPC (Excel maestro): {FILE_LPC_REF}")
        xl = pd.ExcelFile(FILE_LPC_REF)
        hoja_objetivo = next(
            (h for h in xl.sheet_names if h.strip().upper() in [pais, iso2]),
            xl.sheet_names[0]
        )
        print(f"-> Leyendo hoja del catálogo: '{hoja_objetivo}'...")
        df_lpc_raw = pd.read_excel(xl, sheet_name=hoja_objetivo, dtype=str).fillna("")
        con.register("df_lpc_t", df_lpc_raw)
        con.execute("CREATE OR REPLACE TABLE raw_lpc_source AS SELECT * FROM df_lpc_t;")
    else:
        raise FileNotFoundError(f"No se encontró catálogo LPC para {pais}.")

    info_lpc = con.execute("DESCRIBE SELECT * FROM raw_lpc_source").fetchall()
    cols_lpc_up = {row[0].strip().upper(): row[0].strip() for row in info_lpc}

    def find_col(exact_list, partial_list=None):
        for p in exact_list:
            if p.upper() in cols_lpc_up:
                return f'"{cols_lpc_up[p.upper()]}"'
        if partial_list:
            for k, real in cols_lpc_up.items():
                for p in partial_list:
                    if p.upper() in k:
                        return f'"{real}"'
        return None

    c_sku = find_col(
        ["SKU- INTERNAL CODE", "SKU - INTERNAL CODE", "EXTERNAL CODE", "EXTERNAL_CODE", "SKU", "ITEM_CODE", "ITEM CODE"],
        ["SKU", "EXTERNAL"]
    )
    c_desc = find_col(
        ["DESCRIPCION_MELI", "DESCRIPCION PRODUCTO", "DESCRIPCION_PRODUCTO", "BEST EXTERNAL DESCRIPTION", "DESCRIPTION", "DESCRIPCION"],
        ["DESCRIPCION_MELI", "DESCRIPCION PRODUCTO", "BEST EXTERNAL"]
    ) or next((f'"{cols_lpc_up[k]}"' for k in cols_lpc_up if "DESC" in k and "GROUP" not in k and "DEPT" not in k and "SUPPLIER" not in k), "''")
    c_lpc = find_col(["LPC- FROM OGRDS LOADS", "LPC - FROM OGRDS LOADS", "LPC", "CODIGO LPC", "LPC_DESC"], ["LPC"]) or "''"
    c_typ = find_col(["ITEM_TYPE", "ITEM TYPE", "ITEMTYPE", "TYPE", "TIPO"], ["ITEM_TYPE", "ITEM TYPE"]) or "''"
    c_cat = find_col(["CATEGORIA_NIQ", "CATEGORIA NIQ", "NIQ_CATEGORY"], ["CATEGORIA_NIQ", "CAT_NIQ", "CATEGORIA"])
    c_pbc = find_col(["EAN- FROM MELI", "EAN - FROM MELI", "PREDICTED BARCODE", "PREDICTED_BARCODE", "BARCODE", "EAN"], ["BARCODE", "EAN"]) or "''"
    c_nan = find_col(["NANKEY", "NAN KEY", "NAN_KEY", "ITEM KEY"], ["NAN"]) or "''"
    c_dept = find_col(["CATEGORIA_COMPLETA_MELI", "DEPARTMENT DESCRIPTION", "DEPARTMENT_DESCRIPTION", "DEPARTMENT"], ["COMPLETA_MELI", "DEPART"]) or "''"

    if not c_sku or not c_cat:
        raise KeyError(f"Columnas requeridas no encontradas en catálogo de {pais}: SKU={c_sku}, CATEGORIA_NIQ={c_cat}")

    # 3. Limpiar catálogo y construir índice único de llaves (Hash Join rápido)
    con.execute(f"""
    CREATE OR REPLACE TABLE maestro_lpc_base AS
    SELECT 
        REGEXP_REPLACE(UPPER(TRIM(COALESCE(TRY_CAST({c_sku} AS VARCHAR), ''))), '[^0-9A-Z]', '', 'g') AS SKU_CLEAN,
        NULLIF(TRIM(REGEXP_REPLACE(COALESCE(TRY_CAST({c_cat} AS VARCHAR), ''), '\\.0$', '')), '') AS CATEGORIA_NIQ,
        NULLIF(TRIM(REGEXP_REPLACE(COALESCE(TRY_CAST({c_pbc} AS VARCHAR), ''), '\\.0$', '')), '') AS PREDICTED_BARCODE,
        NULLIF(TRIM(REGEXP_REPLACE(COALESCE(TRY_CAST({c_nan} AS VARCHAR), ''), '\\.0$', '')), '') AS NANKEY,
        NULLIF(TRIM(TRY_CAST({c_dept} AS VARCHAR)), '') AS DEPARTMENT_DESCRIPTION,
        NULLIF(TRIM(TRY_CAST({c_desc} AS VARCHAR)), '') AS DESC_LPC,
        NULLIF(TRIM(TRY_CAST({c_lpc} AS VARCHAR)), '') AS LPC,
        NULLIF(TRIM(TRY_CAST({c_typ} AS VARCHAR)), '') AS ITEM_TYPE
    FROM raw_lpc_source
    WHERE TRIM(COALESCE(TRY_CAST({c_sku} AS VARCHAR), '')) != '';
    """)

    stats_cat = con.execute("""
        SELECT 
            COUNT(*),
            COUNT(CASE WHEN CATEGORIA_NIQ IS NOT NULL AND UPPER(CATEGORIA_NIQ) NOT IN ('', 'NAN', 'NONE', 'SIN CATEGORIA', 'CATEGORIA_NO_IDENTIFICADA') THEN 1 END)
        FROM maestro_lpc_base;
    """).fetchone()
    print(f"-> Catálogo maestro: {stats_cat[0]:,} filas | Con CATEGORIA_NIQ válida: {stats_cat[1]:,} ({stats_cat[1]/max(stats_cat[0],1)*100:.2f}%)")

    # Deduplicar por llave limpia (quita ceros a la izquierda y prefijos MLx)
    print("-> Construyendo índice hash único de catálogo...")
    con.execute("""
    CREATE OR REPLACE TABLE dic_lpc_unificado AS
    WITH llaves_expandidas AS (
        -- Prioridad 1: SKU sin ceros iniciales ni prefijos MLx (resuelve 13 vs 14 dígitos al instante)
        SELECT 
            LTRIM(REGEXP_REPLACE(SKU_CLEAN, '^0*ML[A-Z]', ''), '0') AS LLAVE,
            1 AS PRIO,
            CATEGORIA_NIQ, PREDICTED_BARCODE, NANKEY, DEPARTMENT_DESCRIPTION, DESC_LPC, LPC, ITEM_TYPE
        FROM maestro_lpc_base
        WHERE LTRIM(REGEXP_REPLACE(SKU_CLEAN, '^0*ML[A-Z]', ''), '0') != ''

        UNION ALL

        -- Prioridad 2: EAN / Barcode sin ceros iniciales
        SELECT 
            LTRIM(REGEXP_REPLACE(PREDICTED_BARCODE, '[^0-9]', '', 'g'), '0') AS LLAVE,
            2 AS PRIO,
            CATEGORIA_NIQ, PREDICTED_BARCODE, NANKEY, DEPARTMENT_DESCRIPTION, DESC_LPC, LPC, ITEM_TYPE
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
        ARG_MIN(ITEM_TYPE, PRIO) AS ITEM_TYPE
    FROM llaves_expandidas
    GROUP BY LLAVE;
    """)

    # Índice secundario rápido solo para NanKey (para los que no empataron por SKU/EAN)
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
        MAX(ITEM_TYPE) AS ITEM_TYPE
    FROM maestro_lpc_base
    WHERE NANKEY IS NOT NULL AND LTRIM(NANKEY, '0') != ''
    GROUP BY KEY_NAN;
    """)

    # Liberar tabla base pesada de RAM antes del cruce
    con.execute("DROP TABLE raw_lpc_source; DROP TABLE maestro_lpc_base;")

    # 4. Pre-agrupar transacciones de Oracle por SKU único
    info_oracle = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{archivo_oracle}')").fetchall()
    cols_oracle_map = {row[0].strip().upper(): row[0].strip() for row in info_oracle}

    def col_oracle(posibles):
        for p in posibles:
            if p.upper() in cols_oracle_map:
                return f'"{cols_oracle_map[p.upper()]}"'
        return None

    r_sku = col_oracle(["UPC", "SKU", "EXTERNAL_CODE", "AC_CREF"]) or f'"{list(cols_oracle_map.values())[0]}"'
    r_vta = col_oracle(["VTS_VALOR", "VENTA", "VENTAS", "VALOR"]) or f'"{list(cols_oracle_map.values())[1]}"'
    r_cad = col_oracle(["ID_CADENA", "CADENA"]) or "'SIN_CADENA'"
    r_nan = col_oracle(["NANKEY", "NAN_KEY", "NAN KEY"]) or "NULL"

    print("-> Pre-agrupando transacciones de Oracle por SKU único en streaming...")
    con.execute(f"""
    CREATE OR REPLACE TABLE oracle_skus_unicos AS
    WITH base_raw AS (
        SELECT 
            REGEXP_REPLACE(UPPER(TRIM(COALESCE(TRY_CAST({r_sku} AS VARCHAR), '0'))), '[^0-9A-Z]', '', 'g') AS SKU_CLEAN,
            NULLIF(TRIM(TRY_CAST({r_cad} AS VARCHAR)), '') AS ID_CADENA,
            NULLIF(TRIM(REGEXP_REPLACE(COALESCE(TRY_CAST({r_nan} AS VARCHAR), ''), '\\.0$', '')), '') AS NANKEY_ORACLE,
            TRY_CAST({r_vta} AS DOUBLE) AS VENTA
        FROM read_parquet('{archivo_oracle}')
        WHERE TRY_CAST({r_vta} AS DOUBLE) > 0
    )
    SELECT 
        CASE WHEN LENGTH(SKU_CLEAN) < 13 THEN LPAD(SKU_CLEAN, 13, '0') ELSE SKU_CLEAN END AS SKU_NORM,
        LTRIM(REGEXP_REPLACE(SKU_CLEAN, '^0*ML[A-Z]', ''), '0') AS LLAVE_BUSQUEDA,
        COALESCE(MAX(ID_CADENA), 'SIN_CADENA') AS ID_CADENA,
        MAX(NANKEY_ORACLE) AS NANKEY_ORACLE,
        LTRIM(MAX(NANKEY_ORACLE), '0') AS KEY_NAN,
        ROUND(SUM(VENTA), 2) AS VTS_VALOR
    FROM base_raw
    GROUP BY 1, 2;
    """)

    archivo_salida = f"base_balanceo_acv{pais}.parquet"
    temp_output = archivo_salida + ".tmp"

    print(f"-> Exportando base consolidada a '{archivo_salida}'...")
    con.execute(f"""
    COPY (
        SELECT 
            raw.ID_CADENA,
            raw.SKU_NORM AS SKU,
            CASE 
                WHEN COALESCE(d1.PREDICTED_BARCODE, d2.PREDICTED_BARCODE) IS NOT NULL 
                     AND TRIM(COALESCE(d1.PREDICTED_BARCODE, d2.PREDICTED_BARCODE)) NOT IN ('', '0', 'SIN EAN', 'NULL', 'NaN')
                    THEN TRIM(COALESCE(d1.PREDICTED_BARCODE, d2.PREDICTED_BARCODE))
                ELSE 'SIN EAN'
            END AS PREDICTED_BARCODE,
            COALESCE(
                d1.DESC_LPC, d2.DESC_LPC,
                'SKU_' || raw.SKU_NORM
            ) AS DESCRIPCION_PRODUCTO,
            COALESCE(
                NULLIF(TRIM(COALESCE(d1.CATEGORIA_NIQ, d2.CATEGORIA_NIQ)), ''),
                'CATEGORIA_NO_IDENTIFICADA'
            ) AS CATEGORIA_NIQ,
            COALESCE(
                NULLIF(TRIM(COALESCE(d1.DEPARTMENT_DESCRIPTION, d2.DEPARTMENT_DESCRIPTION)), ''),
                'SIN CATEGORIA'
            ) AS DEPARTMENT_DESCRIPTION,
            COALESCE(raw.NANKEY_ORACLE, d1.NANKEY, d2.NANKEY) AS NANKEY,
            raw.VTS_VALOR,
            NULLIF(TRIM(COALESCE(d1.LPC, d2.LPC)), '') AS LPC,
            NULLIF(TRIM(COALESCE(d1.ITEM_TYPE, d2.ITEM_TYPE)), '') AS ITEM_TYPE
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
            COUNT(DISTINCT SKU),
            COUNT(CASE WHEN CATEGORIA_NIQ != 'CATEGORIA_NO_IDENTIFICADA' THEN 1 END),
            ROUND(SUM(VTS_VALOR), 2)
        FROM read_parquet('{archivo_salida}');
    """).fetchone()

    con.close()
    print(f"[ÉXITO INTEGRACIÓN] {archivo_salida}: {res[0]:,} SKUs únicos | Con CATEGORIA_NIQ: {res[2]:,} ({res[2]/max(res[0],1)*100:.2f}%) | Venta: ${res[3]:,.2f} ({time.time() - t0:.2f} s)")


def main():
    integrar_acv()


if __name__ == '__main__':
    main()