# -*- coding: utf-8 -*-
"""
INTEGRADOR ACV: ORACLE PARQUET + LPC_MELI_7_PAISES.xlsx / CSVs dedicados
- Usa directamente las variables de config.py.
- Mapea las columnas reales de extraccionoracle{PAIS}.parquet (UPC, VTS_VALOR, ID_CADENA, NANKEY).
- Detecta dinámicamente columnas heterogéneas entre países (incluyendo Brasil):
    * SKU: 'SKU- Internal Code' o 'External Code'
    * Descripción: Prioriza 'Descripcion_MELI' / 'Best External Description' evitando 'Processing Group Description'
    * LPC: 'LPC- From OGRDs loads' o 'LPC'
    * Item Type: 'Item_Type' o 'Item Type'
    * Barcode: 'EAN- From Meli' o 'Predicted Barcode'
- Extrae columnas pasivas opcionales si existen ('LPC Sugerida_y_Normalizada', 'LPC_FINAL_SUGERIDA', 'STATUS_RECUPERADO').
- Genera base_balanceo_acv{PAIS}.parquet completo y listo para duckdb_engine.py.
"""

import os
import time
import duckdb
import pandas as pd

from config import (
    PAISES,
    FILE_INPUT_PARQUET,
    FILE_LPC_REF,
    MAPA_ISO
)


def main():
    t0 = time.time()
    pais = PAISES[0].upper()
    iso2 = MAPA_ISO.get(pais, pais[:2])

    print("=" * 80)
    print(f"INTEGRACIÓN ACV CON LPC MAESTRO ({pais})")
    print("=" * 80)

    # 1. Localizar archivo de Oracle de la corrida
    archivo_oracle_pais = f"extraccionoracle{pais}.parquet"
    if os.path.exists(archivo_oracle_pais):
        ruta_oracle = archivo_oracle_pais
    elif os.path.exists("extraccionoracle.parquet"):
        ruta_oracle = "extraccionoracle.parquet"
    else:
        raise FileNotFoundError(f"No se encontró '{archivo_oracle_pais}' ni 'extraccionoracle.parquet'.")

    print(f"-> Base Oracle detectada: {ruta_oracle}")

    # 2. Cargar insumo de LPC (Prioriza CSV dedicado del país si existe; si no, Excel multi-país)
    ar_ref_csv = f"LPC_MELI_{pais}.csv"
    if os.path.exists(ar_ref_csv):
        print(f"-> Archivo LPC Referencia (CSV dedicado): {ar_ref_csv}")
        df_lpc_raw = pd.read_csv(ar_ref_csv, dtype=str)
    elif os.path.exists("LPC_MELI_COL.CSV") and pais == "COL":
        print("-> Archivo LPC Referencia (CSV dedicado): LPC_MELI_COL.CSV")
        df_lpc_raw = pd.read_csv("LPC_MELI_COL.CSV", dtype=str)
    elif os.path.exists(FILE_LPC_REF):
        print(f"-> Archivo LPC Referencia (Excel multi-país): {FILE_LPC_REF}")
        xl = pd.ExcelFile(FILE_LPC_REF)
        hoja_objetivo = next(
            (h for h in xl.sheet_names if h.strip().upper() in [pais, iso2]),
            xl.sheet_names[0]
        )
        print(f"-> Leyendo hoja del catálogo: '{hoja_objetivo}'...")
        df_lpc_raw = pd.read_excel(xl, sheet_name=hoja_objetivo, dtype=str)
    else:
        raise FileNotFoundError(f"No se encontró '{ar_ref_csv}' ni '{FILE_LPC_REF}'.")

    cols_lpc_up = {str(c).strip().upper(): c for c in df_lpc_raw.columns}

    def find_col(exact_list, partial_list=None):
        for p in exact_list:
            if p.upper() in cols_lpc_up:
                return cols_lpc_up[p.upper()]
        if partial_list:
            for k, real in cols_lpc_up.items():
                for p in partial_list:
                    if p.upper() in k:
                        return real
        return None

    # Mapeo robusto: soporta tanto formato estándar como formato Brasil
    c_sku = find_col(
        ["SKU- INTERNAL CODE", "SKU - INTERNAL CODE", "EXTERNAL CODE", "EXTERNAL_CODE", "EXTERNALCODE", "SKU", "ITEM_CODE", "ITEM CODE"],
        ["SKU", "EXTERNAL"]
    )

    # Priorizar la descripción del producto real sobre la descripción del grupo de procesamiento
    c_desc = find_col(
        ["DESCRIPCION_MELI", "DESCRIPCION PRODUCTO", "DESCRIPCION_PRODUCTO", "BEST EXTERNAL DESCRIPTION", "DESCRIPTION", "DESCRIPCION", "NIELSEN ITEM DESCRIP"],
        ["DESCRIPCION_MELI", "DESCRIPCION PRODUCTO", "BEST EXTERNAL", "ITEM DESCRIP"]
    ) or next((cols_lpc_up[k] for k in cols_lpc_up if "DESC" in k and "GROUP" not in k and "SUPPLIER" not in k and "DEPT" not in k), None)

    c_lpc = find_col(
        ["LPC- FROM OGRDS LOADS", "LPC - FROM OGRDS LOADS", "LPC", "CODIGO LPC", "LPC_DESC", "CATEGORIA LPC"],
        ["LPC"]
    )

    c_typ = find_col(
        ["ITEM_TYPE", "ITEM TYPE", "ITEMTYPE", "TYPE", "TIPO"],
        ["ITEM_TYPE", "ITEM TYPE"]
    )

    c_cat = find_col(
        ["CATEGORIA_NIQ", "CATEGORIA NIQ", "NIQ_CATEGORY", "CATEGORY_NIQ"],
        ["CATEGORIA_NIQ", "CAT_NIQ", "CATEGORIA", "CATEGORY"]
    )

    c_pbc = find_col(
        ["EAN- FROM MELI", "EAN - FROM MELI", "PREDICTED BARCODE", "PREDICTED_BARCODE", "BARCODE", "EAN"],
        ["BARCODE", "EAN"]
    )

    c_nan = find_col(
        ["NANKEY", "NAN KEY", "NAN_KEY", "ITEM KEY"],
        ["NAN"]
    )

    c_dept = find_col(
        ["CATEGORIA_COMPLETA_MELI", "CATEGORIA COMPLETA MELI", "DEPARTMENT DESCRIPTION", "DEPARTMENT_DESCRIPTION", "MELI COMMERCIAL DEPARTMENTS", "DEPARTMENT", "DEPARTAMENTO"],
        ["COMPLETA_MELI", "DEPART"]
    )

    # Columnas pasivas opcionales
    c_lsug = find_col(
        ["LPC SUGERIDA_Y_NORMALIZADA", "LPC_SUGERIDA_Y_NORMALIZADA", "LPC_ARMONIZADA", "LPC ARMONIZADA"]
    )

    c_lili = find_col(
        ["LPC_FINAL_SUGERIDA", "LPC FINAL SUGERIDA", "LPC_FINAL_PROPUESTA", "LPC FINAL PROPUESTA"]
    )

    c_strec = find_col(
        ["STATUS_RECUPERADO", "STATUS RECUPERADO", "ESTATUS_RECUPERADO", "ESTATUS RECUPERADO"]
    )

    if not c_sku or not c_cat:
        raise KeyError(f"En el catálogo faltan columnas obligatorias: SKU={c_sku}, CATEGORIA_NIQ={c_cat}")

    print(f"   * SKU Catálogo       : {c_sku}")
    print(f"   * Descripción        : {c_desc}")
    print(f"   * LPC literal        : {c_lpc}")
    print(f"   * Item Type          : {c_typ}")
    print(f"   * CATEGORIA_NIQ      : {c_cat}")
    print(f"   * Predicted Barcode  : {c_pbc}")
    print(f"   * Nan Key            : {c_nan}")
    print(f"   * Depto MELI         : {c_dept}")

    df_lpc_clean = pd.DataFrame({
        "SKU_RAW": df_lpc_raw[c_sku].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip() if c_sku else "",
        "CATEGORIA_NIQ": df_lpc_raw[c_cat].fillna("").astype(str).str.strip() if c_cat else "",
        "PREDICTED_BARCODE": df_lpc_raw[c_pbc].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip() if c_pbc else "",
        "NANKEY": df_lpc_raw[c_nan].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip() if c_nan else "",
        "DEPARTMENT_DESCRIPTION": df_lpc_raw[c_dept].fillna("").astype(str).str.strip() if c_dept else "",
        "DESC_LPC": df_lpc_raw[c_desc].fillna("").astype(str).str.strip() if c_desc else "",
        "LPC": df_lpc_raw[c_lpc].fillna("").astype(str).str.strip() if c_lpc else "",
        "ITEM_TYPE": df_lpc_raw[c_typ].fillna("").astype(str).str.strip() if c_typ else "",
        "LPC_SUGERIDA_Y_NORMALIZADA": df_lpc_raw[c_lsug].fillna("").astype(str).str.strip() if c_lsug else "",
        "LPC_FINAL_SUGERIDA": df_lpc_raw[c_lili].fillna("").astype(str).str.strip() if c_lili else "",
        "STATUS_RECUPERADO": df_lpc_raw[c_strec].fillna("").astype(str).str.strip() if c_strec else ""
    })
    df_lpc_clean = df_lpc_clean[df_lpc_clean["SKU_RAW"] != ""].copy()

    # 3. Inspeccionar columnas reales en extraccionoracle{pais}.parquet
    con = duckdb.connect()
    con.execute("PRAGMA threads = 8; PRAGMA memory_limit = '14GB';")
    con.register("df_lpc_t", df_lpc_clean)

    info_oracle = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ruta_oracle}')").fetchall()
    cols_oracle_map = {row[0].strip().upper(): row[0].strip() for row in info_oracle}
    print(f"-> Columnas detectadas en {ruta_oracle}: {list(cols_oracle_map.values())}")

    def col_oracle(posibles):
        for p in posibles:
            if p.upper() in cols_oracle_map:
                return f'"{cols_oracle_map[p.upper()]}"'
        for up_key, real_name in cols_oracle_map.items():
            for p in posibles:
                if p.upper() in up_key:
                    return f'"{real_name}"'
        return None

    r_sku = col_oracle(["UPC", "SKU", "EXTERNAL_CODE", "AC_CREF", "ID_ITEM", "ITEM_CODE"]) or f'"{list(cols_oracle_map.values())[0]}"'
    r_vta = col_oracle(["VTS_VALOR", "VENTA", "VENTAS", "VALOR", "SALES", "TOTAL_VENTA"]) or f'"{list(cols_oracle_map.values())[1]}"'
    r_cad = col_oracle(["ID_CADENA", "CADENA", "RETAILER", "STORE"]) or "'SIN_CADENA'"
    r_nan = col_oracle(["NANKEY", "NAN_KEY", "NAN KEY", "ITEM_KEY"]) or "NULL"

    desc_col = next((cols_oracle_map[c] for c in ["DESCRIPCION_PRODUCTO", "DESCRIPCION", "DESCRIPTION", "ITEM_DESC"] if c in cols_oracle_map), None)
    expr_desc_oracle = f"NULLIF(TRIM(TRY_CAST(raw.\"{desc_col}\" AS VARCHAR)), '')" if desc_col else "NULL"

    print(f"   * SKU Oracle         : {r_sku}")
    print(f"   * Ventas Oracle      : {r_vta}")
    print(f"   * Cadena Oracle      : {r_cad}")
    print(f"   * NanKey Oracle      : {r_nan}")
    print(f"   * Descripción Oracle : {'Columna ' + desc_col if desc_col else 'Desde Catálogo LPC'}")

    # 4. Deduplicación de catálogo LPC
    con.execute("""
    CREATE OR REPLACE TABLE maestro_lpc_dedup AS
    SELECT 
        LPAD(REGEXP_REPLACE(SKU_RAW, '[^0-9A-Za-z]', '', 'g'), 13, '0') AS SKU_NORM,
        MAX(NULLIF(CATEGORIA_NIQ, '')) AS CATEGORIA_NIQ,
        MAX(NULLIF(PREDICTED_BARCODE, '')) AS PREDICTED_BARCODE,
        MAX(NULLIF(NANKEY, '')) AS NANKEY,
        MAX(NULLIF(DEPARTMENT_DESCRIPTION, '')) AS DEPARTMENT_DESCRIPTION,
        MAX(NULLIF(DESC_LPC, '')) AS DESC_LPC,
        MAX(NULLIF(LPC, '')) AS LPC,
        MAX(NULLIF(ITEM_TYPE, '')) AS ITEM_TYPE,
        MAX(NULLIF(LPC_SUGERIDA_Y_NORMALIZADA, '')) AS LPC_SUGERIDA_Y_NORMALIZADA,
        MAX(NULLIF(LPC_FINAL_SUGERIDA, '')) AS LPC_FINAL_SUGERIDA,
        MAX(NULLIF(STATUS_RECUPERADO, '')) AS STATUS_RECUPERADO
    FROM df_lpc_t
    GROUP BY 1;
    """)

    archivo_salida = FILE_INPUT_PARQUET if pais in FILE_INPUT_PARQUET else f"base_balanceo_acv{pais}.parquet"
    temp_output = archivo_salida + ".tmp" if os.path.abspath(ruta_oracle) == os.path.abspath(archivo_salida) else archivo_salida

    print(f"\n-> Generando {archivo_salida}...")
    con.execute(f"""
    COPY (
        SELECT 
            COALESCE(TRIM(TRY_CAST(raw.{r_cad} AS VARCHAR)), 'SIN_CADENA') AS ID_CADENA,
            LPAD(REGEXP_REPLACE(COALESCE(raw.{r_sku}, '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0') AS SKU,
            CASE 
                WHEN lpc.PREDICTED_BARCODE IS NOT NULL AND TRIM(lpc.PREDICTED_BARCODE) NOT IN ('', '0', 'SIN EAN', 'NULL', 'NaN')
                    THEN TRIM(lpc.PREDICTED_BARCODE)
                ELSE 'SIN EAN'
            END AS PREDICTED_BARCODE,
            COALESCE(
                {expr_desc_oracle},
                lpc.DESC_LPC,
                'SKU_' || LPAD(REGEXP_REPLACE(COALESCE(raw.{r_sku}, '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0')
            ) AS DESCRIPCION_PRODUCTO,
            COALESCE(NULLIF(TRIM(lpc.CATEGORIA_NIQ), ''), 'CATEGORIA_NO_IDENTIFICADA') AS CATEGORIA_NIQ,
            COALESCE(NULLIF(TRIM(lpc.DEPARTMENT_DESCRIPTION), ''), 'SIN CATEGORIA') AS DEPARTMENT_DESCRIPTION,
            COALESCE(NULLIF(TRIM(TRY_CAST(raw.{r_nan} AS VARCHAR)), ''), lpc.NANKEY) AS NANKEY,
            TRY_CAST(raw.{r_vta} AS DOUBLE) AS VTS_VALOR,
            NULLIF(TRIM(lpc.LPC), '') AS LPC,
            NULLIF(TRIM(lpc.ITEM_TYPE), '') AS ITEM_TYPE,
            COALESCE(lpc.LPC_SUGERIDA_Y_NORMALIZADA, '') AS LPC_SUGERIDA_Y_NORMALIZADA,
            COALESCE(lpc.LPC_FINAL_SUGERIDA, '') AS LPC_FINAL_SUGERIDA,
            COALESCE(lpc.STATUS_RECUPERADO, '') AS STATUS_RECUPERADO
        FROM read_parquet('{ruta_oracle}') raw
        LEFT JOIN maestro_lpc_dedup lpc
            ON LPAD(REGEXP_REPLACE(COALESCE(raw.{r_sku}, '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0') = lpc.SKU_NORM
        WHERE TRY_CAST(raw.{r_vta} AS DOUBLE) > 0
    ) TO '{temp_output}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)

    if temp_output != archivo_salida:
        if os.path.exists(archivo_salida):
            os.remove(archivo_salida)
        os.rename(temp_output, archivo_salida)

    res = con.execute(f"""
        SELECT 
            COUNT(*) AS total_filas,
            COUNT(DISTINCT SKU) AS skus_unicos,
            COUNT(DISTINCT CATEGORIA_NIQ) AS cats_unicas,
            COUNT(CASE WHEN CATEGORIA_NIQ != 'CATEGORIA_NO_IDENTIFICADA' THEN 1 END) AS skus_con_cat,
            COUNT(CASE WHEN PREDICTED_BARCODE != 'SIN EAN' THEN 1 END) AS skus_con_pbc,
            COUNT(CASE WHEN LPC IS NOT NULL AND LPC != '' THEN 1 END) AS skus_con_lpc,
            ROUND(SUM(VTS_VALOR), 2) AS venta_total
        FROM read_parquet('{archivo_salida}');
    """).fetchone()

    con.close()

    print("\n" + "=" * 80)
    print(f"[COMPLETO] Generado: {archivo_salida} ({time.time() - t0:.2f} s)")
    print(f"   * Transacciones            : {res[0]:,}")
    print(f"   * SKUs únicos              : {res[1]:,}")
    print(f"   * Categorías NIQ únicas    : {res[2]:,}")
    print(f"   * Con Categoría NIQ válida : {res[3]:,} ({res[3]/res[0]*100:.2f}%)")
    print(f"   * Con Barcode Real         : {res[4]:,} ({res[4]/res[0]*100:.2f}%)")
    print(f"   * Con LPC Identificado     : {res[5]:,} ({res[5]/res[0]*100:.2f}%)")
    print(f"   * Venta Total              : ${res[6]:,.2f}")
    print("=" * 80)


if __name__ == '__main__':
    main()