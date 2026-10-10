# -*- coding: utf-8 -*-
"""
INTEGRADOR ACV: ORACLE PARQUET + LPC_MELI_7_PAISES.xlsx
- Usa directamente las variables de config.py.
- Mapea las columnas reales de extraccionoracle{PAIS}.parquet (UPC, VTS_VALOR, ID_CADENA, NANKEY).
- Obtiene la descripción y CATEGORIA_NIQ directamente del Excel de LPC maestro.
- Genera FILE_INPUT_PARQUET listo para duckdb_engine.py.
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
    print(f"-> Archivo LPC Referencia: {FILE_LPC_REF}")

    # 2. Cargar hoja del país en FILE_LPC_REF
    if pais in {"BRA", "MEX", "ARG", "COL"}:
        ar_ref = f"LPC_MELI_{pais}.csv"
        if os.path.exists(ar_ref):
            df_lpc_raw = pd.read_csv(ar_ref, dtype=str)
            print(f"-> Archivo LPC Referencia: {ar_ref}")
        else:
            raise FileNotFoundError(f"No se encontró '{ar_ref}'")
    else:
        xl = pd.ExcelFile(FILE_LPC_REF)
        hoja_objetivo = next(
            (h for h in xl.sheet_names if h.strip().upper() in [pais, iso2]),
            xl.sheet_names[0]
        )
        print(f"-> Archivo LPC Referencia: {FILE_LPC_REF}")
        print(f"-> Leyendo hoja del catálogo: '{hoja_objetivo}'...")
        df_lpc_raw = pd.read_excel(xl, sheet_name=hoja_objetivo, dtype=str)

    cols_lpc_up = {str(c).strip().upper(): c for c in df_lpc_raw.columns}

    def col_lpc(posibles):
        for p in posibles:
            if p.upper() in cols_lpc_up:
                return cols_lpc_up[p.upper()]
        return None

    c_sku  = col_lpc(["EXTERNAL CODE", "EXTERNAL_CODE", "EXTERNALCODE", "SKU", "ITEM_CODE"])
    c_cat  = col_lpc(["CATEGORIA_NIQ", "CATEGORIA NIQ", "NIQ_CATEGORY"])
    c_pbc  = col_lpc(["PREDICTED BARCODE", "PREDICTED_BARCODE", "BARCODE", "EAN"])
    c_nan  = col_lpc(["NAN KEY", "NAN_KEY", "NANKEY", "ITEM KEY"])
    c_dept = col_lpc(["DEPARTMENT DESCRIPTION", "DEPARTMENT_DESCRIPTION", "DEPARTMENT", "DEPARTAMENTO"])
    c_desc = col_lpc(["BEST EXTERNAL DESCRIPTION", "DESCRIPTION", "DESCRIPCION", "NIELSEN ITEM DESCRIP"])

    if not c_sku or not c_cat:
        raise KeyError(f"En '{hoja_objetivo}' faltan columnas clave en el Excel: SKU={c_sku}, CATEGORIA_NIQ={c_cat}")

    print(f"   * SKU Catálogo       : {c_sku}")
    print(f"   * CATEGORIA_NIQ      : {c_cat}")
    print(f"   * Predicted Barcode  : {c_pbc}")
    print(f"   * Nan Key            : {c_nan}")

    df_lpc_clean = pd.DataFrame({
        "SKU_RAW": df_lpc_raw[c_sku].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip(),
        "CATEGORIA_NIQ": df_lpc_raw[c_cat].fillna("").astype(str).str.strip(),
        "PREDICTED_BARCODE": df_lpc_raw[c_pbc].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip() if c_pbc else "",
        "NANKEY": df_lpc_raw[c_nan].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip() if c_nan else "",
        "DEPARTMENT_DESCRIPTION": df_lpc_raw[c_dept].fillna("").astype(str).str.strip() if c_dept else "",
        "DESC_LPC": df_lpc_raw[c_desc].fillna("").astype(str).str.strip() if c_desc else ""
    })
    df_lpc_clean = df_lpc_clean[df_lpc_clean["SKU_RAW"] != ""].copy()

    # 3. Inspeccionar columnas reales en extraccionoracle{pais}.parquet
    con = duckdb.connect()
    con.execute("PRAGMA threads = 8; PRAGMA memory_limit = '14GB';")
    con.register("df_lpc_t", df_lpc_clean)

    info_oracle = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ruta_oracle}')").fetchall()
    cols_oracle_map = {row[0].strip().upper(): row[0].strip() for row in info_oracle}
    print(f"-> Columnas detectadas en {ruta_oracle}: {list(cols_oracle_map.values())}")

    # Mapeo exacto de las columnas de Oracle
    r_sku = f'"{cols_oracle_map["UPC"]}"' if "UPC" in cols_oracle_map else f'"{cols_oracle_map["SKU"]}"'
    r_vta = f'"{cols_oracle_map["VTS_VALOR"]}"' if "VTS_VALOR" in cols_oracle_map else f'"{cols_oracle_map["VENTA"]}"'
    r_cad = f'"{cols_oracle_map["ID_CADENA"]}"' if "ID_CADENA" in cols_oracle_map else "'SIN_CADENA'"
    r_nan = f'"{cols_oracle_map["NANKEY"]}"' if "NANKEY" in cols_oracle_map else "NULL"

    # Detección de descripción (si no viene en Oracle, queda como NULL sin prefijar 'raw.')
    desc_col = next((cols_oracle_map[c] for c in ["DESCRIPCION_PRODUCTO", "DESCRIPCION", "DESCRIPTION", "ITEM_DESC"] if c in cols_oracle_map), None)
    expr_desc_oracle = f"NULLIF(TRIM(TRY_CAST(raw.\"{desc_col}\" AS VARCHAR)), '')" if desc_col else "NULL"

    print(f"   * SKU Oracle         : {r_sku}")
    print(f"   * Ventas Oracle      : {r_vta}")
    print(f"   * Cadena Oracle      : {r_cad}")
    print(f"   * NanKey Oracle      : {r_nan}")
    print(f"   * Descripción Oracle : {'Columna ' + desc_col if desc_col else 'Desde Catálogo LPC'}")

    # 4. Tabla deduplicada de catálogo LPC
    con.execute("""
    CREATE OR REPLACE TABLE maestro_lpc_dedup AS
    SELECT 
        LPAD(REGEXP_REPLACE(SKU_RAW, '[^0-9A-Za-z]', '', 'g'), 13, '0') AS SKU_NORM,
        MAX(NULLIF(CATEGORIA_NIQ, '')) AS CATEGORIA_NIQ,
        MAX(NULLIF(PREDICTED_BARCODE, '')) AS PREDICTED_BARCODE,
        MAX(NULLIF(NANKEY, '')) AS NANKEY,
        MAX(NULLIF(DEPARTMENT_DESCRIPTION, '')) AS DEPARTMENT_DESCRIPTION,
        MAX(NULLIF(DESC_LPC, '')) AS DESC_LPC
    FROM df_lpc_t
    GROUP BY 1;
    """)

    temp_output = FILE_INPUT_PARQUET + ".tmp" if os.path.abspath(ruta_oracle) == os.path.abspath(FILE_INPUT_PARQUET) else FILE_INPUT_PARQUET

    print(f"\n-> Generando {FILE_INPUT_PARQUET}...")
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
            TRY_CAST(raw.{r_vta} AS DOUBLE) AS VTS_VALOR
        FROM read_parquet('{ruta_oracle}') raw
        LEFT JOIN maestro_lpc_dedup lpc
            ON LPAD(REGEXP_REPLACE(COALESCE(raw.{r_sku}, '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0') = lpc.SKU_NORM
        WHERE TRY_CAST(raw.{r_vta} AS DOUBLE) > 0
    ) TO '{temp_output}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)

    if temp_output != FILE_INPUT_PARQUET:
        if os.path.exists(FILE_INPUT_PARQUET):
            os.remove(FILE_INPUT_PARQUET)
        os.rename(temp_output, FILE_INPUT_PARQUET)

    res = con.execute(f"""
        SELECT 
            COUNT(*) AS total_filas,
            COUNT(DISTINCT SKU) AS skus_unicos,
            COUNT(DISTINCT CATEGORIA_NIQ) AS cats_unicas,
            COUNT(CASE WHEN CATEGORIA_NIQ != 'CATEGORIA_NO_IDENTIFICADA' THEN 1 END) AS skus_con_cat,
            COUNT(CASE WHEN PREDICTED_BARCODE != 'SIN EAN' THEN 1 END) AS skus_con_pbc,
            ROUND(SUM(VTS_VALOR), 2) AS venta_total
        FROM read_parquet('{FILE_INPUT_PARQUET}');
    """).fetchone()

    con.close()

    print("\n" + "=" * 80)
    print(f"[COMPLETO] Generado: {FILE_INPUT_PARQUET} ({time.time() - t0:.2f} s)")
    print(f"   * Transacciones            : {res[0]:,}")
    print(f"   * SKUs únicos              : {res[1]:,}")
    print(f"   * Categorías NIQ únicas    : {res[2]:,}")
    print(f"   * Con Categoría NIQ válida : {res[3]:,} ({res[3]/res[0]*100:.2f}%)")
    print(f"   * Con Barcode Real         : {res[4]:,} ({res[4]/res[0]*100:.2f}%)")
    print(f"   * Venta Total              : ${res[5]:,.2f}")
    print("=" * 80)


if __name__ == '__main__':
    main()