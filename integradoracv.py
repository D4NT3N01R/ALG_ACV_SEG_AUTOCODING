# -*- coding: utf-8 -*-
"""
INTEGRADOR ACV: CRUCE ORACLE PARQUET + CATÁLOGO MAESTRO LPC
- Genera base_balanceo_acv{PAIS}.parquet exclusivamente (sin CSVs).
- Parametrizado por país para ejecución modular en bucle.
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

    # 1. Localizar extracción de Oracle del país correspondiente
    archivo_oracle = f"extraccionoracle{pais}.parquet"
    if not os.path.exists(archivo_oracle):
        if os.path.exists("extraccionoracle.parquet"):
            archivo_oracle = "extraccionoracle.parquet"
        else:
            raise FileNotFoundError(f"No se encontró '{archivo_oracle}' para {pais}.")

    print(f"-> Base Oracle detectada: {archivo_oracle}")

    # 2. Cargar insumo de catálogo LPC
    ar_ref_csv = f"LPC_MELI_{pais}.csv"
    if os.path.exists(ar_ref_csv):
        print(f"-> Catálogo LPC (CSV dedicado): {ar_ref_csv}")
        df_lpc_raw = pd.read_csv(ar_ref_csv, dtype=str)
    elif os.path.exists(FILE_LPC_REF):
        print(f"-> Catálogo LPC (Excel maestro): {FILE_LPC_REF}")
        xl = pd.ExcelFile(FILE_LPC_REF)
        hoja_objetivo = next(
            (h for h in xl.sheet_names if h.strip().upper() in [pais, iso2]),
            xl.sheet_names[0]
        )
        print(f"-> Leyendo hoja del catálogo: '{hoja_objetivo}'...")
        df_lpc_raw = pd.read_excel(xl, sheet_name=hoja_objetivo, dtype=str)
    else:
        raise FileNotFoundError(f"No se encontró catálogo LPC para {pais}.")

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

    c_sku = find_col(
        ["SKU- INTERNAL CODE", "SKU - INTERNAL CODE", "EXTERNAL CODE", "EXTERNAL_CODE", "SKU", "ITEM_CODE", "ITEM CODE"],
        ["SKU", "EXTERNAL"]
    )
    c_desc = find_col(
        ["DESCRIPCION_MELI", "DESCRIPCION PRODUCTO", "DESCRIPCION_PRODUCTO", "BEST EXTERNAL DESCRIPTION", "DESCRIPTION", "DESCRIPCION"],
        ["DESCRIPCION_MELI", "DESCRIPCION PRODUCTO", "BEST EXTERNAL"]
    ) or next((cols_lpc_up[k] for k in cols_lpc_up if "DESC" in k and "GROUP" not in k and "DEPT" not in k), None)
    c_lpc = find_col(["LPC- FROM OGRDS LOADS", "LPC - FROM OGRDS LOADS", "LPC", "CODIGO LPC", "LPC_DESC"], ["LPC"])
    c_typ = find_col(["ITEM_TYPE", "ITEM TYPE", "ITEMTYPE", "TYPE", "TIPO"], ["ITEM_TYPE", "ITEM TYPE"])
    c_cat = find_col(["CATEGORIA_NIQ", "CATEGORIA NIQ", "NIQ_CATEGORY"], ["CATEGORIA_NIQ", "CAT_NIQ", "CATEGORIA"])
    c_pbc = find_col(["EAN- FROM MELI", "EAN - FROM MELI", "PREDICTED BARCODE", "PREDICTED_BARCODE", "BARCODE", "EAN"], ["BARCODE", "EAN"])
    c_nan = find_col(["NANKEY", "NAN KEY", "NAN_KEY", "ITEM KEY"], ["NAN"])
    c_dept = find_col(["CATEGORIA_COMPLETA_MELI", "DEPARTMENT DESCRIPTION", "DEPARTMENT_DESCRIPTION", "DEPARTMENT"], ["COMPLETA_MELI", "DEPART"])

    if not c_sku or not c_cat:
        raise KeyError(f"Columnas requeridas no encontradas en catálogo de {pais}: SKU={c_sku}, CATEGORIA_NIQ={c_cat}")

    df_lpc_clean = pd.DataFrame({
        "SKU_RAW": df_lpc_raw[c_sku].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip(),
        "CATEGORIA_NIQ": df_lpc_raw[c_cat].fillna("").astype(str).str.strip(),
        "PREDICTED_BARCODE": df_lpc_raw[c_pbc].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip() if c_pbc else "",
        "NANKEY": df_lpc_raw[c_nan].fillna("").astype(str).str.replace(r'\.0$', '', regex=True).str.strip() if c_nan else "",
        "DEPARTMENT_DESCRIPTION": df_lpc_raw[c_dept].fillna("").astype(str).str.strip() if c_dept else "",
        "DESC_LPC": df_lpc_raw[c_desc].fillna("").astype(str).str.strip() if c_desc else "",
        "LPC": df_lpc_raw[c_lpc].fillna("").astype(str).str.strip() if c_lpc else "",
        "ITEM_TYPE": df_lpc_raw[c_typ].fillna("").astype(str).str.strip() if c_typ else ""
    })
    df_lpc_clean = df_lpc_clean[df_lpc_clean["SKU_RAW"] != ""].copy()

    # 3. DuckDB para el cruce
    con = duckdb.connect()
    con.execute("PRAGMA threads = 8; PRAGMA memory_limit = '14GB';")
    con.register("df_lpc_t", df_lpc_clean)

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
        MAX(NULLIF(ITEM_TYPE, '')) AS ITEM_TYPE
    FROM df_lpc_t
    GROUP BY 1;
    """)

    archivo_salida = f"base_balanceo_acv{pais}.parquet"
    temp_output = archivo_salida + ".tmp"

    print(f"-> Generando Parquet: {archivo_salida}...")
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
                lpc.DESC_LPC,
                'SKU_' || LPAD(REGEXP_REPLACE(COALESCE(raw.{r_sku}, '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0')
            ) AS DESCRIPCION_PRODUCTO,
            COALESCE(NULLIF(TRIM(lpc.CATEGORIA_NIQ), ''), 'CATEGORIA_NO_IDENTIFICADA') AS CATEGORIA_NIQ,
            COALESCE(NULLIF(TRIM(lpc.DEPARTMENT_DESCRIPTION), ''), 'SIN CATEGORIA') AS DEPARTMENT_DESCRIPTION,
            COALESCE(NULLIF(TRIM(TRY_CAST(raw.{r_nan} AS VARCHAR)), ''), lpc.NANKEY) AS NANKEY,
            TRY_CAST(raw.{r_vta} AS DOUBLE) AS VTS_VALOR,
            NULLIF(TRIM(lpc.LPC), '') AS LPC,
            NULLIF(TRIM(lpc.ITEM_TYPE), '') AS ITEM_TYPE
        FROM read_parquet('{archivo_oracle}') raw
        LEFT JOIN maestro_lpc_dedup lpc
            ON LPAD(REGEXP_REPLACE(COALESCE(raw.{r_sku}, '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0') = lpc.SKU_NORM
        WHERE TRY_CAST(raw.{r_vta} AS DOUBLE) > 0
    ) TO '{temp_output}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)

    if os.path.exists(archivo_salida):
        os.remove(archivo_salida)
    os.rename(temp_output, archivo_salida)

    res = con.execute(f"""
        SELECT COUNT(*), COUNT(DISTINCT SKU), ROUND(SUM(VTS_VALOR), 2)
        FROM read_parquet('{archivo_salida}');
    """).fetchone()

    con.close()
    print(f"[ÉXITO INTEGRACIÓN] {archivo_salida}: {res[0]:,} transacciones | {res[1]:,} SKUs | Venta: ${res[2]:,.2f} ({time.time() - t0:.2f} s)")


def main():
    integrar_acv()


if __name__ == '__main__':
    main()