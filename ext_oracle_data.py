# -*- coding: utf-8 -*-
"""
EXTRACTOR SEMANAL PARTICIONADO (ORACLE -> DUCKDB -> PARQUET)
- Parametrizado para ejecución multi-país vía main.py o individual.
- Modo incremental o última semana meta.
- Exportación exclusiva a formato Parquet (sin CSV).
"""

import os
import glob
import time
import oracledb
import duckdb
import pandas as pd
from config import (
    ORACLE_HOST, ORACLE_PASSWORD, ORACLE_PORT,
    ORACLE_SERVICE, ORACLE_USER, PAISES,
    TOTAL_SEMANAS_META, SOLO_ULTIMA_SEMANA
)

MAPA_PAIS_CONFIG = {
    "ARG": {"esquema": "VLDSYS_AR", "iso2": "AR", "cadena_default": "AR435"},
    "AR":  {"esquema": "VLDSYS_AR", "iso2": "AR", "cadena_default": "AR435"},
    "BRA": {"esquema": "VLDSYS_BR", "iso2": "BR", "cadena_default": "BR959"},
    "BR":  {"esquema": "VLDSYS_BR", "iso2": "BR", "cadena_default": "BR959"},
    "CHI": {"esquema": "VLDSYS_CL", "iso2": "CL", "cadena_default": "CL370"},
    "CHL": {"esquema": "VLDSYS_CL", "iso2": "CL", "cadena_default": "CL370"},
    "CL":  {"esquema": "VLDSYS_CL", "iso2": "CL", "cadena_default": "CL370"},
    "COL": {"esquema": "VLDSYS_CO", "iso2": "CO", "cadena_default": "CO370"},
    "CO":  {"esquema": "VLDSYS_CO", "iso2": "CO", "cadena_default": "CO370"},
    "MEX": {"esquema": "VLDSYS_MX", "iso2": "MX", "cadena_default": "MX419"},
    "MX":  {"esquema": "VLDSYS_MX", "iso2": "MX", "cadena_default": "MX419"},
    "PER": {"esquema": "VLDSYS_PE", "iso2": "PE", "cadena_default": "PE370"},
    "PE":  {"esquema": "VLDSYS_PE", "iso2": "PE", "cadena_default": "PE370"},
    "URY": {"esquema": "VLDSYS_UY", "iso2": "UY", "cadena_default": "UY370"},
    "UY":  {"esquema": "VLDSYS_UY", "iso2": "UY", "cadena_default": "UY370"}
}

CHUNK_SIZE = 20000


def resolver_archivo_insumos():
    candidatos = glob.glob("*INSUMOS*.xlsx") + glob.glob("INSUMOS*.xlsx")
    for f in candidatos:
        if os.path.exists(f):
            return f
    return "INSUMOS.xlsx"


def cargar_insumos(ruta_excel, pais_info):
    if not os.path.exists(ruta_excel):
        raise FileNotFoundError(f"No se localizó el archivo de insumos: '{ruta_excel}'")

    print(f"-> Leyendo insumos desde: {os.path.abspath(ruta_excel)}")
    excel = pd.ExcelFile(ruta_excel)

    sheet_sem = next((s for s in excel.sheet_names if "SEMANA" in s.upper()), excel.sheet_names[0])
    df_sem = pd.read_excel(excel, sheet_name=sheet_sem)
    semanas = df_sem.iloc[:, 0].dropna().astype(str).str.strip().unique().tolist()
    semanas = [s.split('.')[0] for s in semanas if s]

    cadenas = []
    sheet_cad = next((s for s in excel.sheet_names if "CADENA" in s.upper()), None)
    if sheet_cad:
        df_cad = pd.read_excel(excel, sheet_name=sheet_cad)
        col_c = next((c for c in df_cad.columns if "CADENA" in str(c).upper()), df_cad.columns[0])
        cadenas = df_cad[col_c].dropna().astype(str).str.strip().unique().tolist()

    if not cadenas:
        cad_def = pais_info["cadena_default"]
        cadenas = [cad_def]
        print(f"   [AVISO] Usando cadena default: ['{cad_def}']")

    return semanas, cadenas


def extraer_datos_oracle(pais_cod: str = None, solo_ultima_semana: bool = SOLO_ULTIMA_SEMANA):
    t_global = time.time()
    pais_cod = pais_cod.strip().upper() if pais_cod else PAISES[0].strip().upper()
    out_parquet = f"extraccionoracle{pais_cod}.parquet"

    pais_info = MAPA_PAIS_CONFIG.get(pais_cod, {
        "esquema": f"VLDSYS_{pais_cod}",
        "iso2": pais_cod[:2],
        "cadena_default": f"{pais_cod[:2]}370"
    })

    esquema = pais_info["esquema"]
    ruta_insumos = resolver_archivo_insumos()
    semanas, cadenas = cargar_insumos(ruta_insumos, pais_info)
    lista_cadenas_sql = ", ".join(f"'{c}'" for c in cadenas)

    # 1. Completar semanas si faltan
    if len(semanas) < TOTAL_SEMANAS_META:
        faltantes = TOTAL_SEMANAS_META - len(semanas)
        ult_id = int(semanas[-1])
        nuevas = [str(ult_id + i) for i in range(1, faltantes + 1)]
        semanas.extend(nuevas)

    # 1.1 Aislar la última semana si está activo el flag
    if solo_ultima_semana:
        ultima_semana = sorted(semanas, key=lambda x: int(x))[-1]
        semanas = [ultima_semana]
        print(f"-> [MODO SEMANAL] Extrayendo exclusivamente la última semana meta: {ultima_semana}")

    # 2. DuckDB en memoria
    con = duckdb.connect()
    con.execute("PRAGMA threads = 8;")
    con.execute("""
        CREATE OR REPLACE TABLE raw_stream (
            PERIODOS BIGINT,
            UPC VARCHAR,
            NANKEY VARCHAR,
            ID_CADENA VARCHAR,
            VTS_VALOR DOUBLE,
            TRANSACCIONES BIGINT
        );
    """)

    semanas_ya_descargadas = set()
    if not solo_ultima_semana and os.path.exists(out_parquet):
        try:
            res = con.execute(f"SELECT DISTINCT PERIODOS FROM read_parquet('{out_parquet}')").fetchall()
            semanas_ya_descargadas = {str(r[0]) for r in res}
            con.execute(f"""
                INSERT INTO raw_stream
                SELECT PERIODOS, UPC, NANKEY, ID_CADENA, VTS_VALOR, TRANSACCIONES
                FROM read_parquet('{out_parquet}');
            """)
        except Exception as e:
            print(f"   [AVISO] No se pudo leer Parquet previo: {e}")
            semanas_ya_descargadas = set()

    semanas_a_procesar = [s for s in semanas if str(s) not in semanas_ya_descargadas]

    print("=" * 80)
    print(f"EXTRACCIÓN ORACLE RAW DATA: {pais_cod} ({esquema})")
    print(f"Cadenas           : {lista_cadenas_sql}")
    print(f"Semanas a extraer : {len(semanas_a_procesar)}")
    print("=" * 80)

    if not semanas_a_procesar:
        print("\n[OK] Datos ya presentes en Parquet. No se requiere descarga de Oracle.")
    else:
        dsn = f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
        conn = oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn)
        cursor = conn.cursor()
        cursor.arraysize = CHUNK_SIZE
        cursor.prefetchrows = CHUNK_SIZE

        for idx, fds_id in enumerate(semanas_a_procesar, start=1):
            t_sem = time.time()
            query_semana = f"""
                SELECT /*+ parallel(8) */
                    PERIODOS,
                    UPC,
                    NANKEY,
                    ID_CADENA,
                    SUM(VTS_VALOR) AS VTS_VALOR,
                    COUNT(*) AS TRANSACCIONES
                FROM (
                    SELECT 
                        x.NC_PERIODID AS PERIODOS,
                        TRIM(x.AC_CREF) AS UPC,
                        CASE 
                            WHEN x.F_NAN_KEY IS NOT NULL AND x.F_NAN_KEY > 0 THEN TO_CHAR(x.F_NAN_KEY)
                            WHEN x.NC_NAN IS NOT NULL AND x.NC_NAN > 0 THEN TO_CHAR(x.NC_NAN)
                            ELSE NULL 
                        END AS NANKEY,
                        TRIM(x.AC_XCODEGR) AS ID_CADENA,
                        NVL(x.NC_SLOT2, 0) AS VTS_VALOR
                    FROM {esquema}.RAWDATA x
                    WHERE x.AC_XCODEGR IN ({lista_cadenas_sql})
                      AND x.NC_PERIODID = {fds_id}
                      AND NVL(x.NC_SLOT2, 0) > 0
                )
                GROUP BY PERIODOS, UPC, NANKEY, ID_CADENA
            """

            try:
                cursor.execute(query_semana)
                bloque = cursor.fetchall()
                if bloque:
                    con.executemany("INSERT INTO raw_stream VALUES (?, ?, ?, ?, ?, ?)", bloque)
                print(f"   -> Semana {fds_id} OK | {len(bloque):,} registros en {time.time() - t_sem:.2f} s")
            except Exception as e:
                print(f"   -> [ERROR] en semana {fds_id}: {e}")

        cursor.close()
        conn.close()

    total_filas = con.execute("SELECT COUNT(*) FROM raw_stream").fetchone()[0]
    if total_filas == 0:
        print(f"\n[ALERTA] 0 registros extraídos para {pais_cod}.")
        con.close()
        return False

    con.execute(f"""
        CREATE OR REPLACE TABLE extracion_final AS
        SELECT 
            '{pais_cod}' AS PAIS,
            LPAD(REGEXP_REPLACE(COALESCE(UPC, '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0') AS UPC,
            PERIODOS,
            NULLIF(TRIM(NANKEY), '') AS NANKEY,
            TRIM(ID_CADENA) AS ID_CADENA,
            ROUND(SUM(VTS_VALOR), 2) AS VTS_VALOR,
            SUM(TRANSACCIONES) AS TRANSACCIONES
        FROM raw_stream
        GROUP BY UPC, PERIODOS, NANKEY, ID_CADENA;
    """)

    con.execute(f"COPY extracion_final TO '{out_parquet}' (FORMAT PARQUET, COMPRESSION ZSTD);")

    tot_vts = con.execute("SELECT SUM(VTS_VALOR) FROM extracion_final").fetchone()[0]
    print(f"[ÉXITO EXTRACCIÓN] {pais_cod}: {total_filas:,} filas guardadas en '{out_parquet}' (${tot_vts:,.2f}) en {time.time() - t_global:.2f} s")
    con.close()
    return True


def main():
    extraer_datos_oracle()


if __name__ == "__main__":
    main()