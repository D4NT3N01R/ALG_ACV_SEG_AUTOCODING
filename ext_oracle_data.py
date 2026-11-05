# -*- coding: utf-8 -*-
"""
EXTRACTOR SEMANAL PARTICIONADO (ORACLE -> DUCKDB -> PARQUET)
- Fallback automático hacia atrás si la semana meta no tiene datos (93 -> 92 -> 91...).
- Exportación exclusiva a Parquet.
- Retorna el número de semana extraída para parametrizar el resto del pipeline.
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

    # Completar correlativamente hasta TOTAL_SEMANAS_META (93)
    if len(semanas) < TOTAL_SEMANAS_META:
        faltantes = TOTAL_SEMANAS_META - len(semanas)
        ult_id = int(semanas[-1])
        nuevas = [str(ult_id + i) for i in range(1, faltantes + 1)]
        semanas.extend(nuevas)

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

    semana_activa = None
    periodo_activo = None

    dsn = f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
    conn = oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn)
    cursor = conn.cursor()
    cursor.arraysize = CHUNK_SIZE
    cursor.prefetchrows = CHUNK_SIZE

    print("=" * 80)
    print(f"EXTRACCIÓN ORACLE CON FALLBACK AUTOMÁTICO: {pais_cod} ({esquema})")
    print(f"Meta Semanas      : {TOTAL_SEMANAS_META}")
    print("=" * 80)

    if solo_ultima_semana:
        # Fallback regresivo desde la semana 93 hacia abajo
        encontrado = False
        for idx in range(len(semanas) - 1, -1, -1):
            sem_num = idx + 1
            fds_id = semanas[idx]
            t_sem = time.time()
            print(f"-> Verificando Semana {sem_num} (Periodo {fds_id})...", end=" ", flush=True)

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
                if len(bloque) > 0:
                    con.executemany("INSERT INTO raw_stream VALUES (?, ?, ?, ?, ?, ?)", bloque)
                    print(f"[CON DATOS] {len(bloque):,} registros en {time.time() - t_sem:.2f} s")
                    semana_activa = sem_num
                    periodo_activo = fds_id
                    encontrado = True
                    break
                else:
                    print("[0 SKUs] Fallback a semana anterior...")
            except Exception as e:
                print(f"[ERROR: {e}] Probando semana anterior...")

        if not encontrado:
            print(f"\n[ALERTA] No se encontraron datos en ninguna semana hasta la 1.")
            cursor.close()
            conn.close()
            con.close()
            return False, None
    else:
        # Modo multi-semana incremental tradicional
        for idx, fds_id in enumerate(semanas, start=1):
            query_semana = f"""
                SELECT /*+ parallel(8) */
                    PERIODOS, UPC, NANKEY, ID_CADENA,
                    SUM(VTS_VALOR) AS VTS_VALOR, COUNT(*) AS TRANSACCIONES
                FROM (
                    SELECT 
                        x.NC_PERIODID AS PERIODOS, TRIM(x.AC_CREF) AS UPC,
                        CASE 
                            WHEN x.F_NAN_KEY IS NOT NULL AND x.F_NAN_KEY > 0 THEN TO_CHAR(x.F_NAN_KEY)
                            WHEN x.NC_NAN IS NOT NULL AND x.NC_NAN > 0 THEN TO_CHAR(x.NC_NAN)
                            ELSE NULL 
                        END AS NANKEY,
                        TRIM(x.AC_XCODEGR) AS ID_CADENA, NVL(x.NC_SLOT2, 0) AS VTS_VALOR
                    FROM {esquema}.RAWDATA x
                    WHERE x.AC_XCODEGR IN ({lista_cadenas_sql}) AND x.NC_PERIODID = {fds_id} AND NVL(x.NC_SLOT2, 0) > 0
                )
                GROUP BY PERIODOS, UPC, NANKEY, ID_CADENA
            """
            cursor.execute(query_semana)
            bloque = cursor.fetchall()
            if bloque:
                con.executemany("INSERT INTO raw_stream VALUES (?, ?, ?, ?, ?, ?)", bloque)
        semana_activa = len(semanas)

    cursor.close()
    conn.close()

    total_filas = con.execute("SELECT COUNT(*) FROM raw_stream").fetchone()[0]
    if total_filas == 0:
        con.close()
        return False, None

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
    con.close()

    print(f"\n[ÉXITO EXTRACCIÓN] Semana activa: W{semana_activa} (Periodo {periodo_activo}) | {total_filas:,} filas en {time.time() - t_global:.2f} s")
    return True, {"semana_num": semana_activa, "period_id": periodo_activo}


def main():
    extraer_datos_oracle()


if __name__ == "__main__":
    main()