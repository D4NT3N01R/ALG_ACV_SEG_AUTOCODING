# -*- coding: utf-8 -*-
"""
EXTRACTOR SEMANAL PARTICIONADO (R -> PYTHON + DUCKDB) - MODO INCREMENTAL RÁPIDO
- Conserva el query original rápido con /*+ parallel(8) */ y GROUP BY en Oracle.
- Si SOLO_ULTIMA_SEMANA es True: extrae directamente de Oracle solo esa semana y genera el archivo nuevo sin leer el Parquet previo.
- Si SOLO_ULTIMA_SEMANA es False: lee el Parquet existente y descarga de forma incremental solo las semanas faltantes.
"""

import os
import glob
import time
import oracledb
import duckdb
import pandas as pd
from config import (
    ORACLE_HOST, ORACLE_PASSWORD, ORACLE_PORT,
    ORACLE_SERVICE, ORACLE_USER, PAISES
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

PAIS_ACTIVO = PAISES[0].strip().upper()
OUT_PARQUET = f"extraccionoracle{PAIS_ACTIVO}.parquet"
OUT_CSV = f"extraccionoracle{PAIS_ACTIVO}.csv"
CHUNK_SIZE = 20000

# Meta de semanas (92 para cubrir hasta la semana 42 de 2026)
TOTAL_SEMANAS_META = 86

# Control PoC: True = procesa solo la última semana meta | False = procesa las semanas totales meta
SOLO_ULTIMA_SEMANA = True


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
        print(f"   [AVISO] No se encontraron cadenas en el Excel. Usando default de Teams: ['{cad_def}']")

    return semanas, cadenas


def main():
    t_global = time.time()
    pais_cod = PAIS_ACTIVO
    pais_info = MAPA_PAIS_CONFIG.get(pais_cod, {
        "esquema": f"VLDSYS_{pais_cod}",
        "iso2": pais_cod[:2],
        "cadena_default": f"{pais_cod[:2]}370"
    })

    esquema = pais_info["esquema"]
    ruta_insumos = resolver_archivo_insumos()
    semanas, cadenas = cargar_insumos(ruta_insumos, pais_info)
    
    lista_cadenas_sql = ", ".join(f"'{c}'" for c in cadenas)

    # 1. Completar la lista de semanas en Python directo (0 ms)
    if len(semanas) < TOTAL_SEMANAS_META:
        faltantes = TOTAL_SEMANAS_META - len(semanas)
        ult_id = int(semanas[-1])
        nuevas = [str(ult_id + i) for i in range(1, faltantes + 1)]
        print(f"-> Insumo tiene {len(semanas)} semanas. Extendiendo a {TOTAL_SEMANAS_META} semanas en memoria.")
        print(f"   Semanas agregadas: {nuevas}")
        semanas.extend(nuevas)

    # 1.1 Filtro PoC: Aislar exclusivamente la última semana si está activo el flag
    if SOLO_ULTIMA_SEMANA:
        ultima_semana = sorted(semanas, key=lambda x: int(x))[-1]
        semanas = [ultima_semana]
        print(f"-> [MODO POC ACTIVADO] Procesando exclusivamente la última semana meta: {ultima_semana}")

    # 2. Inicializar DuckDB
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

    # 3. Revisar si ya existe el Parquet ÚNICAMENTE si no estamos en modo PoC de 1 semana
    semanas_ya_descargadas = set()
    if not SOLO_ULTIMA_SEMANA and os.path.exists(OUT_PARQUET):
        try:
            res = con.execute(f"SELECT DISTINCT PERIODOS FROM read_parquet('{OUT_PARQUET}')").fetchall()
            semanas_ya_descargadas = {str(r[0]) for r in res}
            print(f"-> [RESUME] Parquet previo detectado con {len(semanas_ya_descargadas)} semanas.")
            
            # Cargar los datos ya existentes a memoria
            con.execute(f"""
                INSERT INTO raw_stream
                SELECT 
                    PERIODOS,
                    UPC,
                    NANKEY,
                    ID_CADENA,
                    VTS_VALOR,
                    TRANSACCIONES
                FROM read_parquet('{OUT_PARQUET}');
            """)
        except Exception as e:
            print(f"   [AVISO] No se pudo leer Parquet previo: {e}")
            semanas_ya_descargadas = set()
    elif SOLO_ULTIMA_SEMANA:
        print("-> [MODO POC] Extracción aislada: Se generará el Parquet con los datos únicos de esta semana.")

    # Semanas que faltan por pedir a Oracle
    semanas_a_procesar = [s for s in semanas if str(s) not in semanas_ya_descargadas]

    print("=" * 80)
    print(f"EXTRACTOR SEMANAL INCREMENTAL (ORACLE -> DUCKDB)")
    print(f"País              : {pais_cod} ({esquema})")
    print(f"Cadenas           : {lista_cadenas_sql}")
    print(f"Total Semanas Meta: {len(semanas)}")
    print(f"Semanas en Parquet: {len(semanas_ya_descargadas)} (omitidas)")
    print(f"Semanas a extraer : {len(semanas_a_procesar)}")
    print("=" * 80)

    if not semanas_a_procesar:
        print("\n[OK] Todas las semanas ya están en el archivo Parquet. Nada que descargar.")
    else:
        dsn = f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
        conn = oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn)
        cursor = conn.cursor()
        cursor.arraysize = CHUNK_SIZE
        cursor.prefetchrows = CHUNK_SIZE

        total_nuevas_filas = 0

        for idx, fds_id in enumerate(semanas_a_procesar, start=1):
            t_sem = time.time()
            print(f"\n[{idx}/{len(semanas_a_procesar)}] Procesando semana: {fds_id}...")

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
                GROUP BY 
                    PERIODOS,
                    UPC,
                    NANKEY,
                    ID_CADENA
            """

            try:
                cursor.execute(query_semana)
                bloque = cursor.fetchall()
                filas_semana = len(bloque)

                if filas_semana > 0:
                    con.executemany("INSERT INTO raw_stream VALUES (?, ?, ?, ?, ?, ?)", bloque)

                total_nuevas_filas += filas_semana
                duracion = time.time() - t_sem
                print(f"   -> Semana {fds_id} OK | {filas_semana:,} SKUs leídos en {duracion:.2f} s")

            except Exception as e:
                print(f"   -> [ERROR] en semana {fds_id}: {e}")

        cursor.close()
        conn.close()

    total_filas = con.execute("SELECT COUNT(*) FROM raw_stream").fetchone()[0]
    if total_filas == 0:
        print("\n[ALERTA] 0 registros totales. Revisa si las cadenas o semanas existen.")
        con.close()
        return

    # 4. Consolidar y re-exportar
    print("\n" + "=" * 80)
    print(f"CONSOLIDANDO Y EXPORTANDO {total_filas:,} REGISTROS TOTALES...")
    print("=" * 80)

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
        GROUP BY 
            UPC,
            PERIODOS,
            NANKEY,
            ID_CADENA;
    """)

    con.execute(f"COPY extracion_final TO '{OUT_PARQUET}' (FORMAT PARQUET, COMPRESSION ZSTD);")
    con.execute(f"COPY extracion_final TO '{OUT_CSV}' (HEADER, DELIMITER ',');")

    semanas_finales = con.execute("SELECT COUNT(DISTINCT PERIODOS) FROM extracion_final").fetchone()[0]
    tot_upcs = con.execute("SELECT COUNT(DISTINCT UPC) FROM extracion_final").fetchone()[0]
    tot_vts = con.execute("SELECT SUM(VTS_VALOR) FROM extracion_final").fetchone()[0]
    filas_consolidadas = con.execute("SELECT COUNT(*) FROM extracion_final").fetchone()[0]

    print(f"[ÉXITO TOTAL] Extracción completada en {time.time() - t_global:.2f} segundos")
    print(f"  * Archivo Parquet    : {os.path.abspath(OUT_PARQUET)}")
    print(f"  * Archivo CSV        : {os.path.abspath(OUT_CSV)}")
    print(f"  * Semanas totales    : {semanas_finales} consolidadas en base")
    print(f"  * Filas finales      : {filas_consolidadas:,}")
    print(f"  * UPCs únicos        : {tot_upcs:,}")
    print(f"  * Venta total ($)    : ${tot_vts:,.2f}")
    print("=" * 80)

    con.close()


if __name__ == "__main__":
    main()