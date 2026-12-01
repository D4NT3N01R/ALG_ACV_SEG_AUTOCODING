# -*- coding: utf-8 -*-
"""
EXTRACTOR SEMANAL PARTICIONADO (ORACLE -> DUCKDB -> PARQUET)
- Modo SOLO_ULTIMA_SEMANA = True: Fallback regresivo desde TOTAL_SEMANAS_META a la 1
  hasta hallar la primera con datos y exportar solo esa (Trigger semanal).
- Modo SOLO_ULTIMA_SEMANA = False y USAR_RANGO_SEMANAS = True: Extrae exclusivamente
  el intervalo [SEMANA_INICIO, SEMANA_FIN] en limpio.
- Modo SOLO_ULTIMA_SEMANA = False y USAR_RANGO_SEMANAS = False: Modo incremental completo
  desde la semana 1 hasta TOTAL_SEMANAS_META retomando el Parquet previo.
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
    TOTAL_SEMANAS_META, SOLO_ULTIMA_SEMANA,
    USAR_RANGO_SEMANAS, SEMANA_INICIO, SEMANA_FIN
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


def extraer_datos_oracle(
    pais_cod: str = None,
    solo_ultima_semana: bool = SOLO_ULTIMA_SEMANA,
    usar_rango: bool = USAR_RANGO_SEMANAS,
    sem_inicio: int = SEMANA_INICIO,
    sem_fin: int = SEMANA_FIN
):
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

    # Determinar el techo máximo de semanas requeridas
    limite_max = max(TOTAL_SEMANAS_META, sem_fin if (not solo_ultima_semana and usar_rango) else 0)

    # Completar correlativamente hasta limite_max
    if len(semanas) < limite_max:
        faltantes = limite_max - len(semanas)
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

    if solo_ultima_semana:
        modo_desc = "FALLBACK ÚLTIMA SEMANA"
    elif usar_rango:
        modo_desc = f"RANGO PERSONALIZADO (W{sem_inicio} -> W{sem_fin})"
    else:
        modo_desc = "INCREMENTAL COMPLETO"

    print("=" * 80)
    print(f"EXTRACCIÓN ORACLE [{modo_desc}]: {pais_cod} ({esquema})")
    print(f"Meta Semanas      : {limite_max}")
    print("=" * 80)

    if solo_ultima_semana:
        # -------------------------------------------------------------
        # MODO 1: Fallback regresivo desde semana meta a la 1
        # -------------------------------------------------------------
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

    elif usar_rango:
        # -------------------------------------------------------------
        # MODO 2: Selector de Rango [SEMANA_INICIO, SEMANA_FIN] con Checkpoint
        # -------------------------------------------------------------
        idx_ini = max(1, int(sem_inicio)) - 1
        idx_fin = min(len(semanas), int(sem_fin))

        if idx_ini >= idx_fin:
            raise ValueError(f"Rango de semanas inválido: SEMANA_INICIO ({sem_inicio}) > SEMANA_FIN ({sem_fin})")

        semanas_rango = [(idx + 1, semanas[idx]) for idx in range(idx_ini, idx_fin)]
        periodos_rango_sql = ", ".join(str(p) for _, p in semanas_rango)

        semanas_ya_descargadas = set()
        if os.path.exists(out_parquet):
            try:
                res = con.execute(f"""
                    SELECT DISTINCT PERIODOS
                    FROM read_parquet('{out_parquet}')
                    WHERE PERIODOS IN ({periodos_rango_sql})
                """).fetchall()
                semanas_ya_descargadas = {str(r[0]) for r in res}

                if semanas_ya_descargadas:
                    print(f"-> [RESUME RANGO] Parquet previo detectado con {len(semanas_ya_descargadas)}/{len(semanas_rango)} semanas del rango.")
                    con.execute(f"""
                        INSERT INTO raw_stream
                        SELECT PERIODOS, UPC, NANKEY, ID_CADENA, VTS_VALOR, TRANSACCIONES
                        FROM read_parquet('{out_parquet}')
                        WHERE PERIODOS IN ({periodos_rango_sql});
                    """)
            except Exception as e:
                print(f"   [AVISO] No se pudo leer Parquet previo: {e}")
                semanas_ya_descargadas = set()

        semanas_pendientes = [
            (sem_num, fds_id) for sem_num, fds_id in semanas_rango
            if str(fds_id) not in semanas_ya_descargadas
        ]

        print(f"Rango solicitado   : W{idx_ini + 1} -> W{idx_fin} ({len(semanas_rango)} semanas)")
        print(f"Semanas en Parquet : {len(semanas_ya_descargadas)} (omitidas)")
        print(f"Semanas a extraer  : {len(semanas_pendientes)}")

        if not semanas_pendientes:
            print("\n[OK] Todas las semanas del rango ya están en el Parquet. Nada que descargar de Oracle.")
        else:
            for i, (sem_num, fds_id) in enumerate(semanas_pendientes, start=1):
                t_sem = time.time()
                print(f"[{i}/{len(semanas_pendientes)}] Consultando Semana {sem_num} (Periodo {fds_id})...", end=" ", flush=True)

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
                try:
                    cursor.execute(query_semana)
                    bloque = cursor.fetchall()
                    filas_sem = len(bloque)
                    if filas_sem > 0:
                        con.executemany("INSERT INTO raw_stream VALUES (?, ?, ?, ?, ?, ?)", bloque)
                        print(f"[OK] {filas_sem:,} SKUs leídos en {time.time() - t_sem:.2f} s")
                    else:
                        print(f"[0 SKUs] (Sin datos en Oracle) ({time.time() - t_sem:.2f} s)")
                except Exception as e:
                    print(f"[ERROR: {e}]")

        # Detectar última semana real con datos dentro del rango
        max_p = con.execute("SELECT MAX(PERIODOS) FROM raw_stream").fetchone()[0]
        if max_p:
            periodo_activo = str(max_p)
            semana_activa = semanas.index(periodo_activo) + 1 if periodo_activo in semanas else periodo_activo
        else:
            semana_activa = idx_fin

    else:
        # -------------------------------------------------------------
        # MODO 3: Incremental Multi-semana (1 hasta TOTAL_SEMANAS_META)
        # -------------------------------------------------------------
        semanas_ya_descargadas = set()
        if os.path.exists(out_parquet):
            try:
                res = con.execute(f"SELECT DISTINCT PERIODOS FROM read_parquet('{out_parquet}')").fetchall()
                semanas_ya_descargadas = {str(r[0]) for r in res}
                print(f"-> [RESUME] Parquet previo detectado con {len(semanas_ya_descargadas)} semanas.")
                
                con.execute(f"""
                    INSERT INTO raw_stream
                    SELECT PERIODOS, UPC, NANKEY, ID_CADENA, VTS_VALOR, TRANSACCIONES
                    FROM read_parquet('{out_parquet}');
                """)
            except Exception as e:
                print(f"   [AVISO] No se pudo leer Parquet previo: {e}")
                semanas_ya_descargadas = set()

        semanas_pendientes = [
            (idx + 1, s) for idx, s in enumerate(semanas) 
            if str(s) not in semanas_ya_descargadas
        ]

        print(f"Total Semanas Meta : {len(semanas)}")
        print(f"Semanas en Parquet : {len(semanas_ya_descargadas)} (omitidas)")
        print(f"Semanas a extraer  : {len(semanas_pendientes)}")

        if not semanas_pendientes:
            print("\n[OK] Todas las semanas ya están en el archivo Parquet. Nada que descargar de Oracle.")
        else:
            for i, (sem_num, fds_id) in enumerate(semanas_pendientes, start=1):
                t_sem = time.time()
                print(f"\n[{i}/{len(semanas_pendientes)}] Consultando Semana {sem_num} (Periodo {fds_id})...", end=" ", flush=True)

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
                try:
                    cursor.execute(query_semana)
                    bloque = cursor.fetchall()
                    filas_sem = len(bloque)
                    if filas_sem > 0:
                        con.executemany("INSERT INTO raw_stream VALUES (?, ?, ?, ?, ?, ?)", bloque)
                        print(f"[OK] {filas_sem:,} SKUs leídos en {time.time() - t_sem:.2f} s")
                    else:
                        print(f"[0 SKUs] (Sin datos aún en Oracle) ({time.time() - t_sem:.2f} s)")
                except Exception as e:
                    print(f"[ERROR: {e}]")

        max_p = con.execute("SELECT MAX(PERIODOS) FROM raw_stream").fetchone()[0]
        if max_p:
            periodo_activo = str(max_p)
            semana_activa = semanas.index(periodo_activo) + 1 if periodo_activo in semanas else periodo_activo
        else:
            semana_activa = len(semanas)

    cursor.close()
    conn.close()

    total_filas = con.execute("SELECT COUNT(*) FROM raw_stream").fetchone()[0]
    if total_filas == 0:
        print(f"\n[ALERTA] 0 registros totales en base para {pais_cod}.")
        con.close()
        return False, None

    # Consolidación final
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
    semanas_totales = con.execute("SELECT COUNT(DISTINCT PERIODOS) FROM extracion_final").fetchone()[0]
    con.close()

    print(f"\n[ÉXITO EXTRACCIÓN] {semanas_totales} semanas consolidadas. Última activa: W{semana_activa} (Periodo {periodo_activo}) | {total_filas:,} filas en {time.time() - t_global:.2f} s")
    return True, {"semana_num": semana_activa, "period_id": periodo_activo}


def main():
    extraer_datos_oracle()


if __name__ == "__main__":
    main()