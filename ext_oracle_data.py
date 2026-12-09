# -*- coding: utf-8 -*-
"""
EXTRACTOR SEMANAL ENRIQUECIDO Y PARTICIONADO (ORACLE -> DUCKDB -> PARQUET)
- Integra RAWDATA + BUFFERDETAIL (deduplicado) + rescate XCODES (-1) + CHARS (PC/CATEGORIA).
- Caché local JSON de CHARS por país para acelerar ejecuciones semanales y volúmenes tipo BRA.
- Conserva los 3 modos de operación:
    1) SOLO_ULTIMA_SEMANA = True  -> Fallback regresivo desde semana techo (fecha actual) hacia atrás.
    2) USAR_RANGO_SEMANAS = True  -> Intervalo [SEMANA_INICIO, SEMANA_FIN] con checkpoint.
    3) Incremental completo       -> Semanas 1..TOTAL_SEMANAS_META retomando Parquet previo.
"""

import json
import os
import time
import duckdb
import oracledb
import pandas as pd

from config import (
    CACHE_CHARS_DIR,
    MAPA_PAIS_COMPLETO,
    ORACLE_HOST,
    ORACLE_PASSWORD,
    ORACLE_PORT,
    ORACLE_SERVICE,
    ORACLE_USER,
    PAISES,
    SEMANA_FIN,
    SEMANA_INICIO,
    SOLO_ULTIMA_SEMANA,
    TOTAL_SEMANAS_META,
    USAR_RANGO_SEMANAS,
    periodo_a_semana,
    semana_a_periodo,
    etiqueta_semana_anual,
)
from state_manager import asegurar_directorios, ruta_parquet_semanal

CHUNK_SIZE = 50000
LOTE_IN = 900

COLS_ENRIQUECIDAS = [
    "PAIS",
    "PERIODOS",
    "UPC",
    "CB_RAW",
    "SEQ",
    "TYPE_CB",
    "ID_CADENA",
    "UNIDADES",
    "VTS_VALOR",
    "TRANSACCIONES",
    "NANKEY_ORIGINAL",
    "NANKEY",
    "RESCATADO_XCODES",
    "AC_CREFDESCRIPTION",
    "AC_CREFDEPTCODE",
    "AC_CREFDEPTDESCRIPTION",
    "EAN_FROM_MELI",
    "PC",
    "CATEGORIA",
    "ITEM_TYPE",
]


def _lotes(lista: list, n: int = LOTE_IN):
    for i in range(0, len(lista), n):
        yield lista[i : i + n]


def _esc_sql(val: str) -> str:
    return str(val).replace("'", "''")


def _tiene_datos(cur, esquema: str, cadena: str, per: int) -> bool:
    cur.execute(
        f"SELECT /*+ parallel(8) */ 1 FROM {esquema}.RAWDATA "
        f"WHERE AC_XCODEGR = '{cadena}' AND NC_PERIODID = {per} "
        f"AND NVL(NC_SLOT2, 0) > 0 AND ROWNUM = 1"
    )
    return cur.fetchone() is not None


def _consultar_semana_base(cur, esquema: str, cadena: str, batch: str, per: int) -> pd.DataFrame:
    """Extrae RAWDATA + BUFFERDETAIL deduplicado para una sola semana (sin inflar ventas)."""
    query = f"""
        WITH raw_sem AS (
            SELECT /*+ parallel(8) */
                R.NC_PERIODID           AS PERIODOS,
                R.AC_CREF               AS CB_RAW,
                TRIM(R.AC_CREF)         AS CB_TRIM,
                R.AC_CREFSUFFIX         AS SEQ,
                R.AC_CREFTYPE           AS TYPE_CB,
                TRIM(R.AC_XCODEGR)      AS ID_CADENA,
                NVL(R.F_NAN_KEY, -1)    AS NANKEY_ORIGINAL,
                SUM(NVL(R.NC_SLOT1, 0)) AS UNIDADES,
                SUM(NVL(R.NC_SLOT2, 0)) AS VTS_VALOR,
                COUNT(*)                AS TRANSACCIONES
            FROM {esquema}.RAWDATA R
            WHERE R.AC_XCODEGR = '{cadena}'
              AND R.NC_PERIODID = {per}
              AND NVL(R.NC_SLOT2, 0) > 0
            GROUP BY
                R.NC_PERIODID, R.AC_CREF, TRIM(R.AC_CREF),
                R.AC_CREFSUFFIX, R.AC_CREFTYPE, TRIM(R.AC_XCODEGR),
                NVL(R.F_NAN_KEY, -1)
        ),
        buf_sem AS (
            SELECT /*+ parallel(8) */
                TRIM(B.AC_CREF)               AS CB_TRIM,
                B.NC_PERIODID                 AS PERIODOS,
                MAX(B.AC_CREFDESCRIPTION)     AS AC_CREFDESCRIPTION,
                MAX(B.AC_CREFDEPTCODE)        AS AC_CREFDEPTCODE,
                MAX(B.AC_CREFDEPTDESCRIPTION) AS AC_CREFDEPTDESCRIPTION,
                MAX(B.AC_DECODERING_CODE)     AS EAN_FROM_MELI
            FROM {esquema}.BUFFERDETAIL B
            WHERE B.AC_LBATCHID = '{batch}'
              AND B.NC_PERIODID = {per}
            GROUP BY TRIM(B.AC_CREF), B.NC_PERIODID
        )
        SELECT
            r.PERIODOS, r.CB_RAW, r.SEQ, r.TYPE_CB, r.ID_CADENA,
            r.UNIDADES, r.VTS_VALOR, r.TRANSACCIONES, r.NANKEY_ORIGINAL,
            b.AC_CREFDESCRIPTION, b.AC_CREFDEPTCODE, b.AC_CREFDEPTDESCRIPTION,
            b.EAN_FROM_MELI
        FROM raw_sem r
        INNER JOIN buf_sem b
            ON r.CB_TRIM = b.CB_TRIM
           AND r.PERIODOS = b.PERIODOS
    """
    cur.execute(query)
    rows = cur.fetchall()
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows, columns=[d[0] for d in cur.description])


def _rescatar_xcodes(cur, esquema: str, cadena: str, df: pd.DataFrame) -> pd.DataFrame:
    """Rescata NANKEY <= 0 en XCODES usando un único scan (ROW_NUMBER) en lotes de 900."""
    df["NANKEY_ORIGINAL"] = pd.to_numeric(df["NANKEY_ORIGINAL"], errors="coerce").fillna(-1).astype("int64")
    df["NANKEY"] = df["NANKEY_ORIGINAL"].copy()
    df["RESCATADO_XCODES"] = False

    mask_neg = df["NANKEY"] <= 0
    cbs_neg = df.loc[mask_neg, "CB_RAW"].dropna().astype(str).unique().tolist()
    if not cbs_neg:
        return df

    print(f"  -> [XCODES] Rescatando {len(cbs_neg):,} CBs únicos con NANKEY <= 0...", flush=True)
    rescate_x = {}
    for idx, chunk in enumerate(_lotes(cbs_neg), 1):
        # Enviar versión raw y trimmed para no perder índice en Oracle
        variantes = set(chunk) | {c.strip() for c in chunk}
        in_cb = ",".join(f"'{_esc_sql(c)}'" for c in variantes)
        cur.execute(f"""
            SELECT AC_CREF, F_XCI_NAN_KEY FROM (
                SELECT /*+ parallel(8) */
                    AC_CREF,
                    F_XCI_NAN_KEY,
                    ROW_NUMBER() OVER (
                        PARTITION BY TRIM(AC_CREF)
                        ORDER BY NC_PERACTIVEFROM DESC, F_XCI_CREATION_DATE DESC
                    ) AS RN
                FROM {esquema}.XCODES
                WHERE AC_XCODEGR = '{cadena}'
                  AND F_XCI_NAN_KEY > 0
                  AND AC_CREF IN ({in_cb})
            ) WHERE RN = 1
        """)
        for cb, nk in cur.fetchall():
            rescate_x[str(cb).strip()] = int(nk)
        if idx % 10 == 0:
            print(f"     lote {idx} procesado ({len(rescate_x):,} rescatados)...", flush=True)

    if rescate_x:
        cb_trim_neg = df.loc[mask_neg, "CB_RAW"].astype(str).str.strip()
        resc = cb_trim_neg.map(rescate_x)
        ok = resc.notna()
        idx_ok = resc[ok].index
        df.loc[idx_ok, "NANKEY"] = resc[ok].astype("int64")
        df.loc[idx_ok, "RESCATADO_XCODES"] = True

    print(
        f"  -> [XCODES] Rescatados: {int(df['RESCATADO_XCODES'].sum()):,} filas | "
        f"Siguen en -1: {int((df['NANKEY'] <= 0).sum()):,} filas.",
        flush=True,
    )
    return df


def _cargar_cache_chars(pais: str) -> dict:
    ruta = os.path.join(CACHE_CHARS_DIR, f"cache_chars_{pais}.json")
    if os.path.exists(ruta):
        try:
            with open(ruta, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {"id_pc": None, "id_cat": None, "mapa": {}}
    return {"id_pc": None, "id_cat": None, "mapa": {}}


def _guardar_cache_chars(pais: str, data: dict):
    os.makedirs(CACHE_CHARS_DIR, exist_ok=True)
    ruta = os.path.join(CACHE_CHARS_DIR, f"cache_chars_{pais}.json")
    tmp = ruta + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, ruta)


def _resolver_char_ids(cur, esquema: str) -> tuple:
    cur.execute(f"""
        SELECT NC_CHARID, UPPER(AC_CHARDESCRIPTION)
        FROM {esquema}.CHARS
        WHERE UPPER(AC_CHARDESCRIPTION) LIKE '%: PC'
           OR UPPER(AC_CHARDESCRIPTION) LIKE '%LOC 0001%PC%'
           OR UPPER(AC_CHARDESCRIPTION) LIKE '%300000%CATEGORIA%'
           OR UPPER(AC_CHARDESCRIPTION) LIKE '%ITM_CLASE_PRODUCTO%'
    """)
    id_pc, id_cat = None, None
    for cid, desc in cur.fetchall():
        if id_pc is None and ("LOC 0001" in desc or desc.endswith(": PC")):
            id_pc = int(cid)
        if "300000" in desc and "CATEGORIA" in desc:
            id_cat = int(cid)
        elif id_cat is None and "ITM_CLASE_PRODUCTO" in desc:
            id_cat = int(cid)
    return id_pc, id_cat


def _enriquecer_chars(cur, esquema: str, pais: str, df: pd.DataFrame) -> pd.DataFrame:
    """Obtiene PC y CATEGORIA para NANKEY > 0 usando caché local + lotes de 900 en Oracle."""
    cache = _cargar_cache_chars(pais)
    mapa = cache.get("mapa", {})
    id_pc, id_cat = cache.get("id_pc"), cache.get("id_cat")

    if id_pc is None and id_cat is None:
        id_pc, id_cat = _resolver_char_ids(cur, esquema)
        cache["id_pc"], cache["id_cat"] = id_pc, id_cat

    nks_ok = df.loc[df["NANKEY"] > 0, "NANKEY"].unique().tolist()
    pendientes = [int(nk) for nk in nks_ok if str(int(nk)) not in mapa]

    print(
        f"  -> [CHARS] NANKEYs válidos: {len(nks_ok):,} | "
        f"En caché: {len(nks_ok) - len(pendientes):,} | "
        f"A consultar Oracle: {len(pendientes):,} (PC={id_pc}, CAT={id_cat})",
        flush=True,
    )

    char_ids = [c for c in (id_pc, id_cat) if c is not None]
    if pendientes and char_ids:
        in_cids = ",".join(str(c) for c in char_ids)
        for idx, chunk in enumerate(_lotes(pendientes), 1):
            in_nk = ",".join(str(x) for x in chunk)
            cur.execute(f"""
                SELECT /*+ parallel(8) */
                    N.F_NCV_NAN_KEY,
                    MAX(CASE WHEN N.NC_CHARID = {id_pc or -1} THEN CV.AC_CHARVALUETAG END),
                    MAX(CASE WHEN N.NC_CHARID = {id_cat or -1} THEN CV.AC_CHARVALUETAG END)
                FROM {esquema}.NANCHARVALS N
                JOIN {esquema}.CHARVALS CV
                  ON N.NC_CHARID = CV.NC_CHARID
                 AND N.NC_CHARVALUEID = CV.NC_CHARVALUEID
                WHERE N.F_NCV_NAN_KEY IN ({in_nk})
                  AND N.NC_CHARID IN ({in_cids})
                GROUP BY N.F_NCV_NAN_KEY
            """)
            vistos = set()
            for nk, pc, cat in cur.fetchall():
                k = str(int(nk))
                mapa[k] = [pc, cat]
                vistos.add(int(nk))
            # Guardar también los que existían en Oracle sin esas chars para no re-consultar
            for nk in chunk:
                if nk not in vistos:
                    mapa[str(nk)] = [None, None]
            if idx % 20 == 0:
                print(f"     lote CHARS {idx} OK...", flush=True)

        cache["mapa"] = mapa
        _guardar_cache_chars(pais, cache)

    nk_strs = df["NANKEY"].astype(str)
    df["PC"] = nk_strs.map(lambda k: mapa.get(k, [None, None])[0] if k in mapa else None)
    df["CATEGORIA"] = nk_strs.map(lambda k: mapa.get(k, [None, None])[1] if k in mapa else None)
    return df


def _tiene_esquema_enriquecido(con, ruta_parquet: str) -> bool:
    try:
        cols = {r[0].upper() for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ruta_parquet}')").fetchall()}
        return {"AC_CREFDESCRIPTION", "EAN_FROM_MELI", "PC", "CATEGORIA", "ITEM_TYPE", "NANKEY_ORIGINAL"}.issubset(cols)
    except Exception:
        return False


def extraer_datos_oracle(
    pais_cod: str = None,
    solo_ultima_semana: bool = SOLO_ULTIMA_SEMANA,
    usar_rango: bool = USAR_RANGO_SEMANAS,
    sem_inicio: int = SEMANA_INICIO,
    sem_fin: int = SEMANA_FIN,
    total_semanas_meta: int = TOTAL_SEMANAS_META,
):
    """
    Ejecuta la extracción enriquecida para un país según el modo indicado.
    Retorna (exito: bool, info_dict: dict | None).
    """
    t_global = time.time()
    pais_cod = pais_cod.strip().upper() if pais_cod else PAISES[0].strip().upper()
    asegurar_directorios(pais_cod)

    if pais_cod not in MAPA_PAIS_COMPLETO:
        raise ValueError(f"País no configurado en MAPA_PAIS_COMPLETO: '{pais_cod}'")

    cfg_p = MAPA_PAIS_COMPLETO[pais_cod]
    esquema, cadena, batch = cfg_p["esquema"], cfg_p["cadena"], cfg_p["batch"]
    out_parquet_legacy = f"extraccionoracle{pais_cod}.parquet"

    limite_max = max(int(total_semanas_meta), int(sem_fin) if (not solo_ultima_semana and usar_rango) else 0)
    semanas = [semana_a_periodo(w) for w in range(1, limite_max + 1)]

    if solo_ultima_semana:
        modo_desc = "FALLBACK ÚLTIMA SEMANA"
    elif usar_rango:
        modo_desc = f"RANGO PERSONALIZADO (W{sem_inicio} -> W{sem_fin})"
    else:
        modo_desc = "INCREMENTAL COMPLETO"

    print("=" * 85)
    print(f"EXTRACCIÓN ORACLE ENRIQUECIDA [{modo_desc}]: {pais_cod} ({esquema})")
    print(f"Cadena: {cadena} | Batch: {batch} | Semana techo: W{limite_max} (P{semanas[-1]})")
    print("=" * 85, flush=True)

    con = duckdb.connect()
    con.execute("PRAGMA threads = 8;")
    dfs_nuevos = []
    df_previo = None
    periodos_extraidos = []

    dsn = f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
    with oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn) as conn:
        cur = conn.cursor()
        cur.arraysize = CHUNK_SIZE
        cur.prefetchrows = CHUNK_SIZE

        if solo_ultima_semana:
            for idx in range(len(semanas) - 1, -1, -1):
                sem_num = idx + 1
                per = semanas[idx]
                t_w = time.time()
                print(f"-> Verificando W{sem_num} (P{per})...", end=" ", flush=True)
                if not _tiene_datos(cur, esquema, cadena, per):
                    print(f"[0 SKUs] ({time.time() - t_w:.1f}s)", flush=True)
                    continue
                df_w = _consultar_semana_base(cur, esquema, cadena, batch, per)
                if df_w.empty:
                    print(f"[0 filas tras BUFFERDETAIL] ({time.time() - t_w:.1f}s)", flush=True)
                    continue
                print(f"[OK] {len(df_w):,} filas en {time.time() - t_w:.1f}s", flush=True)
                dfs_nuevos.append(df_w)
                periodos_extraidos.append(per)
                break

        else:
            if usar_rango:
                idx_ini = max(1, int(sem_inicio)) - 1
                idx_fin = min(len(semanas), int(sem_fin))
                if idx_ini >= idx_fin:
                    raise ValueError(f"Rango inválido: W{sem_inicio} > W{sem_fin}")
                semanas_obj = [(idx + 1, semanas[idx]) for idx in range(idx_ini, idx_fin)]
            else:
                semanas_obj = [(idx + 1, p) for idx, p in enumerate(semanas)]

            per_obj_sql = ", ".join(str(p) for _, p in semanas_obj)
            ya_en_parquet = set()

            if os.path.exists(out_parquet_legacy) and _tiene_esquema_enriquecido(con, out_parquet_legacy):
                res = con.execute(
                    f"SELECT DISTINCT PERIODOS FROM read_parquet('{out_parquet_legacy}') "
                    f"WHERE PERIODOS IN ({per_obj_sql})"
                ).fetchall()
                ya_en_parquet = {int(r[0]) for r in res}
                if ya_en_parquet:
                    print(f"-> [CHECKPOINT] Reutilizando {len(ya_en_parquet)}/{len(semanas_obj)} semanas del Parquet previo.", flush=True)
                    df_previo = con.execute(
                        f"SELECT * FROM read_parquet('{out_parquet_legacy}') "
                        f"WHERE PERIODOS IN ({per_obj_sql})"
                    ).fetchdf()
            elif os.path.exists(out_parquet_legacy):
                print("-> [AVISO] Parquet previo tiene esquema antiguo (sin BUFFERDETAIL/CHARS). Se extraerá limpio.", flush=True)

            pendientes = [(w, p) for w, p in semanas_obj if p not in ya_en_parquet]
            print(f"-> Semanas a descargar de Oracle: {len(pendientes)}", flush=True)

            for i, (sem_num, per) in enumerate(pendientes, 1):
                t_w = time.time()
                print(f"[{i}/{len(pendientes)}] W{sem_num} (P{per})...", end=" ", flush=True)
                if not _tiene_datos(cur, esquema, cadena, per):
                    print(f"[0 SKUs] ({time.time() - t_w:.1f}s)", flush=True)
                    continue
                df_w = _consultar_semana_base(cur, esquema, cadena, batch, per)
                if not df_w.empty:
                    dfs_nuevos.append(df_w)
                    periodos_extraidos.append(per)
                    print(f"[OK] {len(df_w):,} filas ({time.time() - t_w:.1f}s)", flush=True)
                else:
                    print(f"[0 filas tras BUFFERDETAIL] ({time.time() - t_w:.1f}s)", flush=True)

        # Enriquecer solo las semanas nuevas descargadas (XCODES + CHARS)
        df_nuevo_enriq = None
        if dfs_nuevos:
            df_new = pd.concat(dfs_nuevos, ignore_index=True)
            df_new = _rescatar_xcodes(cur, esquema, cadena, df_new)
            df_new = _enriquecer_chars(cur, esquema, pais_cod, df_new)
            df_nuevo_enriq = df_new

        cur.close()

    if df_nuevo_enriq is None and (df_previo is None or df_previo.empty):
        print(f"\n[ALERTA] 0 registros encontrados para {pais_cod}.", flush=True)
        con.close()
        return False, None

    # Consolidación y normalización de UPC a 13 dígitos en DuckDB
    if df_nuevo_enriq is not None:
        con.register("df_new_t", df_nuevo_enriq)
        con.execute(f"""
            CREATE OR REPLACE TABLE new_norm AS
            SELECT
                '{pais_cod}' AS PAIS,
                CAST(PERIODOS AS BIGINT) AS PERIODOS,
                LPAD(REGEXP_REPLACE(COALESCE(TRIM(CAST(CB_RAW AS VARCHAR)), '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0') AS UPC,
                TRIM(CAST(CB_RAW AS VARCHAR)) AS CB_RAW,
                CAST(SEQ AS VARCHAR) AS SEQ,
                CAST(TYPE_CB AS VARCHAR) AS TYPE_CB,
                TRIM(CAST(ID_CADENA AS VARCHAR)) AS ID_CADENA,
                ROUND(CAST(UNIDADES AS DOUBLE), 2) AS UNIDADES,
                ROUND(CAST(VTS_VALOR AS DOUBLE), 2) AS VTS_VALOR,
                CAST(TRANSACCIONES AS BIGINT) AS TRANSACCIONES,
                CAST(NANKEY_ORIGINAL AS BIGINT) AS NANKEY_ORIGINAL,
                CAST(NANKEY AS BIGINT) AS NANKEY,
                CAST(RESCATADO_XCODES AS BOOLEAN) AS RESCATADO_XCODES,
                CAST(AC_CREFDESCRIPTION AS VARCHAR) AS AC_CREFDESCRIPTION,
                CAST(AC_CREFDEPTCODE AS VARCHAR) AS AC_CREFDEPTCODE,
                CAST(AC_CREFDEPTDESCRIPTION AS VARCHAR) AS AC_CREFDEPTDESCRIPTION,
                NULLIF(TRIM(CAST(EAN_FROM_MELI AS VARCHAR)), '') AS EAN_FROM_MELI,
                CAST(PC AS VARCHAR) AS PC,
                CAST(CATEGORIA AS VARCHAR) AS CATEGORIA,
                CASE
                    WHEN REGEXP_MATCHES(TRIM(COALESCE(CAST(PC AS VARCHAR), '')), '^[0-9]+')
                     AND NOT REGEXP_MATCHES(TRIM(COALESCE(CAST(PC AS VARCHAR), '')), '^(99999|00000)\b')
                     AND UPPER(COALESCE(CAST(PC AS VARCHAR), '')) NOT LIKE '%CONSOLIDADO%'
                     AND UPPER(COALESCE(CAST(PC AS VARCHAR), '')) NOT LIKE '%OUT MARKET%'
                     AND UPPER(COALESCE(CAST(PC AS VARCHAR), '')) NOT LIKE '%(OUT)%'
                        THEN 'Standard'
                    ELSE 'Consolidated'
                END AS ITEM_TYPE
            FROM df_new_t;
        """)
        con.unregister("df_new_t")
    else:
        con.execute("CREATE OR REPLACE TABLE new_norm AS SELECT * FROM read_parquet(?) WHERE 1=0;", [out_parquet_legacy])

    if df_previo is not None and not df_previo.empty:
        con.register("df_prev_t", df_previo)
        con.execute("""
            CREATE OR REPLACE TABLE extraccion_final AS
            SELECT * FROM df_prev_t
            UNION ALL
            SELECT * FROM new_norm;
        """)
        con.unregister("df_prev_t")
    else:
        con.execute("CREATE OR REPLACE TABLE extraccion_final AS SELECT * FROM new_norm;")

    stats = con.execute("""
        SELECT
            COUNT(*) AS filas,
            COUNT(DISTINCT PERIODOS) AS sems,
            MAX(PERIODOS) AS max_p,
            MIN(PERIODOS) AS min_p,
            SUM(CASE WHEN NANKEY_ORIGINAL <= 0 THEN 1 ELSE 0 END) AS neg_ini,
            SUM(CASE WHEN RESCATADO_XCODES THEN 1 ELSE 0 END) AS resc_x,
            SUM(CASE WHEN NANKEY <= 0 THEN 1 ELSE 0 END) AS neg_fin,
            ROUND(SUM(VTS_VALOR), 2) AS vta_tot
        FROM extraccion_final
    """).fetchone()

    filas, sems, max_p, min_p, neg_ini, resc_x, neg_fin, vta_tot = stats
    sem_activa = periodo_a_semana(int(max_p))

    sem_activa = periodo_a_semana(int(max_p))
    tag_activa = etiqueta_semana_anual(int(max_p))

    if solo_ultima_semana or int(min_p) == int(max_p):
        tag_modo = f"{tag_activa}_P{int(max_p)}"
    else:
        tag_min = etiqueta_semana_anual(int(min_p))
        tag_modo = f"{tag_min}-{tag_activa}_P{int(max_p)}"

    ruta_versionada = ruta_parquet_semanal(pais_cod, int(max_p), tag_modo=tag_modo)
    ruta_v_sql = ruta_versionada.replace("\\", "/")

    con.execute(f"COPY extraccion_final TO '{ruta_v_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);")
    con.execute(f"COPY extraccion_final TO '{out_parquet_legacy}' (FORMAT PARQUET, COMPRESSION ZSTD);")
    con.close()

    print("\n" + "-" * 85)
    print(f"[ÉXITO EXTRACCIÓN {pais_cod}] {sems} sem. | Activa: W{sem_activa} (P{int(max_p)}) | {time.time() - t_global:.1f}s")
    print(f"  * Filas totales   : {filas:,} | Venta: ${vta_tot:,.2f}")
    print(f"  * Control NANKEY  : -1 Inicial={neg_ini:,} -> Rescatados XCODES={resc_x:,} -> Siguen en -1={neg_fin:,}")
    print(f"  * Parquet hist.   : {ruta_versionada}")
    print(f"  * Parquet activo  : {out_parquet_legacy}")
    print("-" * 85, flush=True)

    return True, {
        "pais": pais_cod,
        "semana_num": sem_activa,
        "period_id": int(max_p),
        "ruta_parquet": ruta_versionada,
        "ruta_parquet_legacy": out_parquet_legacy,
        "filas": int(filas),
        "neg1_inicial": int(neg_ini),
        "rescatados_xcodes": int(resc_x),
        "neg1_final": int(neg_fin),
        "venta_total": float(vta_tot or 0.0),
    }


def main():
    lista_paises = [PAISES] if isinstance(PAISES, str) else PAISES
    for p in lista_paises:
        extraer_datos_oracle(pais_cod=p.strip().upper())


if __name__ == "__main__":
    main()