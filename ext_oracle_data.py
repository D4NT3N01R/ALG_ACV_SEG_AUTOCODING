# -*- coding: utf-8 -*-
"""
EXTRACTOR SEMANAL ENRIQUECIDO (ORACLE -> DUCKDB -> PARQUET)
- Reutiliza HISTORIAL_ORACLE/{PAIS} o checkpoint local si la semana ya existe (Modos 1, 2 y 3),
  reintentando XCODES + CHARS para filas en NANKEY <= 0 y auto-corrigiendo ITEM_TYPE.
- Primario: RAWDATA INNER JOIN BUFFERDETAIL | Fallback: HISTORIAL_ORACLE + {esquema}.DESCRIPTIONS (INNER JOIN).
- Exportación Parquet con esquema estricto vía DuckDB (cero columnas float64 en campos de texto vacíos).
"""

import glob
import json
import os
import re
import shutil
import time
import duckdb
import oracledb
import pandas as pd

from config import (
    CACHE_CHARS_DIR,
    DIR_HISTORIAL_ORACLE,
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
    etiqueta_semana_anual,
    periodo_a_semana,
    semana_a_periodo,
)
from state_manager import asegurar_directorios, ruta_parquet_semanal

CHUNK_SIZE, LOTE_IN, CHECKPOINT_DESC_CADA = 50_000, 900, 50
REQ_COLS = {"AC_CREFDESCRIPTION", "EAN_FROM_MELI", "PC", "CATEGORIA", "ITEM_TYPE", "NANKEY_ORIGINAL"}
COLS_BASE = [
    "PERIODOS", "CB_RAW", "SEQ", "TYPE_CB", "ID_CADENA", "UNIDADES", "VTS_VALOR",
    "TRANSACCIONES", "NANKEY_ORIGINAL", "AC_CREFDESCRIPTION", "AC_CREFDEPTCODE",
    "AC_CREFDEPTDESCRIPTION", "EAN_FROM_MELI",
]

SQL_ITEM_TYPE = """
    CASE
        WHEN REGEXP_MATCHES(TRIM(COALESCE(CAST(PC AS VARCHAR), '')), '^[0-9]+')
         AND NOT REGEXP_MATCHES(TRIM(COALESCE(CAST(PC AS VARCHAR), '')), '^(9{4,}|0{4,})([^0-9]|$)')
         AND UPPER(COALESCE(CAST(PC AS VARCHAR), '')) NOT LIKE '%CONSOLIDADO%'
         AND UPPER(COALESCE(CAST(PC AS VARCHAR), '')) NOT LIKE '%CONSOLIDATED%'
         AND UPPER(COALESCE(CAST(PC AS VARCHAR), '')) NOT LIKE '%OUT MARKET%'
         AND UPPER(COALESCE(CAST(PC AS VARCHAR), '')) NOT LIKE '%(OUT)%'
         AND UPPER(TRIM(COALESCE(CAST(PC AS VARCHAR), ''))) != 'SIN CLASIFICAR'
            THEN 'Standard'
        ELSE 'Consolidated'
    END
"""

_lotes = lambda lst, n=LOTE_IN: (lst[i : i + n] for i in range(0, len(lst), n))
_esc = lambda v: str(v).replace("'", "''")
_key = lambda v: "" if v is None or pd.isna(v) else (str(v).strip().lstrip("0") or str(v).strip())
_clean = lambda v: None if v is None or pd.isna(v) or not str(v).strip() else str(v).strip()


def _sql_txt(col: str) -> str:
    return (
        f"CASE WHEN {col} IS NULL OR LOWER(TRIM(CAST({col} AS VARCHAR))) IN ('', 'nan', 'none', '<na>') "
        f"THEN NULL ELSE TRIM(CAST({col} AS VARCHAR)) END"
    )


def _sql_norm_prev(tabla: str) -> str:
    return f"""
        SELECT
            {_sql_txt('PAIS')} AS PAIS,
            CAST(PERIODOS AS BIGINT) AS PERIODOS,
            {_sql_txt('UPC')} AS UPC,
            {_sql_txt('CB_RAW')} AS CB_RAW,
            {_sql_txt('SEQ')} AS SEQ,
            {_sql_txt('TYPE_CB')} AS TYPE_CB,
            {_sql_txt('ID_CADENA')} AS ID_CADENA,
            ROUND(CAST(UNIDADES AS DOUBLE), 2) AS UNIDADES,
            ROUND(CAST(VTS_VALOR AS DOUBLE), 2) AS VTS_VALOR,
            CAST(TRANSACCIONES AS BIGINT) AS TRANSACCIONES,
            CAST(NANKEY_ORIGINAL AS BIGINT) AS NANKEY_ORIGINAL,
            CAST(NANKEY AS BIGINT) AS NANKEY,
            CAST(COALESCE(RESCATADO_XCODES, FALSE) AS BOOLEAN) AS RESCATADO_XCODES,
            {_sql_txt('AC_CREFDESCRIPTION')} AS AC_CREFDESCRIPTION,
            {_sql_txt('AC_CREFDEPTCODE')} AS AC_CREFDEPTCODE,
            {_sql_txt('AC_CREFDEPTDESCRIPTION')} AS AC_CREFDEPTDESCRIPTION,
            {_sql_txt('EAN_FROM_MELI')} AS EAN_FROM_MELI,
            {_sql_txt('PC')} AS PC,
            {_sql_txt('CATEGORIA')} AS CATEGORIA,
            {SQL_ITEM_TYPE} AS ITEM_TYPE
        FROM {tabla}
    """


def _calc_item_type(pc) -> str:
    s = _clean(pc) or ""
    u = s.upper()
    if not s or u == "SIN CLASIFICAR":
        return "Consolidated"
    if re.match(r"^[0-9]+", s) and not re.match(r"^(9{4,}|0{4,})([^0-9]|$)", s):
        if not any(k in u for k in ("CONSOLIDADO", "CONSOLIDATED", "OUT MARKET", "(OUT)")):
            return "Standard"
    return "Consolidated"


def _sql_raw_sem(esquema: str, cadena: str, per: int) -> str:
    return f"""
        SELECT /*+ parallel(8) */
            R.NC_PERIODID AS PERIODOS, R.AC_CREF AS CB_RAW, TRIM(R.AC_CREF) AS CB_TRIM,
            R.AC_CREFSUFFIX AS SEQ, R.AC_CREFTYPE AS TYPE_CB, TRIM(R.AC_XCODEGR) AS ID_CADENA,
            NVL(R.F_NAN_KEY, -1) AS NANKEY_ORIGINAL,
            SUM(NVL(R.NC_SLOT1, 0)) AS UNIDADES, SUM(NVL(R.NC_SLOT2, 0)) AS VTS_VALOR,
            COUNT(*) AS TRANSACCIONES
        FROM {esquema}.RAWDATA R
        WHERE R.AC_XCODEGR = '{cadena}' AND R.NC_PERIODID = {per} AND NVL(R.NC_SLOT2, 0) > 0
        GROUP BY R.NC_PERIODID, R.AC_CREF, TRIM(R.AC_CREF), R.AC_CREFSUFFIX,
                 R.AC_CREFTYPE, TRIM(R.AC_XCODEGR), NVL(R.F_NAN_KEY, -1)
    """


def _esquema_ok(con, ruta: str) -> bool:
    try:
        cols = {
            r[0].upper()
            for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ruta.replace(os.sep, '/')}')").fetchall()
        }
        return REQ_COLS.issubset(cols)
    except Exception:
        return False


def _buscar_periodo_historial(con, pais: str, per: int) -> str | None:
    cands = sorted(
        glob.glob(os.path.join(DIR_HISTORIAL_ORACLE, pais, f"raw_{pais}_*_P{per}*.parquet")),
        key=os.path.getmtime,
        reverse=True,
    )
    for ruta in cands:
        if not _esquema_ok(con, ruta):
            continue
        sems, pmin, pmax, n, n_desc = con.execute(f"""
            SELECT COUNT(DISTINCT PERIODOS), MIN(PERIODOS), MAX(PERIODOS), COUNT(*),
                   COUNT(NULLIF(TRIM(CAST(AC_CREFDESCRIPTION AS VARCHAR)), ''))
            FROM read_parquet('{ruta.replace(os.sep, "/")}')
        """).fetchone()
        if sems == 1 and int(pmin) == per == int(pmax) and n > 0 and n_desc > 0:
            return ruta
    return None


def _precargar_desc_historial(con, pais: str, mapa: dict) -> int:
    archivos = [
        f.replace("\\", "/").replace("'", "''")
        for f in glob.glob(os.path.join(DIR_HISTORIAL_ORACLE, pais, "*.parquet"))
        if os.path.isfile(f) and _esquema_ok(con, f)
    ]
    if not archivos:
        return 0
    filas = con.execute(f"""
        SELECT __K__, R_DESC, R_DCODE, R_DDESC, R_EAN FROM (
            SELECT
                COALESCE(NULLIF(LTRIM(TRIM(CAST(CB_RAW AS VARCHAR)), '0'), ''), TRIM(CAST(CB_RAW AS VARCHAR))) AS __K__,
                NULLIF(TRIM(CAST(AC_CREFDESCRIPTION AS VARCHAR)), '') AS R_DESC,
                NULLIF(TRIM(CAST(AC_CREFDEPTCODE AS VARCHAR)), '') AS R_DCODE,
                NULLIF(TRIM(CAST(AC_CREFDEPTDESCRIPTION AS VARCHAR)), '') AS R_DDESC,
                NULLIF(TRIM(CAST(EAN_FROM_MELI AS VARCHAR)), '') AS R_EAN,
                TRY_CAST(PERIODOS AS BIGINT) AS PER
            FROM read_parquet([{", ".join(f"'{a}'" for a in archivos)}], union_by_name=true)
            WHERE NULLIF(TRIM(CAST(AC_CREFDESCRIPTION AS VARCHAR)), '') IS NOT NULL
              AND TRIM(COALESCE(CAST(CB_RAW AS VARCHAR), '')) != ''
        ) QUALIFY ROW_NUMBER() OVER (
            PARTITION BY __K__ ORDER BY CASE WHEN R_DDESC LIKE '%|%' THEN 0 ELSE 1 END, COALESCE(PER, 0) DESC
        ) = 1
    """).fetchall()
    nuevos = 0
    for k, d, dc, dd, ean in filas:
        if k and d and k not in mapa:
            mapa[k] = (d, dc, dd, ean)
            nuevos += 1
    return nuevos


def _guardar_cache_desc(pais: str, mapa: dict):
    os.makedirs(CACHE_CHARS_DIR, exist_ok=True)
    ruta = os.path.join(CACHE_CHARS_DIR, f"cache_descriptions_{pais}.parquet")
    df_c = pd.DataFrame(
        [(k, *v) for k, v in mapa.items() if v[0]],
        columns=["__K__", "R_DESC", "R_DCODE", "R_DDESC", "R_EAN"],
    )
    df_c.to_parquet(ruta + ".tmp", index=False, compression="zstd")
    os.replace(ruta + ".tmp", ruta)


def _guardar_parquet_estricto(con, df: pd.DataFrame, ruta_dst: str):
    tmp = ruta_dst + ".tmp"
    con.register("_df_save_t", df)
    try:
        con.execute(
            f"COPY ({_sql_norm_prev('_df_save_t')}) TO '{tmp.replace(os.sep, '/')}' "
            f"(FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    finally:
        con.unregister("_df_save_t")
    os.replace(tmp, ruta_dst)


def _consultar_semana_base(cur, con, esquema: str, cadena: str, batch: str, pais: str, per: int) -> tuple:
    raw_sql = _sql_raw_sem(esquema, cadena, per)

    # 1) Primario: BUFFERDETAIL (INNER JOIN con descripción obligatoria)
    cur.execute(
        f"SELECT /*+ parallel(8) */ 1 FROM {esquema}.BUFFERDETAIL "
        f"WHERE AC_LBATCHID = '{batch}' AND NC_PERIODID = {per} AND TRIM(AC_CREFDESCRIPTION) IS NOT NULL AND ROWNUM = 1"
    )
    if cur.fetchone():
        cur.execute(f"""
            WITH raw_sem AS ({raw_sql}),
            buf_sem AS (
                SELECT /*+ parallel(8) */
                    TRIM(AC_CREF) AS CB_TRIM, NC_PERIODID AS PERIODOS,
                    MAX(AC_CREFDESCRIPTION) AS AC_CREFDESCRIPTION,
                    MAX(AC_CREFDEPTCODE) AS AC_CREFDEPTCODE,
                    MAX(AC_CREFDEPTDESCRIPTION) AS AC_CREFDEPTDESCRIPTION,
                    MAX(AC_DECODERING_CODE) AS EAN_FROM_MELI
                FROM {esquema}.BUFFERDETAIL
                WHERE AC_LBATCHID = '{batch}' AND NC_PERIODID = {per} AND TRIM(AC_CREFDESCRIPTION) IS NOT NULL
                GROUP BY TRIM(AC_CREF), NC_PERIODID
            )
            SELECT r.PERIODOS, r.CB_RAW, r.SEQ, r.TYPE_CB, r.ID_CADENA,
                   r.UNIDADES, r.VTS_VALOR, r.TRANSACCIONES, r.NANKEY_ORIGINAL,
                   b.AC_CREFDESCRIPTION, b.AC_CREFDEPTCODE, b.AC_CREFDEPTDESCRIPTION, b.EAN_FROM_MELI
            FROM raw_sem r INNER JOIN buf_sem b ON r.CB_TRIM = b.CB_TRIM AND r.PERIODOS = b.PERIODOS
        """)
        rows = cur.fetchall()
        if rows:
            return pd.DataFrame(rows, columns=[d[0] for d in cur.description]), "BUFFERDETAIL"

    # 2) Fallback: RAWDATA + HISTORIAL_ORACLE + {esquema}.DESCRIPTIONS (INNER JOIN estricto)
    cur.execute(raw_sql)
    rows = cur.fetchall()
    if not rows:
        return pd.DataFrame(), f"{esquema}.DESCRIPTIONS"
    df_raw = pd.DataFrame(rows, columns=[d[0] for d in cur.description]).drop(columns=["CB_TRIM"])
    df_raw["__K__"] = df_raw["CB_RAW"].map(_key)

    ruta_cache = os.path.join(CACHE_CHARS_DIR, f"cache_descriptions_{pais}.parquet")
    mapa = {}
    if os.path.exists(ruta_cache):
        for r in pd.read_parquet(ruta_cache).itertuples(index=False):
            if _clean(r[1]):
                mapa[str(r[0])] = (_clean(r[1]), _clean(r[2]), _clean(r[3]), _clean(r[4]))
    de_hist = _precargar_desc_historial(con, pais, mapa)

    unicos = {k for k in df_raw["__K__"] if k}
    pend_vars = list(dict.fromkeys(
        v for cb in df_raw["CB_RAW"].dropna().astype(str).unique()
        if (k := _key(cb)) and k not in mapa
        for v in (cb, cb.strip(), k) if v
    ))
    n_pend = len(unicos - mapa.keys())
    print(
        f"\n  -> [FALLBACK {esquema}.DESCRIPTIONS] RAWDATA: {len(df_raw):,} filas ({len(unicos):,} SKUs) | "
        f"Local: {len(unicos) - n_pend:,} (+{de_hist:,} HIST) | Oracle: {n_pend:,}",
        flush=True,
    )

    if pend_vars:
        lotes = list(_lotes(pend_vars, LOTE_IN))
        t0, hits = time.time(), 0
        for idx, chunk in enumerate(lotes, 1):
            in_cbs = ",".join(f"'{_esc(c)}'" for c in chunk)
            cur.execute(f"""
                SELECT TRIM(AC_CREF),
                    MAX(AC_CREFDESCRIPTION) KEEP (DENSE_RANK FIRST ORDER BY CASE WHEN AC_CREFDEPTDESCRIPTION LIKE '%|%' THEN 0 ELSE 1 END, NVL(NC_PERIODINSERTED, 0) DESC),
                    MAX(AC_CREFDEPTCODE) KEEP (DENSE_RANK FIRST ORDER BY CASE WHEN AC_CREFDEPTDESCRIPTION LIKE '%|%' THEN 0 ELSE 1 END, CASE WHEN AC_CREFDEPTCODE IS NOT NULL THEN 0 ELSE 1 END, NVL(NC_PERIODINSERTED, 0) DESC),
                    MAX(AC_CREFDEPTDESCRIPTION) KEEP (DENSE_RANK FIRST ORDER BY CASE WHEN AC_CREFDEPTDESCRIPTION LIKE '%|%' THEN 0 ELSE 1 END, CASE WHEN AC_CREFDEPTDESCRIPTION IS NOT NULL THEN 0 ELSE 1 END, NVL(NC_PERIODINSERTED, 0) DESC),
                    MAX(AC_DECODERING_CODE) KEEP (DENSE_RANK FIRST ORDER BY CASE WHEN AC_CREFDEPTDESCRIPTION LIKE '%|%' THEN 0 ELSE 1 END, CASE WHEN AC_DECODERING_CODE IS NOT NULL THEN 0 ELSE 1 END, NVL(NC_PERIODINSERTED, 0) DESC)
                FROM {esquema}.DESCRIPTIONS
                WHERE AC_CREF IN ({in_cbs}) AND TRIM(AC_CREFDESCRIPTION) IS NOT NULL
                GROUP BY TRIM(AC_CREF)
            """)
            for k_raw, d, dc, dd, ean in cur.fetchall():
                kc, dv = _key(k_raw), _clean(d)
                if kc and dv and (kc not in mapa or (dd and "|" in str(dd))):
                    mapa[kc] = (dv, _clean(dc), _clean(dd), _clean(ean))
                    hits += 1
            if idx % CHECKPOINT_DESC_CADA == 0 or idx == len(lotes):
                _guardar_cache_desc(pais, mapa)
                dt = time.time() - t0
                eta = (len(lotes) - idx) / max(idx / max(dt, 0.1), 0.01)
                print(
                    f"     lote DESC {idx:,}/{len(lotes):,} ({idx/len(lotes)*100:.1f}%) | "
                    f"Con desc: {hits:,} | {dt:.1f}s | ETA: {eta:.0f}s",
                    flush=True,
                )
    elif de_hist:
        _guardar_cache_desc(pais, mapa)

    df_desc = pd.DataFrame(
        [(k, *mapa[k]) for k in unicos if k in mapa and mapa[k][0]],
        columns=["__K__", "AC_CREFDESCRIPTION", "AC_CREFDEPTCODE", "AC_CREFDEPTDESCRIPTION", "EAN_FROM_MELI"],
    )
    if df_desc.empty:
        return pd.DataFrame(), f"{esquema}.DESCRIPTIONS"
    df_out = df_raw.merge(df_desc, on="__K__", how="inner").drop(columns=["__K__"])
    print(
        f"  -> [FALLBACK {esquema}.DESCRIPTIONS] INNER JOIN: {len(df_out):,} filas "
        f"(descartadas sin desc: {len(df_raw) - len(df_out):,})",
        flush=True,
    )
    return df_out[COLS_BASE], f"{esquema}.DESCRIPTIONS"


def _rescatar_xcodes(cur, esquema: str, cadena: str, df: pd.DataFrame) -> pd.DataFrame:
    df["NANKEY_ORIGINAL"] = pd.to_numeric(df["NANKEY_ORIGINAL"], errors="coerce").fillna(-1).astype("int64")
    df["NANKEY"], df["RESCATADO_XCODES"] = df["NANKEY_ORIGINAL"].copy(), False
    mask_neg = df["NANKEY"] <= 0
    cbs = df.loc[mask_neg, "CB_RAW"].dropna().astype(str).unique().tolist()
    if not cbs:
        return df

    lotes = list(_lotes(list(dict.fromkeys(v for c in cbs for v in (c, c.strip()) if v)), LOTE_IN))
    print(f"  -> [XCODES] Rescatando {len(cbs):,} CBs únicos ({len(lotes):,} lotes)...", flush=True)
    rescate = {}
    for idx, chunk in enumerate(lotes, 1):
        in_cb = ",".join(f"'{_esc(c)}'" for c in chunk)
        cur.execute(f"""
            SELECT AC_CREF, F_XCI_NAN_KEY FROM (
                SELECT /*+ parallel(8) */ AC_CREF, F_XCI_NAN_KEY,
                       ROW_NUMBER() OVER (PARTITION BY TRIM(AC_CREF) ORDER BY NC_PERACTIVEFROM DESC, F_XCI_CREATION_DATE DESC) AS RN
                FROM {esquema}.XCODES
                WHERE AC_XCODEGR = '{cadena}' AND F_XCI_NAN_KEY > 0 AND AC_CREF IN ({in_cb})
            ) WHERE RN = 1
        """)
        for cb, nk in cur.fetchall():
            rescate[str(cb).strip()] = int(nk)
        if idx % 10 == 0 or idx == len(lotes):
            print(f"     lote XCODES {idx:,}/{len(lotes):,} ({len(rescate):,} rescatados)...", flush=True)

    if rescate:
        resc = df.loc[mask_neg, "CB_RAW"].astype(str).str.strip().map(rescate).dropna()
        df.loc[resc.index, "NANKEY"] = resc.astype("int64")
        df.loc[resc.index, "RESCATADO_XCODES"] = True

    print(
        f"  -> [XCODES] Rescatados: {int(df['RESCATADO_XCODES'].sum()):,} | "
        f"Siguen en -1: {int((df['NANKEY'] <= 0).sum()):,}",
        flush=True,
    )
    return df


def _enriquecer_chars(cur, esquema: str, pais: str, df: pd.DataFrame) -> pd.DataFrame:
    ruta = os.path.join(CACHE_CHARS_DIR, f"cache_chars_{pais}.json")
    cache = json.load(open(ruta, encoding="utf-8")) if os.path.exists(ruta) else {"id_pc": None, "id_cat": None, "mapa": {}}
    mapa, id_pc, id_cat = cache.get("mapa", {}), cache.get("id_pc"), cache.get("id_cat")

    if id_pc is None and id_cat is None:
        cur.execute(f"""
            SELECT NC_CHARID, UPPER(AC_CHARDESCRIPTION) FROM {esquema}.CHARS
            WHERE UPPER(AC_CHARDESCRIPTION) LIKE '%: PC' OR UPPER(AC_CHARDESCRIPTION) LIKE '%LOC 0001%PC%'
               OR UPPER(AC_CHARDESCRIPTION) LIKE '%300000%CATEGORIA%' OR UPPER(AC_CHARDESCRIPTION) LIKE '%ITM_CLASE_PRODUCTO%'
        """)
        for cid, desc in cur.fetchall():
            if id_pc is None and ("LOC 0001" in desc or desc.endswith(": PC")):
                id_pc = int(cid)
            if "300000" in desc and "CATEGORIA" in desc:
                id_cat = int(cid)
            elif id_cat is None and "ITM_CLASE_PRODUCTO" in desc:
                id_cat = int(cid)
        cache["id_pc"], cache["id_cat"] = id_pc, id_cat

    nks_ok = df.loc[df["NANKEY"] > 0, "NANKEY"].unique().tolist()
    pend = [int(nk) for nk in nks_ok if str(int(nk)) not in mapa]
    print(
        f"  -> [CHARS] NANKEYs: {len(nks_ok):,} | Caché: {len(nks_ok) - len(pend):,} | "
        f"Oracle: {len(pend):,} (PC={id_pc}, CAT={id_cat})",
        flush=True,
    )

    cids = [c for c in (id_pc, id_cat) if c is not None]
    if pend and cids:
        in_cids = ",".join(map(str, cids))
        for idx, chunk in enumerate(_lotes(pend), 1):
            cur.execute(f"""
                SELECT /*+ parallel(8) */ N.F_NCV_NAN_KEY,
                       MAX(CASE WHEN N.NC_CHARID = {id_pc or -1} THEN CV.AC_CHARVALUETAG END),
                       MAX(CASE WHEN N.NC_CHARID = {id_cat or -1} THEN CV.AC_CHARVALUETAG END)
                FROM {esquema}.NANCHARVALS N
                JOIN {esquema}.CHARVALS CV ON N.NC_CHARID = CV.NC_CHARID AND N.NC_CHARVALUEID = CV.NC_CHARVALUEID
                WHERE N.F_NCV_NAN_KEY IN ({",".join(map(str, chunk))}) AND N.NC_CHARID IN ({in_cids})
                GROUP BY N.F_NCV_NAN_KEY
            """)
            vistos = set()
            for nk, pc, cat in cur.fetchall():
                mapa[str(int(nk))] = [pc, cat]
                vistos.add(int(nk))
            for nk in chunk:
                if nk not in vistos:
                    mapa[str(nk)] = [None, None]
            if idx % 20 == 0:
                print(f"     lote CHARS {idx} OK...", flush=True)
        os.makedirs(CACHE_CHARS_DIR, exist_ok=True)
        cache["mapa"] = mapa
        with open(ruta + ".tmp", "w", encoding="utf-8") as f:
            json.dump(cache, f, ensure_ascii=False)
        os.replace(ruta + ".tmp", ruta)

    nks = df["NANKEY"].astype(str)
    df["PC"] = nks.map(lambda k: mapa.get(k, [None, None])[0])
    df["CATEGORIA"] = nks.map(lambda k: mapa.get(k, [None, None])[1])
    return df


def _reintentar_xcodes_df(cur, esquema: str, cadena: str, pais: str, df_h: pd.DataFrame) -> tuple[pd.DataFrame, int, int]:
    """
    Reintenta XCODES + CHARS sobre filas con NANKEY <= 0 y recalcula ITEM_TYPE en todo el DataFrame
    para auto-corregir cualquier 999999/CONSOLIDATED guardado previamente como Standard.
    Retorna (df_actualizado, n_rescatadas_xcodes, n_corregidas_item_type).
    """
    df_h = df_h.copy()
    df_h["NANKEY"] = pd.to_numeric(df_h["NANKEY"], errors="coerce").fillna(-1).astype("int64")
    for col in ("PC", "CATEGORIA", "ITEM_TYPE"):
        if col in df_h.columns:
            df_h[col] = df_h[col].astype("object")
    if "RESCATADO_XCODES" in df_h.columns:
        df_h["RESCATADO_XCODES"] = df_h["RESCATADO_XCODES"].fillna(False).astype(bool)

    n_resc = 0
    mask_neg = df_h["NANKEY"] <= 0
    if mask_neg.any():
        print(f"  -> [REINTENTO XCODES] {int(mask_neg.sum()):,} filas aún en -1 en checkpoint/historial...", flush=True)
        sub = _rescatar_xcodes(cur, esquema, cadena, df_h.loc[mask_neg, ["CB_RAW"]].assign(NANKEY_ORIGINAL=-1))
        idx_ok = sub.index[sub["NANKEY"] > 0]
        if len(idx_ok):
            sub_ok = _enriquecer_chars(cur, esquema, pais, sub.loc[idx_ok, ["NANKEY"]].copy())
            df_h.loc[idx_ok, "NANKEY"] = sub_ok["NANKEY"].astype("int64").values
            df_h.loc[idx_ok, "RESCATADO_XCODES"] = True
            df_h.loc[idx_ok, "PC"] = sub_ok["PC"].values
            df_h.loc[idx_ok, "CATEGORIA"] = sub_ok["CATEGORIA"].values
            n_resc = len(idx_ok)

    n_fix_it = 0
    if "PC" in df_h.columns:
        nuevo_it = df_h["PC"].map(_calc_item_type)
        if "ITEM_TYPE" in df_h.columns:
            n_fix_it = int((df_h["ITEM_TYPE"].fillna("").astype(str) != nuevo_it.astype(str)).sum())
        else:
            n_fix_it = len(df_h)
        if n_fix_it > 0:
            df_h["ITEM_TYPE"] = nuevo_it.values
            print(f"  -> [AUTO-FIX ITEM_TYPE] {n_fix_it:,} filas recalculadas (ej. 999999/CONSOLIDATED -> Consolidated).", flush=True)

    return df_h, n_resc, n_fix_it


def _reintentar_historial(con, cur, esquema: str, cadena: str, pais: str, ruta_pq: str) -> str:
    df_h = pd.read_parquet(ruta_pq)
    df_h, rescatadas, fix_it = _reintentar_xcodes_df(cur, esquema, cadena, pais, df_h)
    if not rescatadas and not fix_it:
        return ruta_pq

    ruta_act = ruta_parquet_semanal(pais, int(df_h["PERIODOS"].max()))
    _guardar_parquet_estricto(con, df_h, ruta_act)
    print(
        f"  -> [HISTORIAL ACTUALIZADO] XCODES=+{rescatadas:,} | Fix ITEM_TYPE={fix_it:,} -> {ruta_act}",
        flush=True,
    )
    return ruta_act


def _cerrar_resumen(con, tabla_sql: str, pais: str, ruta_v: str, out_leg: str, t0: float) -> tuple:
    filas, sems, max_p, _, neg_i, resc_x, neg_f, vta = con.execute(f"""
        SELECT COUNT(*), COUNT(DISTINCT PERIODOS), MAX(PERIODOS), MIN(PERIODOS),
               SUM(CASE WHEN NANKEY_ORIGINAL <= 0 THEN 1 ELSE 0 END),
               SUM(CASE WHEN RESCATADO_XCODES THEN 1 ELSE 0 END),
               SUM(CASE WHEN NANKEY <= 0 THEN 1 ELSE 0 END),
               ROUND(SUM(VTS_VALOR), 2)
        FROM {tabla_sql}
    """).fetchone()
    sem_act = periodo_a_semana(int(max_p))
    print(f"\n[OK {pais}] {sems} sem. | Activa: W{sem_act} (P{int(max_p)}) | {filas:,} filas | ${vta:,.2f} | {time.time() - t0:.1f}s")
    print(f"  * NANKEY: -1 Ini={neg_i:,} -> Resc XCODES={resc_x:,} -> Siguen -1={neg_f:,}")
    print(f"  * Parquet: {ruta_v} | {out_leg}", flush=True)
    return True, {
        "pais": pais, "semana_num": sem_act, "period_id": int(max_p),
        "ruta_parquet": ruta_v, "ruta_parquet_legacy": out_leg,
        "filas": int(filas), "neg1_inicial": int(neg_i),
        "rescatados_xcodes": int(resc_x), "neg1_final": int(neg_f),
        "venta_total": float(vta or 0.0),
    }


def extraer_datos_oracle(
    pais_cod: str = None, solo_ultima_semana: bool = SOLO_ULTIMA_SEMANA,
    usar_rango: bool = USAR_RANGO_SEMANAS, sem_inicio: int = SEMANA_INICIO,
    sem_fin: int = SEMANA_FIN, total_semanas_meta: int = TOTAL_SEMANAS_META,
):
    t0 = time.time()
    pais = (pais_cod or PAISES[0]).strip().upper()
    asegurar_directorios(pais)
    cfg = MAPA_PAIS_COMPLETO[pais]
    esquema, cadena, batch = cfg["esquema"], cfg["cadena"], cfg["batch"]
    out_leg = f"extraccionoracle{pais}.parquet"

    lim = max(int(total_semanas_meta), int(sem_fin) if (not solo_ultima_semana and usar_rango) else 0)
    semanas = [semana_a_periodo(w) for w in range(1, lim + 1)]
    print(f"\n=== EXTRACCIÓN {pais} ({esquema} | {cadena} | {batch}) | Techo W{lim} (P{semanas[-1]}) ===", flush=True)

    con = duckdb.connect()
    con.execute("PRAGMA threads = 8;")
    dfs_nuevos, dfs_previos, ruta_reusada = [], [], None

    dsn = f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
    with oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn) as conn:
        cur = conn.cursor()
        cur.arraysize = cur.prefetchrows = CHUNK_SIZE

        def _hay_raw(per):
            cur.execute(
                f"SELECT /*+ parallel(8) */ 1 FROM {esquema}.RAWDATA "
                f"WHERE AC_XCODEGR = '{cadena}' AND NC_PERIODID = {per} AND NVL(NC_SLOT2, 0) > 0 AND ROWNUM = 1"
            )
            return cur.fetchone() is not None

        if solo_ultima_semana:
            for idx in range(len(semanas) - 1, -1, -1):
                w, per, tw = idx + 1, semanas[idx], time.time()
                print(f"-> W{w} (P{per})...", end=" ", flush=True)
                if not _hay_raw(per):
                    print(f"[0 SKUs] ({time.time() - tw:.1f}s)", flush=True)
                    continue
                if hit := _buscar_periodo_historial(con, pais, per):
                    print(f"[REUTILIZADO HISTORIAL] {os.path.basename(hit)} ({time.time() - tw:.1f}s)", flush=True)
                    ruta_reusada = _reintentar_historial(con, cur, esquema, cadena, pais, hit)
                    break
                df_w, fuente = _consultar_semana_base(cur, con, esquema, cadena, batch, pais, per)
                if df_w.empty:
                    print(f"[0 filas con desc tras {fuente}] ({time.time() - tw:.1f}s)", flush=True)
                    continue
                print(f"[OK {fuente}] {len(df_w):,} filas ({time.time() - tw:.1f}s)", flush=True)
                dfs_nuevos.append(df_w)
                break
        else:
            sems_obj = (
                [(i + 1, semanas[i]) for i in range(max(1, int(sem_inicio)) - 1, min(len(semanas), int(sem_fin)))]
                if usar_rango
                else list(enumerate(semanas, 1))
            )
            per_sql = ",".join(str(p) for _, p in sems_obj)
            ya = set()
            if os.path.exists(out_leg) and _esquema_ok(con, out_leg):
                ya = {
                    int(r[0])
                    for r in con.execute(
                        f"SELECT DISTINCT PERIODOS FROM read_parquet('{out_leg}') WHERE PERIODOS IN ({per_sql})"
                    ).fetchall()
                }
                if ya:
                    print(f"-> [CHECKPOINT] Reutilizando {len(ya)}/{len(sems_obj)} semanas.", flush=True)
                    df_p = con.execute(
                        f"SELECT * FROM read_parquet('{out_leg}') WHERE PERIODOS IN ({per_sql})"
                    ).fetchdf()
                    df_p, n_resc, n_fix = _reintentar_xcodes_df(cur, esquema, cadena, pais, df_p)
                    if n_resc or n_fix:
                        print(f"  -> [CHECKPOINT ACTUALIZADO] XCODES=+{n_resc:,} | Fix ITEM_TYPE={n_fix:,}", flush=True)
                    dfs_previos.append(df_p)

            pend = [(w, p) for w, p in sems_obj if p not in ya]
            for i, (w, per) in enumerate(pend, 1):
                tw = time.time()
                print(f"[{i}/{len(pend)}] W{w} (P{per})...", end=" ", flush=True)
                if not _hay_raw(per):
                    print(f"[0 SKUs] ({time.time() - tw:.1f}s)", flush=True)
                    continue
                if hit := _buscar_periodo_historial(con, pais, per):
                    print(f"[REUTILIZADO HISTORIAL] {os.path.basename(hit)} ({time.time() - tw:.1f}s)", flush=True)
                    df_h = pd.read_parquet(hit)
                    df_h, n_resc, n_fix = _reintentar_xcodes_df(cur, esquema, cadena, pais, df_h)
                    if n_resc or n_fix:
                        print(f"  -> [HISTORIAL RECALCULADO] XCODES=+{n_resc:,} | Fix ITEM_TYPE={n_fix:,}", flush=True)
                    dfs_previos.append(df_h)
                    continue
                df_w, fuente = _consultar_semana_base(cur, con, esquema, cadena, batch, pais, per)
                if not df_w.empty:
                    dfs_nuevos.append(df_w)
                    print(f"[OK {fuente}] {len(df_w):,} filas ({time.time() - tw:.1f}s)", flush=True)
                else:
                    print(f"[0 filas tras {fuente}] ({time.time() - tw:.1f}s)", flush=True)

        df_new = (
            _enriquecer_chars(cur, esquema, pais, _rescatar_xcodes(cur, esquema, cadena, pd.concat(dfs_nuevos, ignore_index=True)))
            if dfs_nuevos
            else None
        )
        cur.close()

    if ruta_reusada:
        shutil.copy2(ruta_reusada, out_leg)
        res = _cerrar_resumen(con, f"read_parquet('{ruta_reusada.replace(os.sep, '/')}')", pais, ruta_reusada, out_leg, t0)
        con.close()
        return res

    df_previo = pd.concat(dfs_previos, ignore_index=True) if dfs_previos else None
    if df_new is None and (df_previo is None or df_previo.empty):
        print(f"[ALERTA] 0 registros encontrados para {pais}.", flush=True)
        con.close()
        return False, None

    tablas = []
    if df_previo is not None and not df_previo.empty:
        con.register("df_prev_t", df_previo)
        con.execute(f"CREATE OR REPLACE TABLE prev_norm AS {_sql_norm_prev('df_prev_t')};")
        tablas.append("SELECT * FROM prev_norm")
    if df_new is not None:
        con.register("df_new_t", df_new)
        con.execute(f"""
            CREATE OR REPLACE TABLE new_norm AS
            SELECT '{pais}' AS PAIS, CAST(PERIODOS AS BIGINT) AS PERIODOS,
                   LPAD(REGEXP_REPLACE(COALESCE(TRIM(CAST(CB_RAW AS VARCHAR)), '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0') AS UPC,
                   TRIM(CAST(CB_RAW AS VARCHAR)) AS CB_RAW, CAST(SEQ AS VARCHAR) AS SEQ,
                   CAST(TYPE_CB AS VARCHAR) AS TYPE_CB, TRIM(CAST(ID_CADENA AS VARCHAR)) AS ID_CADENA,
                   ROUND(CAST(UNIDADES AS DOUBLE), 2) AS UNIDADES, ROUND(CAST(VTS_VALOR AS DOUBLE), 2) AS VTS_VALOR,
                   CAST(TRANSACCIONES AS BIGINT) AS TRANSACCIONES, CAST(NANKEY_ORIGINAL AS BIGINT) AS NANKEY_ORIGINAL,
                   CAST(NANKEY AS BIGINT) AS NANKEY, CAST(RESCATADO_XCODES AS BOOLEAN) AS RESCATADO_XCODES,
                   {_sql_txt('AC_CREFDESCRIPTION')} AS AC_CREFDESCRIPTION,
                   {_sql_txt('AC_CREFDEPTCODE')} AS AC_CREFDEPTCODE,
                   {_sql_txt('AC_CREFDEPTDESCRIPTION')} AS AC_CREFDEPTDESCRIPTION,
                   {_sql_txt('EAN_FROM_MELI')} AS EAN_FROM_MELI,
                   {_sql_txt('PC')} AS PC,
                   {_sql_txt('CATEGORIA')} AS CATEGORIA,
                   {SQL_ITEM_TYPE} AS ITEM_TYPE
            FROM df_new_t
        """)
        tablas.append("SELECT * FROM new_norm")

    con.execute(f"CREATE OR REPLACE TABLE extraccion_final AS {' UNION ALL '.join(tablas)};")
    max_p, min_p = con.execute("SELECT MAX(PERIODOS), MIN(PERIODOS) FROM extraccion_final").fetchone()
    tag_act = etiqueta_semana_anual(int(max_p))
    tag = (
        f"{tag_act}_P{int(max_p)}"
        if (solo_ultima_semana or int(min_p) == int(max_p))
        else f"{etiqueta_semana_anual(int(min_p))}-{tag_act}_P{int(max_p)}"
    )

    ruta_v = ruta_parquet_semanal(pais, int(max_p), tag_modo=tag)
    con.execute(f"COPY extraccion_final TO '{ruta_v.replace(os.sep, '/')}' (FORMAT PARQUET, COMPRESSION ZSTD);")
    con.execute(f"COPY extraccion_final TO '{out_leg}' (FORMAT PARQUET, COMPRESSION ZSTD);")
    res = _cerrar_resumen(con, "extraccion_final", pais, ruta_v, out_leg, t0)
    con.close()
    return res


if __name__ == "__main__":
    for p in ([PAISES] if isinstance(PAISES, str) else PAISES):
        extraer_datos_oracle(pais_cod=p.strip().upper())