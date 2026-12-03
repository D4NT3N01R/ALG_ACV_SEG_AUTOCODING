# -*- coding: utf-8 -*-
"""RESCATE ESCALABLE 100% PARAMETRIZADO POR config.py (RAWDATA + BUFFERDETAIL + XCODES + CHARS)"""
import csv, time
import oracledb
import pandas as pd
from config import (
    ORACLE_HOST, ORACLE_PASSWORD, ORACLE_PORT, ORACLE_SERVICE, ORACLE_USER,
    PAISES, MAPA_PAIS_ORACLE, SOLO_ULTIMA_SEMANA, TOTAL_SEMANAS_META,
    USAR_RANGO_SEMANAS, SEMANA_INICIO, SEMANA_FIN
)

MAPA_MELI = {
    "AR": {"cadena": "AR435", "batch": "PSCARMELITLOG"},
    "BR": {"cadena": "BR959", "batch": "PSCBRMELITLOG"},
    "CL": {"cadena": "CL370", "batch": "PSCCLMELITLOG"},
    "CO": {"cadena": "CO370", "batch": "PSCCOMELITLOG"},
    "MX": {"cadena": "MX419", "batch": "PSCMXMELITLOG"},
    "PE": {"cadena": "PE370", "batch": "PSCPEMELITLOG"},
    "UY": {"cadena": "UY370", "batch": "PSCUYMELITLOG"},
}
PERIODO_SEMANA_1 = 2348  # W1 2025 = 2348 -> W86 = 2433 -> W98 = 2445

def lotes(lista, n=900):
    for i in range(0, len(lista), n):
        yield lista[i:i + n]

def resolver_char_ids(cur, esquema):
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

def consultar_base(cur, esquema, cadena, batch, periodos):
    in_per = ",".join(str(p) for p in periodos)
    cur.execute(f"""
        WITH raw_sem AS (
            SELECT /*+ parallel(8) */
                R.NC_PERIODID AS PERIODO, R.AC_CREF AS CB, R.AC_CREFSUFFIX AS SEQ,
                R.AC_CREFTYPE AS TYPE_CB, R.AC_XCODEGR AS CADENA, R.F_NAN_KEY AS NANKEY,
                SUM(NVL(R.NC_SLOT1, 0)) AS UNIDADES, SUM(NVL(R.NC_SLOT2, 0)) AS VENTAS
            FROM {esquema}.RAWDATA R
            WHERE R.AC_XCODEGR = '{cadena}' AND R.NC_PERIODID IN ({in_per})
            GROUP BY R.NC_PERIODID, R.AC_CREF, R.AC_CREFSUFFIX, R.AC_CREFTYPE, R.AC_XCODEGR, R.F_NAN_KEY
        ),
        buf_sem AS (
            SELECT /*+ parallel(8) */
                B.AC_CREF AS CB, B.NC_PERIODID AS PERIODO,
                MAX(B.AC_CREFDESCRIPTION) AS AC_CREFDESCRIPTION,
                MAX(B.AC_CREFDEPTCODE) AS AC_CREFDEPTCODE,
                MAX(B.AC_CREFDEPTDESCRIPTION) AS AC_CREFDEPTDESCRIPTION
            FROM {esquema}.BUFFERDETAIL B
            WHERE B.AC_LBATCHID = '{batch}' AND B.NC_PERIODID IN ({in_per})
            GROUP BY B.AC_CREF, B.NC_PERIODID
        )
        SELECT r.PERIODO, r.CB, r.SEQ, r.TYPE_CB, r.CADENA, r.UNIDADES, r.VENTAS, r.NANKEY,
               b.AC_CREFDESCRIPTION, b.AC_CREFDEPTCODE, b.AC_CREFDEPTDESCRIPTION
        FROM raw_sem r
        INNER JOIN buf_sem b ON r.CB = b.CB AND r.PERIODO = b.PERIODO
    """)
    return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])

def procesar_pais(cur, pais):
    t0 = time.time()
    iso2 = MAPA_PAIS_ORACLE.get(pais, pais[:2])
    esquema, cadena, batch = f"VLDSYS_{iso2}", MAPA_MELI[iso2]["cadena"], MAPA_MELI[iso2]["batch"]

    # 1) Resolver periodos según config.py
    if SOLO_ULTIMA_SEMANA:
        df, tag = pd.DataFrame(), ""
        for w in range(TOTAL_SEMANAS_META, 0, -1):
            per = PERIODO_SEMANA_1 + w - 1
            df = consultar_base(cur, esquema, cadena, batch, [per])
            if not df.empty:
                tag = f"W{w}_{per}"
                break
    else:
        w_ini = SEMANA_INICIO if USAR_RANGO_SEMANAS else 1
        w_fin = SEMANA_FIN if USAR_RANGO_SEMANAS else TOTAL_SEMANAS_META
        periodos = [PERIODO_SEMANA_1 + w - 1 for w in range(w_ini, w_fin + 1)]
        df = consultar_base(cur, esquema, cadena, batch, periodos)
        tag = f"W{w_ini}-W{w_fin}"

    if df.empty:
        print(f"[{pais}] 0 filas encontradas en {esquema}.")
        return

    df["NANKEY"] = pd.to_numeric(df["NANKEY"], errors="coerce").fillna(-1).astype("int64")
    neg_ini = int((df["NANKEY"] <= 0).sum())

    # 2) Rescate XCODES solo para NANKEY <= 0
    cbs_neg = df.loc[df["NANKEY"] <= 0, "CB"].dropna().unique().tolist()
    rescate_x = {}
    for chunk in lotes(cbs_neg):
        in_cb = ",".join(f"'{str(c).replace(chr(39), chr(39)*2)}'" for c in chunk)
        cur.execute(f"""
            SELECT AC_CREF, F_XCI_NAN_KEY FROM (
                SELECT AC_CREF, F_XCI_NAN_KEY,
                       ROW_NUMBER() OVER (PARTITION BY AC_CREF ORDER BY NC_PERACTIVEFROM DESC, F_XCI_CREATION_DATE DESC) AS RN
                FROM {esquema}.XCODES
                WHERE AC_XCODEGR = '{cadena}' AND F_XCI_NAN_KEY > 0 AND AC_CREF IN ({in_cb})
            ) WHERE RN = 1
        """)
        for cb, nk in cur.fetchall():
            rescate_x[cb] = int(nk)

    mask_neg = df["NANKEY"] <= 0
    df["RESCATADO_XCODES"] = False
    resc = df.loc[mask_neg, "CB"].map(rescate_x)
    ok = resc.notna()
    df.loc[resc[ok].index, "NANKEY"] = resc[ok].astype("int64")
    df.loc[resc[ok].index, "RESCATADO_XCODES"] = True

    # 3) PC y CATEGORIA dinámico por NC_CHARID
    id_pc, id_cat = resolver_char_ids(cur, esquema)
    char_ids = [c for c in (id_pc, id_cat) if c is not None]
    mapa_chars = {}
    if char_ids:
        in_cids = ",".join(str(c) for c in char_ids)
        for chunk in lotes(df.loc[df["NANKEY"] > 0, "NANKEY"].unique().tolist()):
            in_nk = ",".join(str(x) for x in chunk)
            cur.execute(f"""
                SELECT N.F_NCV_NAN_KEY,
                       MAX(CASE WHEN N.NC_CHARID = {id_pc or -1} THEN CV.AC_CHARVALUETAG END),
                       MAX(CASE WHEN N.NC_CHARID = {id_cat or -1} THEN CV.AC_CHARVALUETAG END)
                FROM {esquema}.NANCHARVALS N
                JOIN {esquema}.CHARVALS CV ON N.NC_CHARID = CV.NC_CHARID AND N.NC_CHARVALUEID = CV.NC_CHARVALUEID
                WHERE N.F_NCV_NAN_KEY IN ({in_nk}) AND N.NC_CHARID IN ({in_cids})
                GROUP BY N.F_NCV_NAN_KEY
            """)
            for nk, pc, cat in cur.fetchall():
                mapa_chars[int(nk)] = (pc, cat)

    df["PC"] = df["NANKEY"].map(lambda x: mapa_chars.get(x, (None, None))[0])
    df["CATEGORIA"] = df["NANKEY"].map(lambda x: mapa_chars.get(x, (None, None))[1])

    out_full = f"test_{pais}_{tag}_completo.csv"
    out_neg1 = f"test_{pais}_{tag}_siguen_en_menos1.csv"
    df_neg = df[df["NANKEY"] <= 0]
    df.to_csv(out_full, index=False, encoding="utf-8-sig", quoting=csv.QUOTE_MINIMAL)
    df_neg.to_csv(out_neg1, index=False, encoding="utf-8-sig", quoting=csv.QUOTE_MINIMAL)

    print(f"[{pais} | {tag}] {time.time()-t0:.1f}s | Filas: {len(df):,} | -1 Ini: {neg_ini:,} -> Resc XCODES: {int(df['RESCATADO_XCODES'].sum()):,} -> Quedan -1: {len(df_neg):,} | CHAR_IDs: PC={id_pc}, CAT={id_cat}")

def main():
    dsn = f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
    with oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn) as conn:
        cur = conn.cursor()
        cur.arraysize = 50000
        for pais in PAISES:
            procesar_pais(cur, pais.strip().upper())
        cur.close()

if __name__ == "__main__":
    main()