# -*- coding: utf-8 -*-
"""
RECUPERADOR GENÉRICO BAU PARA GATE 1 (CUALQUIER PAÍS)
- Acepta lista de países explícita (desde main.py o CLI: python recuperador_gate1.py ARG URY).
- Lee el archivo GATE1_NANKEY_MENOS1_* editado desde el servidor (GATES_REPORTES/{PAIS}/).
- Inyecta los NANKEY > 0 en HISTORIAL_ORACLE/{PAIS}/, enriquece PC/CATEGORIA en Oracle y recalcula ITEM_TYPE.
- Respaldo por firma SOLO si Excel corrompió el UPC a notación científica (E+); cero colisiones por venta/unidades.
- Si aún quedan -1 -> pregunta en CLI y, si se autoriza, exporta el CSV del Nuevo RR29 directo sin modificar gatevalidator.py.
"""

import glob
import os
import re
import shutil
import sys
import tempfile
import time

import duckdb
import oracledb
import pandas as pd

from config import (
    DIR_HISTORIAL_ORACLE,
    MAPA_PAIS_COMPLETO,
    MAPA_PAIS_ORACLE,
    ORACLE_HOST,
    ORACLE_PASSWORD,
    ORACLE_PORT,
    ORACLE_SERVICE,
    ORACLE_USER,
    ROOT_BAU_RED,
)
from ext_oracle_data import _enriquecer_chars
from state_manager import cargar_estado, registrar_fase1, ruta_nuevo_rr29

try:
    from gatevalidator import ejecutar_gates_fase1
except ImportError:
    from gates_validator import ejecutar_gates_fase1

RUTA_SERVIDOR_GATES = os.path.join(ROOT_BAU_RED, "GATES_REPORTES")


def _norm_key(val) -> str:
    if val is None or pd.isna(val):
        return ""
    s = str(val).strip().upper()
    if "E+" in s or "E-" in s:
        return ""
    s = re.sub(r"\.0$", "", s)
    s = re.sub(r"[^0-9A-Z]", "", s)
    s = re.sub(r"^0*ML[A-Z]", "", s)
    return s.lstrip("0")


def _norm_txt(val) -> str:
    if val is None or pd.isna(val):
        return ""
    return re.sub(r"\s+", " ", str(val).strip().upper())[:28]


def _calc_item_type(pc) -> str:
    if pc is None or pd.isna(pc):
        return "Consolidated"
    s = str(pc).strip()
    u = s.upper()
    if not s or u == "SIN CLASIFICAR":
        return "Consolidated"
    if re.match(r"^[0-9]+", s) and not re.match(r"^(9{4,}|0{4,})([^0-9]|$)", s):
        if not any(k in u for k in ("CONSOLIDADO", "CONSOLIDATED", "OUT MARKET", "(OUT)")):
            return "Standard"
    return "Consolidated"


def _buscar_archivo_gate1(pais: str, period_id: int) -> str:
    carpetas = [
        os.path.join(RUTA_SERVIDOR_GATES, pais),
        RUTA_SERVIDOR_GATES,
        os.path.join("GATES_REPORTES", pais),
    ]
    for d in carpetas:
        if not os.path.isdir(d):
            continue
        cands = []
        for ext in ("csv", "xlsx"):
            cands += glob.glob(os.path.join(d, f"GATE1_NANKEY_MENOS1_{pais}_*P{period_id}*.{ext}"))
        if not cands:
            for ext in ("csv", "xlsx"):
                cands += glob.glob(os.path.join(d, f"GATE1_NANKEY_MENOS1_{pais}_*.{ext}"))
        cands = [f for f in cands if os.path.isfile(f) and not os.path.basename(f).startswith("~$")]
        if cands:
            cands.sort(key=os.path.getmtime, reverse=True)
            return cands[0]
    raise FileNotFoundError(
        f"No se encontró archivo GATE1_NANKEY_MENOS1_{pais}_*P{period_id}* en '{RUTA_SERVIDOR_GATES}'."
    )


def _leer_gate1(ruta: str) -> pd.DataFrame:
    if ruta.lower().endswith(".xlsx"):
        try:
            return pd.read_excel(ruta, dtype=str, engine="calamine")
        except Exception:
            return pd.read_excel(ruta, dtype=str)

    last_err = None
    for enc in ("utf-8-sig", "latin-1", "cp1252"):
        for sep in (",", ";"):
            try:
                df = pd.read_csv(ruta, dtype=str, encoding=enc, sep=sep)
                if len(df.columns) >= 4:
                    return df
            except Exception as e:
                last_err = e
    raise RuntimeError(f"No se pudo leer '{ruta}': {last_err}")


def _parse_nankey_valido(val):
    if val is None or pd.isna(val):
        return None
    s = re.sub(r"[^0-9.-]", "", str(val).strip())
    if not s:
        return None
    try:
        n = int(float(s))
        return n if n > 0 else None
    except ValueError:
        return None


def _resolver_info_fase1(pais: str, estado: dict) -> dict | None:
    f1 = (estado.get(pais) or {}).get("ultima_ejecucion_fase1") or {}
    if f1.get("period_id") and f1.get("ruta_parquet") and os.path.exists(f1["ruta_parquet"]):
        return f1

    patron = os.path.join(DIR_HISTORIAL_ORACLE, pais, f"raw_{pais}_*_P*.parquet")
    cands = glob.glob(patron)
    if not cands:
        return None

    def _key(f):
        m = re.search(r"_P(\d{4})", os.path.basename(f), re.IGNORECASE)
        return (int(m.group(1)) if m else -1, os.path.getmtime(f))

    cands.sort(key=_key, reverse=True)
    ruta = cands[0]
    m = re.search(r"_P(\d{4})", os.path.basename(ruta), re.IGNORECASE)
    if not m:
        return None
    return {"period_id": int(m.group(1)), "ruta_parquet": ruta}


def _exportar_rr29_con_faltantes(pais: str, period_id: int, ruta_pq: str, restantes: int) -> str:
    iso2 = MAPA_PAIS_COMPLETO.get(pais, {}).get("iso2", pais[:2])
    mapa_nombre_pais = {
        "AR": "ARGENTINA", "BR": "BRAZIL", "CL": "CHILE",
        "CO": "COLOMBIA", "MX": "MEXICO", "PE": "PERU", "UY": "URUGUAY",
    }
    country_rr29 = mapa_nombre_pais.get(iso2, pais)
    proc_grp_desc = f"MELI 1P 3P ({iso2})"
    pq_sql = ruta_pq.replace("\\", "/")

    print("  -> [RR29 1/3] Generando CSV temporal en disco local...", flush=True)
    fd_tmp, tmp_csv = tempfile.mkstemp(suffix=".csv")
    os.close(fd_tmp)
    tmp_csv_sql = tmp_csv.replace("\\", "/")

    con = duckdb.connect()
    con.execute("PRAGMA threads = 8;")
    try:
        con.execute(f"""
            COPY (
                SELECT
                    UPC                                         AS "External Code",
                    NANKEY                                      AS "NAN Key",
                    '{country_rr29}'                            AS "Country",
                    COALESCE(ID_CADENA, '')                     AS "Processing Group Code",
                    '{proc_grp_desc}'                           AS "Processing Group Description",
                    COALESCE(PC, '')                            AS "PC/LPC",
                    COALESCE(AC_CREFDESCRIPTION, '')            AS "Best External Description",
                    COALESCE(AC_CREFDEPTCODE, '')               AS "Department Code",
                    COALESCE(AC_CREFDEPTDESCRIPTION, '')        AS "Department Description",
                    ''                                          AS "Supplier Description",
                    ROUND(VTS_VALOR / NULLIF(UNIDADES, 0), 2)   AS "Price",
                    COALESCE(EAN_FROM_MELI, '')                 AS "Predicted Barcode",
                    ITEM_TYPE                                   AS "Item Type"
                FROM read_parquet('{pq_sql}')
            ) TO '{tmp_csv_sql}' (HEADER, DELIMITER ',');
        """)
        tam_mb = os.path.getsize(tmp_csv) / (1024 * 1024)
        print(f"  -> [RR29 2/3] CSV listo ({tam_mb:.2f} MB). Subiendo a servidor...", flush=True)

        out_rr29_csv = ruta_nuevo_rr29(pais, period_id, ext="csv")
        t_cp = time.time()
        with open(tmp_csv, "rb") as f_src, open(out_rr29_csv, "wb") as f_dst:
            shutil.copyfileobj(f_src, f_dst, length=4 * 1024 * 1024)
        print(f"  -> [RR29 3/3] Subido en {time.time() - t_cp:.2f}s -> {out_rr29_csv}", flush=True)
    finally:
        con.close()
        if os.path.exists(tmp_csv):
            os.remove(tmp_csv)

    registrar_fase1(
        pais=pais,
        period_id=period_id,
        ruta_parquet=ruta_pq,
        estatus="APROBADO",
        ruta_rr29=out_rr29_csv,
        detalle_gate=f"EXPORTADO_CON_FALTANTES_G1={restantes}",
    )
    return out_rr29_csv


def recuperar_pais(pais: str, info_f1: dict, cur) -> tuple:
    t0 = time.time()
    pais = pais.strip().upper()
    iso2 = MAPA_PAIS_ORACLE.get(pais, pais[:2])
    esquema = f"VLDSYS_{iso2}"
    period_id = int(info_f1["period_id"])
    ruta_pq = info_f1["ruta_parquet"]

    if not os.path.exists(ruta_pq):
        raise FileNotFoundError(f"No existe el Parquet de Fase 1 para {pais}: {ruta_pq}")

    print("\n" + "=" * 85)
    print(f"RECUPERACIÓN GATE 1: {pais} | P{period_id} ({esquema})")
    print(f"  -> Parquet Fase 1 : {ruta_pq}")
    print("=" * 85, flush=True)
    df_pq = pd.read_parquet(ruta_pq)
    df_pq["NANKEY"] = pd.to_numeric(df_pq["NANKEY"], errors="coerce").fillna(-1).astype("int64")
    for col in ("PC", "CATEGORIA", "ITEM_TYPE"):
        if col in df_pq.columns:
            df_pq[col] = df_pq[col].astype("object")
    if "RESCATADO_XCODES" in df_pq.columns:
        df_pq["RESCATADO_XCODES"] = df_pq["RESCATADO_XCODES"].fillna(False).astype(bool)
    hubo_cambios = False

    try:
        ruta_g1 = _buscar_archivo_gate1(pais, period_id)
        print(f"  -> Gate 1 editado : {ruta_g1}", flush=True)
        df_g1 = _leer_gate1(ruta_g1)
    except FileNotFoundError as e:
        print(f"  [AVISO] {e}")
        df_g1 = pd.DataFrame()

    if not df_g1.empty:
        cols_g1 = {str(c).strip().upper(): c for c in df_g1.columns}
        col_nk = cols_g1.get("NANKEY") or next(
            (v for k, v in cols_g1.items() if "NANKEY" in k and "ORIG" not in k), None
        )
        col_upc = cols_g1.get("UPC") or next((v for k, v in cols_g1.items() if "SKU" in k or "UPC" in k), None)
        col_cad = cols_g1.get("ID_CADENA")
        col_uni = cols_g1.get("UNIDADES")
        col_vta = cols_g1.get("VTS_VALOR")
        col_trx = cols_g1.get("TRANSACCIONES")
        col_dsc = cols_g1.get("AC_CREFDESCRIPTION")

        if not col_nk:
            raise KeyError(f"No se encontró columna NANKEY en '{ruta_g1}'. Columnas: {list(df_g1.columns)}")

        mapa_upc = {}
        mapa_firma_cientifica = {}
        upcs_sin_nk = set()
        validos_g1 = 0

        for _, r in df_g1.iterrows():
            nk = _parse_nankey_valido(r[col_nk])
            upc_raw = str(r[col_upc]).strip().upper() if col_upc and pd.notna(r[col_upc]) else ""
            k = _norm_key(upc_raw)

            if nk is None:
                if k:
                    upcs_sin_nk.add(k)
                continue

            validos_g1 += 1
            if k:
                mapa_upc[k] = nk
            elif "E+" in upc_raw or "E-" in upc_raw:
                # Solo usar firma completa si Excel realmente corrompió el UPC a notación científica
                cad = str(r[col_cad]).strip().upper() if col_cad and pd.notna(r[col_cad]) else ""
                uni = int(round(float(r[col_uni]))) if col_uni and pd.notna(r[col_uni]) else 0
                vta = round(float(r[col_vta]), 2) if col_vta and pd.notna(r[col_vta]) else 0.0
                trx = int(round(float(r[col_trx]))) if col_trx and pd.notna(r[col_trx]) else 0
                dsc = _norm_txt(r[col_dsc]) if col_dsc else ""
                if dsc:
                    mapa_firma_cientifica[(cad, uni, vta, trx, dsc)] = nk

        upcs_sin_nk -= set(mapa_upc.keys())
        print(
            f"  -> Filas en Gate 1 con NANKEY > 0 : {validos_g1:,} / {len(df_g1):,} "
            f"(faltantes/N/A: {len(df_g1) - validos_g1:,})",
            flush=True,
        )

        # Limpiar posibles falsos positivos de corridas anteriores para UPCs que siguen en N/A
        if upcs_sin_nk:
            k_series = df_pq["UPC"].map(_norm_key)
            mask_rev = k_series.isin(upcs_sin_nk) & (df_pq["NANKEY"] > 0)
            n_rev = int(mask_rev.sum())
            if n_rev > 0:
                df_pq.loc[mask_rev, "NANKEY"] = -1
                if "PC" in df_pq.columns:
                    df_pq.loc[mask_rev, "PC"] = None
                if "CATEGORIA" in df_pq.columns:
                    df_pq.loc[mask_rev, "CATEGORIA"] = None
                if "ITEM_TYPE" in df_pq.columns:
                    df_pq.loc[mask_rev, "ITEM_TYPE"] = "Consolidated"
                if "RESCATADO_XCODES" in df_pq.columns:
                    df_pq.loc[mask_rev, "RESCATADO_XCODES"] = False
                hubo_cambios = True
                print(f"  -> [CORRECCIÓN] Revertidos {n_rev:,} falsos positivos previos a -1.", flush=True)

        idx_neg = df_pq.index[df_pq["NANKEY"] <= 0].tolist()
        print(f"  -> Filas en -1 dentro del Parquet : {len(idx_neg):,}", flush=True)

        if idx_neg and validos_g1 > 0:
            inyectados_idx, inyectados_nk = [], []
            via_upc, via_firma = 0, 0

            for idx in idx_neg:
                row = df_pq.loc[idx]
                nk = None
                k_pq = _norm_key(row.get("UPC"))
                if k_pq and k_pq in mapa_upc:
                    nk = mapa_upc[k_pq]
                    via_upc += 1
                elif mapa_firma_cientifica:
                    cad = str(row.get("ID_CADENA", "")).strip().upper()
                    uni = int(round(float(row.get("UNIDADES", 0) or 0)))
                    vta = round(float(row.get("VTS_VALOR", 0.0) or 0.0), 2)
                    trx = int(round(float(row.get("TRANSACCIONES", 0) or 0)))
                    dsc = _norm_txt(row.get("AC_CREFDESCRIPTION", ""))
                    nk = mapa_firma_cientifica.get((cad, uni, vta, trx, dsc))
                    if nk is not None:
                        via_firma += 1

                if nk is not None:
                    inyectados_idx.append(idx)
                    inyectados_nk.append(nk)

            if inyectados_idx:
                hubo_cambios = True
                df_pq.loc[inyectados_idx, "NANKEY"] = inyectados_nk
                if "RESCATADO_XCODES" in df_pq.columns:
                    df_pq.loc[inyectados_idx, "RESCATADO_XCODES"] = True

                sub_df = df_pq.loc[inyectados_idx, ["NANKEY"]].copy()
                sub_df = _enriquecer_chars(cur, esquema, pais, sub_df)
                df_pq.loc[inyectados_idx, "PC"] = sub_df["PC"].values
                df_pq.loc[inyectados_idx, "CATEGORIA"] = sub_df["CATEGORIA"].values
                df_pq.loc[inyectados_idx, "ITEM_TYPE"] = df_pq.loc[inyectados_idx, "PC"].map(_calc_item_type)

                print(
                    f"  -> [INYECCIÓN OK] Rescatados: {len(inyectados_idx):,} "
                    f"(por UPC: {via_upc:,} | por firma E+: {via_firma:,})",
                    flush=True,
                )

    restantes = int((df_pq["NANKEY"] <= 0).sum())
    print(f"  -> Restantes reales en -1         : {restantes:,}", flush=True)

    if hubo_cambios:
        tmp_pq = ruta_pq + ".tmp"
        df_pq.to_parquet(tmp_pq, index=False, compression="zstd")
        os.replace(tmp_pq, ruta_pq)
        shutil.copy2(ruta_pq, f"extraccionoracle{pais}.parquet")

    if restantes > 0:
        resp = input(
            f"\n  [!] Aún quedan {restantes:,} filas con NANKEY = -1 en {pais}.\n"
            f"      ¿Deseas exportar el CSV del Nuevo RR29 con estos faltantes de todas formas? [s/N]: "
        ).strip().upper()
        if resp in ("S", "SI", "Y", "YES"):
            out_csv = _exportar_rr29_con_faltantes(pais, period_id, ruta_pq, restantes)
            print(f"  -> [OK CON FALTANTES] {pais} cerrado en {time.time() - t0:.1f}s -> {out_csv}")
            return True, f"APROBADO (CON {restantes} FALTANTES)"

        print(f"  -> Operación detenida para {pais}. Se mantiene en STAND_BY_GATE1.")
        return False, "STAND_BY_GATE1"

    aprobado, estatus, _ = ejecutar_gates_fase1(
        pais=pais,
        period_id=period_id,
        ruta_wknew=ruta_pq,
    )
    print(f"  -> Cierre {pais} en {time.time() - t0:.1f}s | Estatus final: {estatus} (aprobado={aprobado})")
    return aprobado, estatus


def recuperar_gate1_paises(paises: list[str]) -> list[tuple]:
    estado = cargar_estado()
    paises_norm = [p.strip().upper() for p in paises if p and p.strip()]
    if not paises_norm:
        print("[AVISO] No se especificó ningún país para recuperar.")
        return []

    pendientes = {}
    for pais in paises_norm:
        info = _resolver_info_fase1(pais, estado)
        if not info:
            print(f"[OMITIDO {pais}] No se encontró Parquet ni registro de Fase 1.")
            continue
        pendientes[pais] = info

    if not pendientes:
        return []

    resultados = []
    print(f"Países a recuperar de Gate 1: {list(pendientes.keys())}", flush=True)
    dsn = f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
    with oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn) as conn:
        cur = conn.cursor()
        cur.arraysize = 10000
        for pais, info_f1 in pendientes.items():
            try:
                _, estatus = recuperar_pais(pais, info_f1, cur)
                resultados.append((pais, f"P{info_f1['period_id']}", estatus))
            except Exception as e:
                print(f"[ERROR {pais}] {e}")
                resultados.append((pais, f"P{info_f1['period_id']}", f"ERROR: {e}"))
        cur.close()
    return resultados


def main():
    args = [a.strip().upper() for a in sys.argv[1:] if a.strip()]
    if not args:
        estado = cargar_estado()
        en_standby = [
            p for p, d in sorted(estado.items())
            if isinstance(d, dict) and (d.get("ultima_ejecucion_fase1") or {}).get("estatus") == "STAND_BY_GATE1"
        ]
        if en_standby:
            print(f"Países actualmente en STAND_BY_GATE1: {', '.join(en_standby)}")
        raw = input("Países a recuperar (ej: PER o ARG,URY) [Enter = cancelar]: ").strip().upper()
        if not raw:
            print("Operación cancelada.")
            return
        args = [p.strip() for p in raw.replace(" ", ",").split(",") if p.strip()]

    recuperar_gate1_paises(args)


if __name__ == "__main__":
    main()