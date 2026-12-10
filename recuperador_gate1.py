# -*- coding: utf-8 -*-
"""
RECUPERADOR GENÉRICO BAU PARA GATE 1 (CUALQUIER PAÍS)
- Detecta países en STAND_BY_GATE1 en estado_pipeline.json (o los pasados por CLI: python recuperar_gate1.py ARG URY).
- Lee el archivo GATE1_NANKEY_MENOS1_* editado directo desde el servidor (GATES_REPORTES/{PAIS}/).
- Tolera CSV (, o ; / UTF-8 o Latin-1) y XLSX, e incluye respaldo si Excel corrompió UPC a notación científica (4.15E+09).
- Inyecta los NANKEY > 0 en el Parquet de HISTORIAL_ORACLE/{PAIS}/, consulta PC/CATEGORIA en Oracle y recalcula ITEM_TYPE.
- Re-ejecuta gatevalidator (Gate 1 -> Gate 2 -> CSV Nuevo RR29 en servidor -> APROBADO en estado_pipeline.json).
"""

import glob
import os
import re
import shutil
import sys
import time

import oracledb
import pandas as pd

from config import (
    MAPA_PAIS_ORACLE,
    ORACLE_HOST,
    ORACLE_PASSWORD,
    ORACLE_PORT,
    ORACLE_SERVICE,
    ORACLE_USER,
)
from ext_oracle_data import _enriquecer_chars
from state_manager import cargar_estado

try:
    from gatevalidator import ejecutar_gates_fase1
except ImportError:
    from gates_validator import ejecutar_gates_fase1

RUTA_SERVIDOR_GATES = r"\\10.7.75.72\NEWPlat\Data RAW PC146 Perecederos\BAU MELI\GATES_REPORTES"


def _norm_key(val) -> str:
    if val is None or pd.isna(val):
        return ""
    s = str(val).strip().upper()
    if "E+" in s or "E-" in s:
        return ""  # Ignorar si Excel lo truncó a notación científica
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

    # CSV: probar combinaciones de encoding y separador (, o ; por Excel en español)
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


def recuperar_pais(pais: str, info_f1: dict, cur) -> None:
    t0 = time.time()
    pais = pais.strip().upper()
    iso2 = MAPA_PAIS_ORACLE.get(pais, pais[:2])
    esquema = f"VLDSYS_{iso2}"
    period_id = int(info_f1["period_id"])
    ruta_pq = info_f1["ruta_parquet"]

    if not os.path.exists(ruta_pq):
        raise FileNotFoundError(f"No existe el Parquet de Fase 1 para {pais}: {ruta_pq}")

    ruta_g1 = _buscar_archivo_gate1(pais, period_id)
    print("\n" + "=" * 85)
    print(f"RECUPERACIÓN GATE 1: {pais} | P{period_id} ({esquema})")
    print(f"  -> Parquet Fase 1 : {ruta_pq}")
    print(f"  -> Gate 1 editado : {ruta_g1}")
    print("=" * 85, flush=True)

    df_g1 = _leer_gate1(ruta_g1)
    cols_g1 = {str(c).strip().upper(): c for c in df_g1.columns}

    # Priorizar columna 'NANKEY' exacta (evita confundir con NANKEY_ORIGINAL)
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

    # Construir mapas de búsqueda (Nivel 1: UPC exacto | Nivel 2: firma transaccional | Nivel 3: venta+unidades)
    mapa_upc = {}
    mapa_firma_full = {}
    mapa_firma_vta = {}
    validos_g1 = 0

    for _, r in df_g1.iterrows():
        nk = _parse_nankey_valido(r[col_nk])
        if nk is None:
            continue
        validos_g1 += 1

        if col_upc:
            k = _norm_key(r[col_upc])
            if k:
                mapa_upc[k] = nk

        cad = str(r[col_cad]).strip().upper() if col_cad and pd.notna(r[col_cad]) else ""
        uni = int(round(float(r[col_uni]))) if col_uni and pd.notna(r[col_uni]) else 0
        vta = round(float(r[col_vta]), 2) if col_vta and pd.notna(r[col_vta]) else 0.0
        trx = int(round(float(r[col_trx]))) if col_trx and pd.notna(r[col_trx]) else 0
        dsc = _norm_txt(r[col_dsc]) if col_dsc else ""

        mapa_firma_full[(cad, uni, vta, trx, dsc)] = nk
        mapa_firma_vta[(cad, uni, vta, trx)] = nk

    print(f"  -> Filas en Gate 1 con NANKEY > 0: {validos_g1:,} / {len(df_g1):,}", flush=True)
    if validos_g1 == 0:
        print(f"  [AVISO] Ninguna fila trae NANKEY > 0 todavía en '{os.path.basename(ruta_g1)}'. Omitiendo {pais}.")
        return

    df_pq = pd.read_parquet(ruta_pq)
    df_pq["NANKEY"] = pd.to_numeric(df_pq["NANKEY"], errors="coerce").fillna(-1).astype("int64")

    idx_neg = df_pq.index[df_pq["NANKEY"] <= 0].tolist()
    print(f"  -> Filas en -1 dentro del Parquet : {len(idx_neg):,}", flush=True)

    inyectados_idx = []
    inyectados_nk = []
    via_upc, via_firma = 0, 0

    for idx in idx_neg:
        row = df_pq.loc[idx]
        nk = None

        k_pq = _norm_key(row.get("UPC"))
        if k_pq and k_pq in mapa_upc:
            nk = mapa_upc[k_pq]
            via_upc += 1
        else:
            cad = str(row.get("ID_CADENA", "")).strip().upper()
            uni = int(round(float(row.get("UNIDADES", 0) or 0)))
            vta = round(float(row.get("VTS_VALOR", 0.0) or 0.0), 2)
            trx = int(round(float(row.get("TRANSACCIONES", 0) or 0)))
            dsc = _norm_txt(row.get("AC_CREFDESCRIPTION", ""))

            nk = mapa_firma_full.get((cad, uni, vta, trx, dsc)) or mapa_firma_vta.get((cad, uni, vta, trx))
            if nk is not None:
                via_firma += 1

        if nk is not None:
            inyectados_idx.append(idx)
            inyectados_nk.append(nk)

    if not inyectados_idx:
        print(f"  [ERROR] No hubo match entre el Gate 1 y las filas -1 de {pais}. Revisa el archivo.")
        return

    df_pq.loc[inyectados_idx, "NANKEY"] = inyectados_nk
    if "RESCATADO_XCODES" in df_pq.columns:
        df_pq.loc[inyectados_idx, "RESCATADO_XCODES"] = True

    # Consultar PC y CATEGORIA en Oracle solo para los recién inyectados (segundos)
    sub_df = df_pq.loc[inyectados_idx, ["NANKEY"]].copy()
    sub_df = _enriquecer_chars(cur, esquema, pais, sub_df)
    df_pq.loc[inyectados_idx, "PC"] = sub_df["PC"].values
    df_pq.loc[inyectados_idx, "CATEGORIA"] = sub_df["CATEGORIA"].values
    df_pq.loc[inyectados_idx, "ITEM_TYPE"] = df_pq.loc[inyectados_idx, "PC"].map(_calc_item_type)

    restantes = int((df_pq["NANKEY"] <= 0).sum())
    print(
        f"  -> [INYECCIÓN OK] Rescatados: {len(inyectados_idx):,} "
        f"(por UPC: {via_upc:,} | por firma Excel-safe: {via_firma:,}) | Restantes en -1: {restantes:,}",
        flush=True,
    )

    # Guardar Parquet actualizado en HISTORIAL_ORACLE y refrescar copia activa
    tmp_pq = ruta_pq + ".tmp"
    df_pq.to_parquet(tmp_pq, index=False, compression="zstd")
    os.replace(tmp_pq, ruta_pq)
    shutil.copy2(ruta_pq, f"extraccionoracle{pais}.parquet")

    # Re-correr Gate 1 + Gate 2 + Exportación de Nuevo RR29 CSV al servidor + APROBADO
    aprobado, estatus, _ = ejecutar_gates_fase1(
        pais=pais,
        period_id=period_id,
        ruta_wknew=ruta_pq,
        exportar_csv_sam=True,
    )
    print(f"  -> Cierre {pais} en {time.time() - t0:.1f}s | Estatus final: {estatus} (aprobado={aprobado})")


def main():
    estado = cargar_estado()
    args = [a.strip().upper() for a in sys.argv[1:] if a.strip()]

    pendientes = {}
    for pais, data in estado.items():
        if not isinstance(data, dict):
            continue
        f1 = data.get("ultima_ejecucion_fase1") or {}
        if args:
            if pais in args and f1:
                pendientes[pais] = f1
        elif f1.get("estatus") == "STAND_BY_GATE1":
            pendientes[pais] = f1

    if not pendientes:
        print("[OK] No hay países en STAND_BY_GATE1 pendientes de recuperar.")
        return

    print(f"Países a recuperar de Gate 1: {list(pendientes.keys())}", flush=True)
    dsn = f"{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"
    with oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn) as conn:
        cur = conn.cursor()
        cur.arraysize = 10000
        for pais, info_f1 in pendientes.items():
            try:
                recuperar_pais(pais, info_f1, cur)
            except Exception as e:
                print(f"[ERROR {pais}] {e}")
        cur.close()


if __name__ == "__main__":
    main()