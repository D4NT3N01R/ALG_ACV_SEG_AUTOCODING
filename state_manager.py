# -*- coding: utf-8 -*-
"""
GESTOR DE ESTADO, VERSIONADO DE PARQUETS Y TRAZABILIDAD SEMANAL (WKOLD vs WKNEW)
- Organiza salidas por país y NC_PERIODID + fecha de ejecución.
- Persiste en estado_pipeline.json qué semana está APROBADA, cuál está en STAND_BY
  y dónde vive el último snapshot del 90/90.
- Si no existe historial previo en JSON, busca automáticamente el Parquet o Excel
  anterior disponible en disco como respaldo.
"""

import glob
import json
import os
import re
from datetime import datetime
from config import (
    BASE_OUT_DIR,
    CACHE_CHARS_DIR,
    DIR_GATES_REPORTES,
    DIR_HISTORIAL_ORACLE,
    DIR_NUEVO_RR29,
    DIR_SNAPSHOTS_90,
    FILE_ESTADO_PIPELINE,
    calcular_semana_calendario,
    periodo_a_semana,
)


def asegurar_directorios(pais: str = None):
    """Crea la estructura limpia de carpetas del pipeline."""
    carpetas = [
        BASE_OUT_DIR,
        DIR_HISTORIAL_ORACLE,
        DIR_NUEVO_RR29,
        DIR_GATES_REPORTES,
        DIR_SNAPSHOTS_90,
        CACHE_CHARS_DIR,
    ]
    for c in carpetas:
        os.makedirs(c, exist_ok=True)
    if pais:
        p = pais.strip().upper()
        for base in (DIR_HISTORIAL_ORACLE, DIR_NUEVO_RR29, DIR_GATES_REPORTES, DIR_SNAPSHOTS_90):
            os.makedirs(os.path.join(base, p), exist_ok=True)


def cargar_estado() -> dict:
    if os.path.exists(FILE_ESTADO_PIPELINE):
        try:
            with open(FILE_ESTADO_PIPELINE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def guardar_estado(estado: dict):
    tmp = FILE_ESTADO_PIPELINE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(estado, f, indent=4, ensure_ascii=False)
    os.replace(tmp, FILE_ESTADO_PIPELINE)


def ruta_parquet_semanal(pais: str, period_id: int, tag_modo: str = None) -> str:
    """
    Genera nombre único y trazable por país, NC_PERIODID y fecha de ejecución.
    Ej: HISTORIAL_ORACLE/CHI/raw_CHI_W99_P2446_20261202.parquet
    """
    p = pais.strip().upper()
    asegurar_directorios(p)
    hoy_str = datetime.now().strftime("%Y%m%d")
    sem_num = periodo_a_semana(period_id)
    sufijo = tag_modo if tag_modo else f"W{sem_num}_P{period_id}"
    return os.path.join(DIR_HISTORIAL_ORACLE, p, f"raw_{p}_{sufijo}_{hoy_str}.parquet")


def ruta_nuevo_rr29(pais: str, period_id: int, ext: str = "parquet") -> str:
    p = pais.strip().upper()
    asegurar_directorios(p)
    hoy_str = datetime.now().strftime("%Y%m%d")
    sem_num = periodo_a_semana(period_id)
    return os.path.join(DIR_NUEVO_RR29, p, f"RR29_BUFF_{p}_W{sem_num}_P{period_id}_{hoy_str}.{ext}")


def ruta_reporte_gate(pais: str, period_id: int, gate_nombre: str, ext: str = "csv") -> str:
    p = pais.strip().upper()
    asegurar_directorios(p)
    hoy_str = datetime.now().strftime("%Y%m%d_%H%M")
    sem_num = periodo_a_semana(period_id)
    return os.path.join(DIR_GATES_REPORTES, p, f"{gate_nombre}_{p}_W{sem_num}_P{period_id}_{hoy_str}.{ext}")


def ruta_snapshot_90(pais: str, period_id: int) -> str:
    p = pais.strip().upper()
    asegurar_directorios(p)
    sem_num = periodo_a_semana(period_id)
    return os.path.join(DIR_SNAPSHOTS_90, p, f"snapshot90_{p}_W{sem_num}_P{period_id}.parquet")


def _extraer_period_de_nombre(ruta: str) -> int:
    m = re.search(r"_P(\d{4})", os.path.basename(ruta), re.IGNORECASE)
    return int(m.group(1)) if m else -1


def obtener_wkold_para_comparar(pais: str, period_actual: int) -> dict | None:
    """
    Devuelve la referencia del archivo WKOLD más reciente ANTERIOR a period_actual.
    Prioridad:
      1) Registro oficial en estado_pipeline.json (ultima_aprobada_fase1 o historial).
      2) Escaneo automático en HISTORIAL_ORACLE/{PAIS}/ filtrando P < period_actual.
    """
    p = pais.strip().upper()
    estado = cargar_estado()
    info_p = estado.get(p, {})

    # 1) Revisar última aprobada en JSON
    aprob = info_p.get("ultima_aprobada_fase1")
    if aprob and int(aprob.get("period_id", -1)) < int(period_actual):
        if aprob.get("ruta_parquet") and os.path.exists(aprob["ruta_parquet"]):
            return aprob

    # Revisar historial ordenado por period_id descendente
    hist = info_p.get("historial_fase1", [])
    candidatos_json = [
        h for h in hist
        if int(h.get("period_id", -1)) < int(period_actual)
        and h.get("estatus") == "APROBADO"
        and h.get("ruta_parquet")
        and os.path.exists(h["ruta_parquet"])
    ]
    if candidatos_json:
        candidatos_json.sort(key=lambda x: int(x["period_id"]), reverse=True)
        return candidatos_json[0]

    # 2) Fallback: buscar en carpeta HISTORIAL_ORACLE/{PAIS}
    patron = os.path.join(DIR_HISTORIAL_ORACLE, p, f"raw_{p}_*_P*.parquet")
    archivos = []
    for f in glob.glob(patron):
        pid = _extraer_period_de_nombre(f)
        if 0 < pid < int(period_actual):
            archivos.append((pid, os.path.getmtime(f), f))

    if archivos:
        archivos.sort(key=lambda x: (x[0], x[1]), reverse=True)
        pid_old, _, ruta_old = archivos[0]
        return {
            "period_id": pid_old,
            "semana_num": periodo_a_semana(pid_old),
            "ruta_parquet": ruta_old,
            "estatus": "DETECTADO_DISCO",
        }

    return None


def obtener_referencia_90_anterior(pais: str, period_actual: int = None) -> tuple:
    """
    Localiza el universo 90/90 de la semana pasada para el Gate 2.
    Retorna (tipo, ruta):
      - ('PARQUET', ruta_snapshot) si existe snapshot ligero de Fase 2.
      - ('EXCEL', ruta_excel)      respaldo con calamine al último Excel en PONDERACION_SALIDA.
      - (None, None)               si es la primera corrida histórica del país.
    """
    p = pais.strip().upper()
    estado = cargar_estado()
    snap = estado.get(p, {}).get("ultimo_snapshot_90")
    if snap and snap.get("ruta") and os.path.exists(snap["ruta"]):
        if period_actual is None or int(snap.get("period_id", -1)) < int(period_actual):
            return "PARQUET", snap["ruta"]

    # Buscar snapshots en disco
    patron_snap = os.path.join(DIR_SNAPSHOTS_90, p, f"snapshot90_{p}_*_P*.parquet")
    snaps = []
    for f in glob.glob(patron_snap):
        pid = _extraer_period_de_nombre(f)
        if period_actual is None or pid < int(period_actual):
            snaps.append((pid, os.path.getmtime(f), f))
    if snaps:
        snaps.sort(key=lambda x: (x[0], x[1]), reverse=True)
        return "PARQUET", snaps[0][2]

    # Respaldo: último Excel oficial en PONDERACION_SALIDA (lectura rápida con calamine)
    patron_xlsx = os.path.join(BASE_OUT_DIR, f"MELI_{p}_Auditoria_Autocoding_Final*.xlsx")
    excels = [f for f in glob.glob(patron_xlsx) if not os.path.basename(f).startswith("~$")]
    if excels:
        excels.sort(key=os.path.getmtime, reverse=True)
        return "EXCEL", excels[0]

    return None, None


def registrar_fase1(
    pais: str,
    period_id: int,
    ruta_parquet: str,
    estatus: str,
    ruta_rr29: str = None,
    detalle_gate: str = "",
):
    """Registra el resultado de Fase 1 ('APROBADO' o 'STAND_BY_GATE1' / 'STAND_BY_GATE2')."""
    p = pais.strip().upper()
    estado = cargar_estado()
    info_p = estado.setdefault(p, {"historial_fase1": []})

    registro = {
        "period_id": int(period_id),
        "semana_num": periodo_a_semana(period_id),
        "ruta_parquet": ruta_parquet,
        "ruta_rr29": ruta_rr29,
        "estatus": estatus,
        "detalle_gate": detalle_gate,
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }

    info_p["ultima_ejecucion_fase1"] = registro
    if estatus == "APROBADO":
        info_p["ultima_aprobada_fase1"] = registro
        # Actualizar o agregar al historial único por period_id
        hist = [h for h in info_p.get("historial_fase1", []) if int(h.get("period_id", -1)) != int(period_id)]
        hist.append(registro)
        info_p["historial_fase1"] = hist[-20:]  # Conservar últimas 20 semanas

    guardar_estado(estado)


def registrar_snapshot_90(pais: str, period_id: int, ruta_snap: str, ruta_excel: str):
    """Registra el snapshot oficial del 90/90 al cerrar Fase 2."""
    p = pais.strip().upper()
    estado = cargar_estado()
    info_p = estado.setdefault(p, {"historial_fase1": []})
    info_p["ultimo_snapshot_90"] = {
        "period_id": int(period_id),
        "semana_num": periodo_a_semana(period_id),
        "ruta": ruta_snap,
        "ruta_excel": ruta_excel,
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    guardar_estado(estado)


if __name__ == "__main__":
    sem, per = calcular_semana_calendario()
    print("=" * 70)
    print("VERIFICACIÓN DE STATE MANAGER Y CALENDARIO NIELSEN")
    print("=" * 70)
    print(f"Fecha sistema       : {datetime.now().strftime('%Y-%m-%d')}")
    print(f"Semana techo actual : W{sem} (NC_PERIODID = {per})")
    print(f"Semana cerrada est. : W{sem - 1} (NC_PERIODID = {per - 1})")
    asegurar_directorios("CHI")
    tipo_90, ruta_90 = obtener_referencia_90_anterior("CHI")
    print(f"Ref 90/90 detectada : {tipo_90} -> {ruta_90}")
    print("[OK] Cimientos listos.")