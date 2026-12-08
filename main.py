# -*- coding: utf-8 -*-
"""
ORQUESTADOR CLI SEMI-AUTOMÁTICO V3 (2 FASES + GATES + SNAPSHOT 90/90 + COMP 12WKS)
- Fase 1 (Pre-Sam/Edwin): Extracción Oracle enriquecida -> Gate 1 (-1) -> Gate 2 (WKOLD vs WKNEW / 90-90) -> Nuevo RR29.
- Fase 2 (Post-Sam/Edwin): Integrador directo (sin CSV) -> duckdb_engine (sagrado) -> Excel + Snapshot 90/90 + Comp 12wks + HTML.
"""

import glob
import os
import re
import time
import duckdb

import duckdb_engine
import html_dashboard
from comparativo_12wks import comparar_semana_vs_12wks
from config import (
    BASE_OUT_DIR,
    DIR_HISTORIAL_ORACLE,
    PAISES,
    SEMANA_FIN,
    SEMANA_INICIO,
    TOTAL_SEMANAS_META,
    calcular_semana_calendario,
    periodo_a_semana,
)
from duckdb_engine import ACVDataEngine
from excel_builder import ExcelReportBuilder
from ext_oracle_data import extraer_datos_oracle
from integradoracv import integrar_acv
from state_manager import (
    asegurar_directorios,
    cargar_estado,
    registrar_snapshot_90,
    ruta_snapshot_90,
)

try:
    from gatevalidator import ejecutar_gates_fase1
except ImportError:
    from gates_validator import ejecutar_gates_fase1

TODOS_PAISES = ["ARG", "BRA", "CHI", "COL", "MEX", "PER", "URY"]


def _pedir_paises() -> list:
    default_str = ", ".join(PAISES)
    raw = input(
        f"\nPaíses a procesar [Enter = {default_str} | ej: PER,CHI | TODOS]: "
    ).strip().upper()
    if not raw:
        return [p.strip().upper() for p in PAISES]
    if raw in ("TODOS", "ALL", "7"):
        return TODOS_PAISES.copy()
    return [p.strip() for p in raw.replace(" ", ",").split(",") if p.strip()]


def _pedir_int(prompt: str, default: int) -> int:
    val = input(f"{prompt} [Enter = {default}]: ").strip()
    return int(val) if val.isdigit() else default


def _pedir_si_no(prompt: str, default_no: bool = True) -> bool:
    suf = "[s/N]" if default_no else "[S/n]"
    val = input(f"{prompt} {suf}: ").strip().upper()
    if not val:
        return not default_no
    return val in ("S", "SI", "Y", "YES")


def _buscar_ultimo_parquet_local(pais: str) -> tuple:
    """Devuelve (period_id, ruta_parquet) del último archivo en HISTORIAL_ORACLE/{PAIS}."""
    patron = os.path.join(DIR_HISTORIAL_ORACLE, pais, f"raw_{pais}_*_P*.parquet")
    candidatos = glob.glob(patron)
    if not candidatos:
        return None, None

    def _key(f):
        m = re.search(r"_P(\d{4})", os.path.basename(f), re.IGNORECASE)
        pid = int(m.group(1)) if m else -1
        return (pid, os.path.getmtime(f))

    candidatos.sort(key=_key, reverse=True)
    ruta = candidatos[0]
    m = re.search(r"_P(\d{4})", os.path.basename(ruta), re.IGNORECASE)
    return (int(m.group(1)) if m else None), ruta


def _resolver_periodo_fase2(pais: str, ruta_oracle: str) -> tuple:
    """Resuelve (semana_num, period_id) para nombrar entregables y guardar snapshot 90/90."""
    estado = cargar_estado().get(pais, {})
    aprob = estado.get("ultima_aprobada_fase1") or estado.get("ultima_ejecucion_fase1")
    if aprob and aprob.get("period_id"):
        pid = int(aprob["period_id"])
        return periodo_a_semana(pid), pid

    if os.path.exists(ruta_oracle):
        c = duckdb.connect()
        try:
            p_max = c.execute(f"SELECT MAX(PERIODOS) FROM read_parquet('{ruta_oracle}')").fetchone()[0]
            if p_max:
                pid = int(p_max)
                return periodo_a_semana(pid), pid
        finally:
            c.close()
    sem_cal, pid_cal = calcular_semana_calendario()
    return sem_cal, pid_cal


# =============================================================================
# FASE 1: EXTRACCIÓN ORACLE ENRIQUECIDA + GATES 1 Y 2
# =============================================================================
def ejecutar_fase_1():
    sem_cal, pid_cal = calcular_semana_calendario()
    paises = _pedir_paises()

    print("\n--- MODO DE EXTRACCIÓN (FASE 1) ---")
    print(f"  [1] Última semana automática (Techo calendario: W{sem_cal} / P{pid_cal} con fallback)")
    print("  [2] Rango personalizado de semanas (ej. W99 a W99, o W87 a W98)")
    print(f"  [3] Incremental acumulado (W1 -> W{TOTAL_SEMANAS_META} con checkpoint)")
    print("  [4] Solo re-evaluar Gates sobre último Parquet local (sin consultar Oracle)")
    modo = input("Selecciona modo [Enter = 1]: ").strip() or "1"

    solo_ultima, usar_rango = True, False
    w_ini, w_fin, w_meta = SEMANA_INICIO, SEMANA_FIN, sem_cal

    if modo == "2":
        solo_ultima, usar_rango = False, True
        w_ini = _pedir_int("  Semana inicio", SEMANA_INICIO)
        w_fin = _pedir_int("  Semana fin", sem_cal - 1)
        w_meta = max(sem_cal, w_fin)
    elif modo == "3":
        solo_ultima, usar_rango = False, False
        w_meta = _pedir_int("  Semana meta techo", sem_cal)
    elif modo not in ("1", "4"):
        print("[AVISO] Opción no reconocida. Usando modo 1.")
        modo = "1"

    resumen = []
    t0 = time.time()

    for idx, pais in enumerate(paises, 1):
        print(f"\n[{idx}/{len(paises)}] === FASE 1: {pais} ===")
        if modo == "4":
            pid, ruta_pq = _buscar_ultimo_parquet_local(pais)
            if not ruta_pq or not pid:
                print(f"[OMITIDO {pais}] No se encontró Parquet previo en {DIR_HISTORIAL_ORACLE}/{pais}.")
                resumen.append((pais, "SIN_PARQUET", "-"))
                continue
            print(f"-> Re-evaluando Gates sobre: {ruta_pq}")
        else:
            exito, info = extraer_datos_oracle(
                pais_cod=pais,
                solo_ultima_semana=solo_ultima,
                usar_rango=usar_rango,
                sem_inicio=w_ini,
                sem_fin=w_fin,
                total_semanas_meta=w_meta,
            )
            if not exito or not info:
                resumen.append((pais, "SIN_DATOS_ORACLE", "-"))
                continue
            pid = int(info["period_id"])
            ruta_pq = info["ruta_parquet"]

        aprobado, estatus, det = ejecutar_gates_fase1(
            pais=pais,
            period_id=pid,
            ruta_wknew=ruta_pq,
        )
        resumen.append((pais, estatus, f"W{periodo_a_semana(pid)} (P{pid})"))

    print("\n" + "=" * 85)
    print(f"RESUMEN FASE 1 ({time.time() - t0:.1f}s)")
    print("=" * 85)
    for p, est, wk in resumen:
        print(f"  * {p:<4} | {wk:<14} | {est}")
    print("=" * 85)


# =============================================================================
# FASE 2: POST-SAM / EDWIN -> INTEGRADOR + DUCKDB (SAGRADO) + EXCEL + COMP12 + HTML
# =============================================================================
def ejecutar_fase_2():
    os.makedirs(BASE_OUT_DIR, exist_ok=True)
    paises = _pedir_paises()

    ruta_val_manual = None
    if len(paises) == 1:
        inp = input(
            f"Ruta manual del Parquet de validación para {paises[0]} [Enter = auto-detectar]: "
        ).strip().strip('"')
        if inp:
            ruta_val_manual = inp

    correr_comp_12 = _pedir_si_no(
        "¿Comparar contra base 12 semanas (WK35-WK46) al finalizar?",
        default_no=False,
    )
    nivel_comp_12 = "90"
    if correr_comp_12:
        nv = input("Nivel del comparativo [90 / TOTAL | Enter = 90]: ").strip().upper()
        nivel_comp_12 = nv if nv in ("90", "TOTAL") else "90"

    t_global = time.time()
    semanas_por_pais = {}
    paises_ok = []

    for idx, pais in enumerate(paises, 1):
        t_pais = time.time()
        asegurar_directorios(pais)
        print(f"\n[{idx}/{len(paises)}] === FASE 2 (ACV 90/90): {pais} ===")

        ruta_oracle = f"extraccionoracle{pais}.parquet"
        estado_p = cargar_estado().get(pais, {})
        aprob = estado_p.get("ultima_aprobada_fase1")
        if aprob and aprob.get("ruta_parquet") and os.path.exists(aprob["ruta_parquet"]):
            ruta_oracle = aprob["ruta_parquet"]

        sem_num, period_id = _resolver_periodo_fase2(pais, ruta_oracle)
        semana_tag = f"W{sem_num}"

        # 1) Integrador directo (sin CSV intermedio)
        try:
            archivo_base = integrar_acv(
                pais=pais,
                ruta_oracle=ruta_oracle,
                ruta_validacion=ruta_val_manual,
            )
        except Exception as e:
            print(f"[ERROR INTEGRADOR {pais}] {e}")
            continue

        # 2) Motor DuckDB SAGRADO (sin modificaciones)
        duckdb_engine.FILE_INPUT_PARQUET = archivo_base
        engine = ACVDataEngine(filtro_pais=pais)
        engine.extraer_transacciones()
        engine.procesar_catalogo()
        engine.procesar_auditoria_lpc()

        # 3) Exportación Excel (3 columns)
        out_excel = os.path.join(
            BASE_OUT_DIR,
            f"MELI_{pais}_Auditoria_Autocoding_Final_{semana_tag}.xlsx",
        )
        builder = ExcelReportBuilder(out_path=out_excel, filtro_pais=pais)
        builder.construir_summary(engine.con)
        builder.construir_hoja_items(engine.con, "aud_items_90", "Items_al_90%")
        builder.construir_hoja_metricas_categoria(engine.con)

        if pais not in ["BRA", "BR", "BRASIL"]:
            builder.construir_hoja_items(engine.con, "aud_items_tot", "Total_de_Items")

        builder.close()

        # 4) Guardar Snapshot ligero del 90/90 para Gate 2 de la próxima semana
        snap_path = ruta_snapshot_90(pais, period_id)
        snap_sql = snap_path.replace("\\", "/")
        engine.con.execute(f"""
            COPY (
                SELECT
                    "SKU- Internal Code" AS SKU,
                    "NanKey" AS NANKEY,
                    "Venta Valor" AS VENTA_VALOR
                FROM aud_items_90
            ) TO '{snap_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);
        """)
        registrar_snapshot_90(pais, period_id, snap_path, out_excel)
        print(f"-> Snapshot 90/90 guardado para Gate 2 futuro: {snap_path}")

        # 4.5) Comparativo semanal vs base 12 semanas usando engine.con en memoria
        if correr_comp_12:
            comparar_semana_vs_12wks(
                pais=pais,
                semana_tag=semana_tag,
                nivel=nivel_comp_12,
                con_vivo=engine.con,
            )

        engine.close()
        semanas_por_pais[pais] = semana_tag
        paises_ok.append(pais)
        print(f"-> [OK] {pais} completado en {time.time() - t_pais:.1f}s")

    # 5) Dashboard HTML solo para los países completados en esta corrida
    if paises_ok:
        html_dashboard.PAISES = paises_ok
        html_dashboard.generar_html_dashboard(mapa_semanas=semanas_por_pais)

    print("\n" + "=" * 85)
    print(f"FASE 2 FINALIZADA EN {time.time() - t_global:.1f}s | Países OK: {', '.join(paises_ok) or 'Ninguno'}")
    print("Siguiente paso manual: Pasar Excel a Sam (SOLD / NO SOLD) y enviar HTML.")
    print("=" * 85)


# =============================================================================
# COMPARATIVO STANDALONE VS 12 SEMANAS (WK35-WK46 2026)
# =============================================================================
def ejecutar_comparativo_12wks():
    paises = _pedir_paises()
    nv = input("Nivel del comparativo [90 / TOTAL | Enter = 90]: ").strip().upper()
    nivel = nv if nv in ("90", "TOTAL") else "90"
    for p in paises:
        comparar_semana_vs_12wks(pais=p, nivel=nivel)


# =============================================================================
# VISTA DE ESTADO DEL PIPELINE
# =============================================================================
def mostrar_estado():
    estado = cargar_estado()
    sem_cal, pid_cal = calcular_semana_calendario()
    print("\n" + "=" * 85)
    print(f"ESTADO ACTUAL DEL PIPELINE | Calendario hoy: W{sem_cal} (P{pid_cal})")
    print("=" * 85)
    if not estado:
        print("  (Sin registros aún en estado_pipeline.json)")
        return
    for pais, info in sorted(estado.items()):
        ult = info.get("ultima_ejecucion_fase1", {})
        apr = info.get("ultima_aprobada_fase1", {})
        snp = info.get("ultimo_snapshot_90", {})
        print(f"  [{pais}]")
        if ult:
            print(f"    * Última Fase 1   : W{ult.get('semana_num')} (P{ult.get('period_id')}) -> {ult.get('estatus')} [{ult.get('timestamp')}]")
            if ult.get("detalle_gate"):
                print(f"      Detalle         : {ult.get('detalle_gate')}")
        if apr:
            print(f"    * Última Aprobada : W{apr.get('semana_num')} (P{apr.get('period_id')}) -> {apr.get('ruta_rr29')}")
        if snp:
            print(f"    * Snapshot 90/90  : W{snp.get('semana_num')} (P{snp.get('period_id')}) -> {snp.get('ruta')}")
    print("=" * 85)


def run_pipeline():
    asegurar_directorios()
    while True:
        sem_cal, pid_cal = calcular_semana_calendario()
        print("\n" + "=" * 85)
        print(f"MELI ACV 90/90 TRIGGER — MENÚ OPERATIVO | Hoy: W{sem_cal} (P{pid_cal})")
        print("=" * 85)
        print("  [1] FASE 1 : Extracción Oracle (RAW+BUFF+XCODES+CHARS) + Gate 1 & Gate 2 -> Nuevo RR29")
        print("  [2] FASE 2 : Post-Sam/Edwin (Integrador directo + ACV 90/90 + Excel + Comp 12wks + HTML)")
        print("  [3] ESTADO : Ver trazabilidad de semanas aprobadas / Stand-By / Snapshots")
        print("  [4] COMP12 : Comparar última semana procesada vs base WK35-WK46 (solo nuevos reales)")
        print("  [0] SALIR")
        print("=" * 85)
        op = input("Elige una opción: ").strip()

        if op == "1":
            ejecutar_fase_1()
        elif op == "2":
            ejecutar_fase_2()
        elif op == "3":
            mostrar_estado()
        elif op == "4":
            ejecutar_comparativo_12wks()
        elif op == "0":
            print("Saliendo.")
            break
        else:
            print("[AVISO] Opción inválida.")


if __name__ == "__main__":
    run_pipeline()