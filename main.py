# -*- coding: utf-8 -*-
"""
PIPELINE UNIFICADO MAESTRO CON FALLBACK SEMANAL Y NOMBRES DINÁMICOS
"""

import os
import time
import duckdb
from config import BASE_OUT_DIR, PAISES, ENABLE_ORACLE
from ext_oracle_data import extraer_datos_oracle
from integradoracv import integrar_acv
from duckdb_engine import ACVDataEngine
from excel_builder import ExcelReportBuilder
import duckdb_engine
from html_dashboard import generar_html_dashboard


def run_pipeline():
    t_global = time.time()
    os.makedirs(BASE_OUT_DIR, exist_ok=True)

    print("=" * 85)
    print("PIPELINE MAESTRO ACV: FALLBACK SEMANAL + AUDITORÍA AUTOCODING LPC")
    print(f"Territorios : {', '.join(PAISES)}")
    print("=" * 85)

    semanas_por_pais = {}

    for idx, pais in enumerate(PAISES, start=1):
        t_pais = time.time()
        pais = pais.strip().upper()
        print(f"\n[{idx}/{len(PAISES)}] PROCESANDO TERRITORIO: {pais}")

        # -------------------------------------------------------------
        # FASE 1: EXTRACCIÓN ORACLE (CON FALLBACK HACIA ATRÁS)
        # -------------------------------------------------------------
        semana_num = None
        if ENABLE_ORACLE:
            exito, info_sem = extraer_datos_oracle(pais_cod=pais)
            if not exito and not os.path.exists(f"extraccionoracle{pais}.parquet"):
                print(f"[OMITIDO] No hay datos para {pais}.")
                continue
            if info_sem:
                semana_num = info_sem.get("semana_num")
        else:
            # Modo offline: detectar semana desde el Parquet local
            if os.path.exists(f"extraccionoracle{pais}.parquet"):
                c_tmp = duckdb.connect()
                p_max = c_tmp.execute(f"SELECT MAX(PERIODOS) FROM read_parquet('extraccionoracle{pais}.parquet')").fetchone()[0]
                c_tmp.close()
                semana_num = str(p_max)

        semana_tag = f"W{semana_num}" if semana_num else "W86"
        semanas_por_pais[pais] = semana_tag

        # -------------------------------------------------------------
        # FASE 2: INTEGRACIÓN CON CATÁLOGO LPC
        # -------------------------------------------------------------
        integrar_acv(pais=pais)

        # -------------------------------------------------------------
        # FASE 3: BALANCEO CAP-AND-TRADE Y AUDITORÍA EXCEL
        # -------------------------------------------------------------
        archivo_parquet_pais = f"base_balanceo_acv{pais}.parquet"
        duckdb_engine.FILE_INPUT_PARQUET = archivo_parquet_pais

        engine = ACVDataEngine(filtro_pais=pais)
        engine.extraer_transacciones()
        engine.procesar_catalogo()
        engine.procesar_auditoria_lpc()

        out_excel = os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Auditoria_Autocoding_Final_{semana_tag}.xlsx")
        print(f"\n-> Generando archivo oficial: {os.path.basename(out_excel)}")

        builder = ExcelReportBuilder(out_path=out_excel, filtro_pais=pais)
        builder.construir_summary(engine.con)
        builder.construir_hoja_items(engine.con, "aud_items_90", "Items_al_90%")
        builder.construir_hoja_metricas_categoria(engine.con)

        if pais not in ["BRA", "BR", "BRASIL"]:
            builder.construir_hoja_items(engine.con, "aud_items_tot", "Total_de_Items")

        builder.close()
        engine.close()

        print(f"-> {pais} completado en {time.time() - t_pais:.2f} s")

    # -------------------------------------------------------------
    # FASE 4: DASHBOARD VISUAL HTML (MAPEO DINÁMICO POR PAÍS)
    # -------------------------------------------------------------
    generar_html_dashboard(mapa_semanas=semanas_por_pais)

    print("\n" + "=" * 85)
    print(f"PIPELINE FINALIZADO EN {time.time() - t_global:.2f} SEGUNDOS")
    print("=" * 85)


if __name__ == '__main__':
    run_pipeline()