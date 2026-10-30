# -*- coding: utf-8 -*-
"""
PIPELINE UNIFICADO MAESTRO (TRIGGER AUTOMATIZADO)
- Fase 1: Extracción Oracle transaccional por país (Parquet único semanal).
- Fase 2: Integración de catálogo LPC y generación de base_balanceo_acv{PAIS}.parquet.
- Fase 3: Motor DuckDB Cap-and-Trade 90.99% + Auditoría LPC + Generación Excel.
- Corrección del bug multi-país mediante inyección dinámica de archivo por territorio.
"""

import os
import time
from config import BASE_OUT_DIR, PAISES, ENABLE_ORACLE
from ext_oracle_data import extraer_datos_oracle
from integradoracv import integrar_acv
from duckdb_engine import ACVDataEngine
from excel_builder import ExcelReportBuilder
import duckdb_engine


def run_pipeline():
    t_global = time.time()
    os.makedirs(BASE_OUT_DIR, exist_ok=True)

    print("=" * 85)
    print("PIPELINE MAESTRO ACV: EXTRACCIÓN + INTEGRACIÓN + BALANCEO + REPORTE")
    print(f"Territorios a procesar : {', '.join(PAISES)}")
    print(f"Directorio de salida    : {os.path.abspath(BASE_OUT_DIR)}")
    print("=" * 85)

    for idx, pais in enumerate(PAISES, start=1):
        t_pais = time.time()
        pais = pais.strip().upper()
        print(f"\n=====================================================================")
        print(f"[{idx}/{len(PAISES)}] INICIANDO PIPELINE COMPLETO PARA: {pais}")
        print(f"=====================================================================")

        # -------------------------------------------------------------
        # FASE 1: EXTRACCIÓN ORACLE (Si ENABLE_ORACLE = True)
        # -------------------------------------------------------------
        if ENABLE_ORACLE:
            print(f"\n-> [FASE 1/3] Extrayendo datos transaccionales de Oracle ({pais})...")
            exito_extraccion = extraer_datos_oracle(pais_cod=pais)
            if not exito_extraccion and not os.path.exists(f"extraccionoracle{pais}.parquet"):
                print(f"[OMITIDO] No hay datos de extracción para {pais}. Pasando al siguiente territorio.")
                continue
        else:
            print(f"\n-> [FASE 1/3] Modo offline activo. Saltando extracción Oracle para {pais}.")

        # -------------------------------------------------------------
        # FASE 2: INTEGRACIÓN CON CATÁLOGO LPC
        # -------------------------------------------------------------
        print(f"\n-> [FASE 2/3] Integrando con catálogo maestro LPC ({pais})...")
        integrar_acv(pais=pais)

        # -------------------------------------------------------------
        # FASE 3: BALANCEO CAP-AND-TRADE + AUDITORÍA + REPORTE EXCEL
        # -------------------------------------------------------------
        print(f"\n-> [FASE 3/3] Ejecutando Balanceo Cap-and-Trade y Auditoría ({pais})...")
        archivo_parquet_pais = f"base_balanceo_acv{pais}.parquet"

        # Corrección del bug multi-país: forzar en duckdb_engine el archivo del país actual
        duckdb_engine.FILE_INPUT_PARQUET = archivo_parquet_pais

        engine = ACVDataEngine(filtro_pais=pais)
        engine.extraer_transacciones()
        engine.procesar_catalogo()
        engine.procesar_auditoria_lpc()

        # Construcción del Excel oficial
        out_excel = os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Auditoria_Autocoding_Final.xlsx")
        print(f"\n-> Construyendo reporte oficial: {os.path.basename(out_excel)}")

        builder = ExcelReportBuilder(out_path=out_excel, filtro_pais=pais)
        builder.construir_summary(engine.con)
        builder.construir_hoja_items(engine.con, "aud_items_90", "Items_al_90%")
        builder.construir_hoja_metricas_categoria(engine.con)

        # Exclusión de Total_de_Items para Brasil por límite de volumen
        if pais not in ["BRA", "BR", "BRASIL"]:
            builder.construir_hoja_items(engine.con, "aud_items_tot", "Total_de_Items")

        builder.close()
        engine.close()

        print(f"\n-> [ÉXITO TERRITORIO] {pais} completado en {time.time() - t_pais:.2f} s")

    print("\n" + "=" * 85)
    print(f"EJECUCIÓN GLOBAL FINALIZADA EN {time.time() - t_global:.2f} SEGUNDOS")
    print("=" * 85)


if __name__ == '__main__':
    run_pipeline()