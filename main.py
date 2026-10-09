# -*- coding: utf-8 -*-
"""PIPELINE UNIFICADO: CAP-AND-TRADE 90.99% + AUDITORÍA LPC (JIMENA & EBER)"""

import os
import time
from config import BASE_OUT_DIR, PAISES, FILE_INPUT_PARQUET
from duckdb_engine import ACVDataEngine
from excel_builder import ExcelReportBuilder


def run_pipeline():
    t_global = time.time()
    os.makedirs(BASE_OUT_DIR, exist_ok=True)

    print("=" * 85)
    print("PIPELINE MAESTRO ACV: BALANCEO 90.99% + AUDITORÍA AUTOCODING LPC")
    print(f"Territorios : {', '.join(PAISES)}")
    print(f"Fuente Base : {os.path.abspath(FILE_INPUT_PARQUET)}")
    print(f"Salida      : {os.path.abspath(BASE_OUT_DIR)}")
    print("=" * 85)

    for pais in PAISES:
        t_pais = time.time()

        # 1. Motor DuckDB: Extracción + Balanceo Cap-and-Trade
        engine = ACVDataEngine(filtro_pais=pais)
        engine.extraer_transacciones()
        engine.procesar_catalogo()

        # 2. Auditoría LPC (LPCs, Perecederos, Pharma, Cirugía, Banded Pack)
        engine.procesar_auditoria_lpc()

        # 3. Exportador Excel con Summary y 14 Columnas Oficiales
        out_excel = os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Auditoria_Autocoding_Final.xlsx")
        print(f"\n-> Generando Excel oficial: {os.path.basename(out_excel)}")

        builder = ExcelReportBuilder(out_path=out_excel, filtro_pais=pais)
        builder.construir_summary(engine.con)
        builder.construir_hoja_items(engine.con, "aud_items_90", "Items_al_90%")
        builder.construir_hoja_metricas_categoria(engine.con)
        if pais.upper() not in ["BRA", "BR", "BRASIL"]:
            builder.construir_hoja_items(engine.con, "aud_items_tot", "Total_de_Items")

        builder.close()
        engine.close()

        print(f"-> [ÉXITO] Territorio {pais} completado en {time.time() - t_pais:.2f} s")

    print("\n" + "=" * 85)
    print(f"PROCESAMIENTO GLOBAL COMPLETADO EN {time.time() - t_global:.2f} SEGUNDOS")
    print("=" * 85)


if __name__ == '__main__':
    run_pipeline()