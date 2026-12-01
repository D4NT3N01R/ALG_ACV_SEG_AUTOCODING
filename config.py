# -*- coding: utf-8 -*-
"""CONFIGURACIÓN PIPELINE UNIFICADO: BALANCEO ACV + AUDITORÍA AUTOCODING"""
import os

# 1. Territorios a procesar en serie (ej. ["BRA", "COL", "MEX", "PER", "URY", "ARG", "CHI"])
PAISES = ["BRA"]

# 2. Rutas de salida y plantilla base de entrada
BASE_OUT_DIR = "PONDERACION_SALIDA"
FILE_INPUT_PARQUET = "base_balanceo_acv.parquet"

# 3. Insumos de Auditoría LPC (Jimena / Eber)
FILE_LPC_REF = "LPC_MELI_7_PAISES.xlsx"
FILE_PHARMA = "CATEGORIAS PHARMA BR, COL Y MEX.xlsx"
FILE_PERECEDEROS = "LPCS_PERECEDEROS.xlsx"

# 4. Parámetros de negocio
UMBRAL_PAIS = 0.9099
FILAS_MAX_POR_HOJA = 1_000_000

# 5. Mapeos ISO
MAPA_ISO = {
    "COL": "CO", "PER": "PE", "MEX": "MX", "ARG": "AR",
    "BRA": "BR", "CHI": "CL", "CHL": "CL", "URY": "UY"
}

# 6. Conexión Oracle (Extracción RAW DATA de Transacciones)
ENABLE_ORACLE = True       # Si es False, permite procesar con parquets locales existentes
SOLO_ULTIMA_SEMANA = True  # True: extrae solo la última semana meta | False: proceso incremental completo
TOTAL_SEMANAS_META = 98
#Selector de rango semanal para extracción incremental (solo si SOLO_ULTIMA_SEMANA=False)
USAR_RANGO_SEMANAS = False
SEMANA_INICIO = 87
SEMANA_FIN = 98

ORACLE_USER = "SIRVALREAD_BR"
ORACLE_PASSWORD = "rKm6DG2h"
ORACLE_HOST = "orasirplc01scan.enterprisenet.org"
ORACLE_PORT = 1521
ORACLE_SERVICE = "SIRPLC01"

# Mapeo de códigos de país para esquemas Oracle y Batch IDs
MAPA_PAIS_ORACLE = {
    "MEX": "MX",
    "PER": "PE",
    "ARG": "AR",
    "BRA": "BR",
    "COL": "CO",
    "CHI": "CL",
    "CHL": "CL",
    "URY": "UY"
}