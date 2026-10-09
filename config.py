# -*- coding: utf-8 -*-
"""CONFIGURACIÓN PIPELINE UNIFICADO: BALANCEO ACV + AUDITORÍA AUTOCODING"""
import os

# 1. Territorio activo ("ARG", "BRA", "CHI", "COL", "MEX", "PER", "URY")
PAISES = ["URY"]
PAIS_ACTIVO = PAISES[0].strip().upper()

# 2. Rutas de salida y entrada dinámicas por país
BASE_OUT_DIR = "PONDERACION_SALIDA"
FILE_INPUT_PARQUET = f"base_balanceo_acv{PAIS_ACTIVO}.parquet"

#3. Insumos de Auditoría LPC (Jimena / Eber)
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
ENABLE_ORACLE = True       # Si es False, permite procesar offline con datos locales
ORACLE_USER = "SIRVALREAD_BR"
ORACLE_PASSWORD = "rKm6DG2h"
ORACLE_HOST = "orasirplc01scan.enterprisenet.org"
ORACLE_PORT = 1521
ORACLE_SERVICE = "SIRPLC01"

# Mapeo de códigos de país para esquemas Oracle y Batch IDs (VLDSYS_{PAIS} y PSC{PAIS}MELI)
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