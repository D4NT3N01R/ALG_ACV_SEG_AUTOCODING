# -*- coding: utf-8 -*-
"""CONFIGURACIÓN PIPELINE UNIFICADO: BALANCEO ACV + AUDITORÍA AUTOCODING (V3 ALPHA)"""
import os
from datetime import date

# 1. Territorios por defecto (el menú CLI de main.py permite sobreescribirlos en caliente)
PAISES = ["PER"]

# 2. Rutas de salida y plantilla base de entrada
BASE_OUT_DIR = "PONDERACION_SALIDA"
FILE_INPUT_PARQUET = "base_balanceo_acv.parquet"

# Carpetas de trazabilidad semanal (Fase 1 / Gates / Snapshots 90-90)
DIR_HISTORIAL_ORACLE = "HISTORIAL_ORACLE"   # Parquets crudos enriquecidos por país y NC_PERIODID
DIR_NUEVO_RR29       = "SALIDA_NUEVO_RR29"  # Archivo aprobado de Fase 1 que suplanta al RR29 (para Sam)
DIR_GATES_REPORTES   = "GATES_REPORTES"     # Evidencias de bloqueos (Gate 1: -1 | Gate 2: Anomalías 90/90)
DIR_SNAPSHOTS_90     = "SNAPSHOTS_90"       # Snapshots ligeros del 90/90 para validación instantánea en Gate 2
FILE_ESTADO_PIPELINE = "estado_pipeline.json"
CACHE_CHARS_DIR      = "CACHE_ORACLE"       # Caché local NANKEY -> (PC, CATEGORIA) por país

# 3. Insumos de Auditoría LPC (Jimena / Eber)
FILE_LPC_REF     = "LPC_MELI_7_PAISES.xlsx"
FILE_PHARMA      = "CATEGORIAS PHARMA BR, COL Y MEX.xlsx"
FILE_PERECEDEROS = "LPCS_PERECEDEROS.xlsx"

# 4. Parámetros de negocio
UMBRAL_PAIS = 0.9099
FILAS_MAX_POR_HOJA = 1_000_000

# 5. Calendario Nielsen (Ancla correlativa: W1 2025 = 2348, lunes 2024-12-30)
FECHA_ANCLA_W1   = date(2024, 12, 30)
PERIODO_ANCLA_W1 = 2348

def calcular_semana_calendario(fecha_ref: date = None) -> tuple:
    """
    Calcula (semana_num, period_id) a partir de la fecha actual.
    Retorna la semana en curso como techo para que el fallback hacia atrás
    siempre encuentre la última semana cerrada disponible en Oracle.
    """
    hoy = fecha_ref or date.today()
    dias = (hoy - FECHA_ANCLA_W1).days
    sem_num = max(1, (dias // 7) + 1)
    period_id = PERIODO_ANCLA_W1 + sem_num - 1
    return sem_num, period_id

def semana_a_periodo(sem_num: int) -> int:
    return PERIODO_ANCLA_W1 + int(sem_num) - 1

def periodo_a_semana(period_id: int) -> int:
    return int(period_id) - PERIODO_ANCLA_W1 + 1

# 6. Conexión Oracle y parámetros de ventana (Defaults — modificables desde consola)
ENABLE_ORACLE = True
SOLO_ULTIMA_SEMANA = True
TOTAL_SEMANAS_META = calcular_semana_calendario()[0]  # Auto por fecha actual (ej. 101 -> fallback a 100/99)

# Selector de rango semanal (solo si SOLO_ULTIMA_SEMANA = False)
USAR_RANGO_SEMANAS = False
SEMANA_INICIO = 87
SEMANA_FIN = TOTAL_SEMANAS_META

ORACLE_USER     = "SIRVALREAD_BR"
ORACLE_PASSWORD = "rKm6DG2h"
ORACLE_HOST     = "orasirplc01scan.enterprisenet.org"
ORACLE_PORT     = 1521
ORACLE_SERVICE  = "SIRPLC01"

# 7. Mapeos ISO, esquemas Oracle, cadenas y batch de BUFFERDETAIL centralizados
MAPA_ISO = {
    "COL": "CO", "PER": "PE", "MEX": "MX", "ARG": "AR",
    "BRA": "BR", "CHI": "CL", "CHL": "CL", "URY": "UY"
}

MAPA_PAIS_ORACLE = {
    "MEX": "MX", "PER": "PE", "ARG": "AR", "BRA": "BR",
    "COL": "CO", "CHI": "CL", "CHL": "CL", "URY": "UY"
}

MAPA_PAIS_COMPLETO = {
    "ARG": {"iso2": "AR", "esquema": "VLDSYS_AR", "cadena": "AR435", "batch": "PSCARMELITLOG"},
    "AR":  {"iso2": "AR", "esquema": "VLDSYS_AR", "cadena": "AR435", "batch": "PSCARMELITLOG"},
    "BRA": {"iso2": "BR", "esquema": "VLDSYS_BR", "cadena": "BR959", "batch": "PSCBRMELITLOG"},
    "BR":  {"iso2": "BR", "esquema": "VLDSYS_BR", "cadena": "BR959", "batch": "PSCBRMELITLOG"},
    "CHI": {"iso2": "CL", "esquema": "VLDSYS_CL", "cadena": "CL370", "batch": "PSCCLMELITLOG"},
    "CHL": {"iso2": "CL", "esquema": "VLDSYS_CL", "cadena": "CL370", "batch": "PSCCLMELITLOG"},
    "CL":  {"iso2": "CL", "esquema": "VLDSYS_CL", "cadena": "CL370", "batch": "PSCCLMELITLOG"},
    "COL": {"iso2": "CO", "esquema": "VLDSYS_CO", "cadena": "CO370", "batch": "PSCCOMELITLOG"},
    "CO":  {"iso2": "CO", "esquema": "VLDSYS_CO", "cadena": "CO370", "batch": "PSCCOMELITLOG"},
    "MEX": {"iso2": "MX", "esquema": "VLDSYS_MX", "cadena": "MX419", "batch": "PSCMXMELITLOG"},
    "MX":  {"iso2": "MX", "esquema": "VLDSYS_MX", "cadena": "MX419", "batch": "PSCMXMELITLOG"},
    "PER": {"iso2": "PE", "esquema": "VLDSYS_PE", "cadena": "PE370", "batch": "PSCPEMELITLOG"},
    "PE":  {"iso2": "PE", "esquema": "VLDSYS_PE", "cadena": "PE370", "batch": "PSCPEMELITLOG"},
    "URY": {"iso2": "UY", "esquema": "VLDSYS_UY", "cadena": "UY370", "batch": "PSCUYMELITLOG"},
    "UY":  {"iso2": "UY", "esquema": "VLDSYS_UY", "cadena": "UY370", "batch": "PSCUYMELITLOG"},
}