# -*- coding: utf-8 -*-
"""CONFIGURACIÓN PIPELINE UNIFICADO: BALANCEO ACV + AUDITORÍA AUTOCODING (V3 ALPHA)"""
import os
from datetime import date, timedelta

# 1. Territorios por defecto (el menú CLI de main.py permite sobreescribirlos en caliente)
PAISES = ["PER"]

# 2. Rutas de salida y plantilla base de entrada
# 2. Rutas de salida y servidor compartido (VM)
USAR_SERVIDOR_RED = True
ROOT_BAU_RED = r"\\10.7.75.72\NEWPlat\Data RAW PC146 Perecederos\BAU MELI"

if USAR_SERVIDOR_RED:
    BASE_OUT_DIR      = os.path.join(ROOT_BAU_RED, "PONDERACION_SALIDA")
    DIR_NUEVO_RR29    = os.path.join(ROOT_BAU_RED, "SALIDA_NUEVO_RR29")
    DIR_ENTRADA_FASE2 = os.path.join(ROOT_BAU_RED, "PREDICCION_CAT_CORREGIDA")
else:
    BASE_OUT_DIR      = "PONDERACION_SALIDA"
    DIR_NUEVO_RR29    = "SALIDA_NUEVO_RR29"
    DIR_ENTRADA_FASE2 = "."

FILE_INPUT_PARQUET = "base_balanceo_acv.parquet"

# Carpetas locales de trabajo interno y trazabilidad (sin DIR_NUEVO_RR29 aquí)
DIR_HISTORIAL_ORACLE = "HISTORIAL_ORACLE"
DIR_GATES_REPORTES   = "GATES_REPORTES"
DIR_SNAPSHOTS_90     = "SNAPSHOTS_90"
FILE_ESTADO_PIPELINE = "estado_pipeline.json"
CACHE_CHARS_DIR      = "CACHE_ORACLE"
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
def periodo_a_anio_semana(period_id: int) -> tuple:
    """Convierte NC_PERIODID a (anio, semana_anual) según calendario ISO/Nielsen (ej. 2446 -> (2026, 47))."""
    fecha_sem = FECHA_ANCLA_W1 + timedelta(days=(int(period_id) - PERIODO_ANCLA_W1) * 7)
    iso = fecha_sem.isocalendar()
    return int(iso[0]), int(iso[1])

def etiqueta_semana_anual(period_id: int) -> str:
    """Devuelve la etiqueta anual para nombres de archivo (ej. 2446 -> 'W47', 2447 -> 'W48', 2400 -> 'W01')."""
    _, sem_anual = periodo_a_anio_semana(period_id)
    return f"W{sem_anual:02d}"

# 6. Conexión Oracle y parámetros de ventana (Defaults — modificables desde consola)
ENABLE_ORACLE = True
SOLO_ULTIMA_SEMANA = True
TOTAL_SEMANAS_META = calcular_semana_calendario()[0]  # Auto por fecha actual (ej. 101 -> fallback a 100/99)

# Selector de rango semanal (solo si SOLO_ULTIMA_SEMANA = False)
USAR_RANGO_SEMANAS = False
SEMANA_INICIO = 87
SEMANA_FIN = TOTAL_SEMANAS_META

ORACLE_USER     = "SIRVALREAD_DO"
ORACLE_PASSWORD = "VXwLP1GS"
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