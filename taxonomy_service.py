# -*- coding: utf-8 -*-
"""Servicio de Taxonomía y Homologación NielsenIQ (Multi-País con Soporte Robusto para Brasil)."""

import os
import re
import glob
import unicodedata
import pandas as pd
from config import FILE_CLASIFICACION, EQUIVALENCIAS_PAIS


def normalizar_texto(txt):
    """Normaliza llaves L1/L4 y nombres de columnas."""
    if txt is None or pd.isna(txt):
        return ""
    s = str(txt).strip()
    s = s.replace('ç', 'c').replace('Ç', 'C')
    s = unicodedata.normalize('NFKD', s).encode('ASCII', 'ignore').decode('utf-8')
    s = re.sub(r'(?i)\blevel\s*\d+\b', ' ', s)
    s = re.sub(r'[^A-Za-z0-9\s]', ' ', s)
    return re.sub(r'\s+', ' ', s).strip().upper()


def normalizar_categoria_niq(txt):
    """Normaliza CATEGORIA_NIQ: sin acentos, ç -> c, mayúsculas y sin caracteres de control."""
    if txt is None or pd.isna(txt):
        return "CATEGORIA_NO_IDENTIFICADA"
    s = str(txt).strip()
    if s.upper() in ["CATEGORIA_NO_IDENTIFICADA", "SIN CATEGORIA", "NONE", "NAN", ""]:
        return "CATEGORIA_NO_IDENTIFICADA"
    
    # Tratamiento específico para portugués y español
    s = s.replace('ç', 'c').replace('Ç', 'C')
    s = unicodedata.normalize('NFKD', s).encode('ASCII', 'ignore').decode('utf-8')
    s = re.sub(r'[\x00-\x1F\x7F]', ' ', s)
    s = re.sub(r'\s+', ' ', s).strip().upper()
    return s if s else "CATEGORIA_NO_IDENTIFICADA"


def resolver_archivo_clasificacion(filtro_pais=None):
    """Localiza el archivo de taxonomía, priorizando archivos dedicados si es Brasil."""
    candidatos = []
    
    # Si es Brasil, buscar primero si existe un archivo exclusivo de Brasil
    if filtro_pais and filtro_pais.upper() in ["BRA", "BR", "BRASIL"]:
        candidatos += (
            glob.glob("*CLASIFICACION*BRA*.xlsx") +
            glob.glob("*COBERTURA*BRA*.xlsx") +
            glob.glob("*CATEGORIA*BRA*.xlsx") +
            glob.glob("*BRA*CLASIFICACION*.xlsx") +
            glob.glob("*BRASIL*.xlsx")
        )

    candidatos += [
        FILE_CLASIFICACION,
        "CLASIFICACION DE CATEGORIA MELI_ARCHIVO_COBERTURA.xlsx",
        "CLASIFICACION DE CATEGORIA MELI_ARCHIVI_COBERTURA.xlsx"
    ] + glob.glob("*CLASIFICACION*.xlsx") + glob.glob("*COBERTURA*.xlsx")
    
    for f in candidatos:
        if f and os.path.exists(f):
            return f
    return None


def cargar_diccionario_clasificacion(filtro_pais=None):
    """Carga y homologa la taxonomía con soporte multi-idioma y detección de hojas."""
    ruta_excel = resolver_archivo_clasificacion(filtro_pais)
    if not ruta_excel:
        print("[AVISO] No se encontró archivo de clasificación. Continuando sin asignación NIQ.")
        return pd.DataFrame()

    print(f"[INFO] Archivo de clasificación localizado: '{ruta_excel}'")
    
    # Inspección de pestañas
    excel_file = pd.ExcelFile(ruta_excel)
    sheet_a_cargar = 0
    
    if filtro_pais and filtro_pais.upper() in ["BRA", "BR", "BRASIL"]:
        # Busca si existe una pestaña específica para Brasil (ej. 'BRA', 'BRASIL', 'BR')
        sheet_bra = next((s for s in excel_file.sheet_names if any(b == s.strip().upper() or b in s.strip().upper() for b in ["BRA", "BRASIL"])), None)
        if sheet_bra:
            sheet_a_cargar = sheet_bra
            print(f"[INFO] Cargando pestaña exclusiva para Brasil: '{sheet_a_cargar}'")

    df_raw = pd.read_excel(excel_file, sheet_name=sheet_a_cargar, dtype=str)

    # Mapeo flexible de columnas (Español, Portugués e Inglés)
    cols_map = {normalizar_texto(str(c)): c for c in df_raw.columns}
    
    col_pais = next((cols_map[k] for k in cols_map if any(p in k for p in ["PAIS", "COUNTRY", "MERCADO", "TERRITORIO"])), None)
    col_l1   = next((cols_map[k] for k in cols_map if any(l in k for l in ["L1", "NIVEL 1", "N1", "CATEGORIA L1", "DEPTO", "DEPARTAMENTO"])), None)
    col_l4   = next((cols_map[k] for k in cols_map if any(l in k for l in ["L4", "NIVEL 4", "N4", "CATEGORIA L4"])), None)
    col_cat  = next((cols_map[k] for k in cols_map if any(c in k for c in ["CATEGORIA NIQ", "CATEGORIA NIELSEN", "CAT NIQ", "CATEGORIA", "CAT_NIQ"])), None)

    if not col_cat:
        col_cat = next((cols_map[k] for k in cols_map if "CAT" in k and k != col_l1 and k != col_l4), df_raw.columns[-1])

    #Por si se pasa un catalogo de BRA que no tenga columna de pais
    es_bra = bool(filtro_pais and filtro_pais.upper() in ["BRA", "BR", "BRASIL"])
    pais_fallback = "BRA" if es_bra else ""

    df_clean = pd.DataFrame({
        "Pais_Mapeo":    df_raw[col_pais].apply(normalizar_texto) if col_pais else pais_fallback,
        "L1_Norm":       df_raw[col_l1].apply(normalizar_texto) if col_l1 else "",
        "L4_Norm":       df_raw[col_l4].apply(normalizar_texto) if col_l4 else "",
        "CATEGORIA_NIQ": df_raw[col_cat].apply(normalizar_categoria_niq)
    })

    return df_clean[df_clean["CATEGORIA_NIQ"] != "CATEGORIA_NO_IDENTIFICADA"]


def preparar_mapeos_pais(df_clean, filtro_pais):
    """Genera los 4 DataFrames de cruce garantizando aislamiento por país."""
    df_vacio_l4 = pd.DataFrame(columns=["L1_Norm", "L4_Norm", "CATEGORIA_NIQ"])
    df_vacio_l1 = pd.DataFrame(columns=["L1_Norm", "CATEGORIA_NIQ"])

    if df_clean.empty:
        return df_vacio_l4, df_vacio_l1, df_vacio_l4, df_vacio_l1

    p_code = normalizar_texto(filtro_pais)
    alias_validos = [normalizar_texto(a) for a in EQUIVALENCIAS_PAIS.get(p_code, [p_code])]
    
    # 1. Filtro estricto por país
    df_pais = df_clean[df_clean["Pais_Mapeo"].isin(alias_validos)]
    
    #por si acaso x2
    if df_pais.empty and p_code in ["BRA", "BR", "BRASIL"]:
        df_pais = df_clean

    map_p_l4 = df_pais[df_pais["L4_Norm"] != ""].drop_duplicates(subset=["L1_Norm", "L4_Norm"])[["L1_Norm", "L4_Norm", "CATEGORIA_NIQ"]]
    if map_p_l4.empty: map_p_l4 = df_vacio_l4

    map_p_l1 = df_pais[df_pais["L1_Norm"] != ""].drop_duplicates(subset=["L1_Norm"])[["L1_Norm", "CATEGORIA_NIQ"]]
    if map_p_l1.empty: map_p_l1 = df_vacio_l1

    # 2. Mapeos genéricos (para Brasil se anulan si se desea evitar contaminación de otros países)
    if p_code in ["BRA", "BR", "BRASIL"]:
        map_l4_gen = df_vacio_l4
        map_l1_gen = df_vacio_l1
    else:
        map_l4_gen = df_clean[df_clean["L4_Norm"] != ""].drop_duplicates(subset=["L1_Norm", "L4_Norm"])[["L1_Norm", "L4_Norm", "CATEGORIA_NIQ"]]
        if map_l4_gen.empty: map_l4_gen = df_vacio_l4

        map_l1_gen = df_clean.drop_duplicates(subset=["L1_Norm"])[["L1_Norm", "CATEGORIA_NIQ"]]
        if map_l1_gen.empty: map_l1_gen = df_vacio_l1

    return map_p_l4, map_p_l1, map_l4_gen, map_l1_gen