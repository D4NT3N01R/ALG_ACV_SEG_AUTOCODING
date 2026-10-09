# -*- coding: utf-8 -*-
"""
MÓDULO DE SIMILITUD DINÁMICA MULTI-PAÍS (UNIVERSO 90% ADAPTABLE)
- Extrae dinámicamente las N descripciones únicas del corte 90% de cualquier país.
- Conserva Descripcion_RAW intacta (100% pura para cruces con la base fuente).
- TF-IDF Híbrido: Palabras (55%) + Caracteres n-gram (45%) en float32 para ahorro de RAM.
- Matriz All-vs-All por bloques adaptativos sin diagonal propia.
- Crea 'pares_similitud_90' y 'resumen_similitud_90' en DuckDB.
"""

import re
import unicodedata
from collections import Counter
import numpy as np
import pandas as pd
from scipy.sparse import hstack
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import linear_kernel
from sklearn.preprocessing import normalize

UMBRAL = 0.90
BLOQUE_DEFAULT = 500
PESO_PALABRAS = 0.55
PESO_CARACTERES = 0.45


def crear_clave_cruce(texto):
    """Normaliza solo la visualización sin alterar la cadena RAW de origen."""
    if pd.isna(texto):
        return ""
    t = str(texto)
    t = unicodedata.normalize("NFC", t)
    t = t.replace(r"\|", "|")
    t = re.sub(r"\s+", " ", t, flags=re.UNICODE).strip()
    return t


def normalizar_para_modelo(texto):
    """Normalización auxiliar para el cálculo vectorial."""
    if pd.isna(texto):
        return ""
    t = str(texto).lower()
    t = unicodedata.normalize("NFKD", t)
    t = "".join(c for c in t if not unicodedata.combining(c))
    t = re.sub(r"(?<=\d)(?=[a-z])", " ", t)
    t = re.sub(r"(?<=[a-z])(?=\d)", " ", t)
    t = re.sub(r"[^a-z0-9\s]", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t


def diferencia_tokens(texto_1, texto_2):
    tokens_1 = normalizar_para_modelo(texto_1).split()
    tokens_2 = normalizar_para_modelo(texto_2).split()

    copia_2 = tokens_2.copy()
    solo_1 = []
    for token in tokens_1:
        if token in copia_2:
            copia_2.remove(token)
        else:
            solo_1.append(token)

    copia_1 = tokens_1.copy()
    solo_2 = []
    for token in tokens_2:
        if token in copia_1:
            copia_1.remove(token)
        else:
            solo_2.append(token)

    return " ".join(solo_1), " ".join(solo_2)


def extraer_cantidades_dinamicas(texto):
    if pd.isna(texto):
        return []

    t = normalizar_para_modelo(texto)
    tokens = t.split()
    encontrados = []

    def es_numero(token):
        return bool(re.fullmatch(r"\d+(?:[.,]\d+)?", token))

    def es_palabra(token):
        return bool(re.fullmatch(r"[a-z]+", token))

    i = 0
    while i < len(tokens):
        token = tokens[i]

        if (
            es_numero(token)
            and i + 2 < len(tokens)
            and tokens[i + 1] == "x"
            and es_numero(tokens[i + 2])
        ):
            encontrados.append(f"{token} x {tokens[i + 2]}")
            i += 3
            continue

        if es_numero(token):
            expresion = token
            if i + 1 < len(tokens) and es_palabra(tokens[i + 1]):
                expresion += " " + tokens[i + 1]
            encontrados.append(expresion)

        i += 1

    return list(dict.fromkeys(encontrados))


def comparar_cantidades(texto_1, texto_2):
    c1 = extraer_cantidades_dinamicas(texto_1)
    c2 = extraer_cantidades_dinamicas(texto_2)
    cambio = "NO" if set(c1) == set(c2) else "SI"
    return " | ".join(c1), " | ".join(c2), cambio


def clasificar_nivel(score):
    if score >= 0.98:
        return "98-100% | CASI IDENTICA"
    elif score >= 0.95:
        return "95-<98% | MUY ALTA"
    elif score >= 0.90:
        return "90-<95% | ALTA"
    else:
        return "SIN MATCH >=90%"


def ejecutar_auditoria_similitud(con):
    print("\n" + "=" * 80)
    print(" AUDITORÍA DE SIMILITUD DINÁMICA (UNIVERSO 90% TERRITORIAL) ")
    print("=" * 80)

    limite_auditoria = 20000  # Puedes ajustar a 15000, 20000 o 25000 según prefieras

    df = con.execute(f"""
        SELECT Descripcion AS Descripcion_RAW
        FROM pareto_90_base
        WHERE Descripcion IS NOT NULL AND TRIM(Descripcion) != ''
        GROUP BY Descripcion
        ORDER BY SUM(Venta_Total) DESC
        LIMIT {limite_auditoria}
    """).df()

    n = len(df)
    if n == 0:
        print("-> [AVISO] No se encontraron descripciones en pareto_90_base para este territorio.")
        return

    print(f"-> Descripciones únicas extraídas del corte 90%: {n:,}")

    # Preservar Descripcion_RAW y preparar representaciones
    df["Clave_Cruce"] = df["Descripcion_RAW"].apply(crear_clave_cruce)
    df["Texto_Modelo"] = df["Clave_Cruce"].apply(normalizar_para_modelo)

    # 2. Vectorización TF-IDF
    vec_palabras = TfidfVectorizer(
        analyzer="word",
        ngram_range=(1, 2),
        min_df=1,
        sublinear_tf=True,
        lowercase=False,
        norm="l2",
        dtype=np.float32  # Optimización de memoria
    )

    vec_caracteres = TfidfVectorizer(
        analyzer="char_wb",
        ngram_range=(3, 5),
        min_df=1,
        sublinear_tf=True,
        lowercase=False,
        norm="l2",
        dtype=np.float32  # Optimización de memoria
    )

    X_palabras = vec_palabras.fit_transform(df["Texto_Modelo"])
    X_caracteres = vec_caracteres.fit_transform(df["Texto_Modelo"])

    X = hstack([
        X_palabras * np.float32(np.sqrt(PESO_PALABRAS)),
        X_caracteres * np.float32(np.sqrt(PESO_CARACTERES))
    ], format="csr", dtype=np.float32)
    X = normalize(X, norm="l2", axis=1, copy=False)

    # 3. Matriz por bloques adaptativos
    bloque = min(BLOQUE_DEFAULT, max(100, n // 20))
    mejor_indice = np.full(n, -1, dtype=np.int64)
    mejor_score = np.zeros(n, dtype=np.float32)

    for inicio in range(0, n, bloque):
        fin = min(inicio + bloque, n)
        sims = linear_kernel(X[inicio:fin], X)

        for fila_local, indice_global in enumerate(range(inicio, fin)):
            sims[fila_local, indice_global] = -1.0

        indices = np.argmax(sims, axis=1)
        scores = sims[np.arange(fin - inicio), indices]

        mejor_indice[inicio:fin] = indices
        mejor_score[inicio:fin] = scores

    # 4. Construcción de resultados con Descripcion_RAW intacta
    resultados = []

    for i in range(n):
        desc_raw_1 = df.at[i, "Descripcion_RAW"]  # Texto crudo 100% idéntico para JOIN
        desc_cruce_1 = df.at[i, "Clave_Cruce"]
        score = float(mejor_score[i])
        j = int(mejor_indice[i])

        cantidades_1_lista = extraer_cantidades_dinamicas(desc_cruce_1)
        cantidades_1 = " | ".join(cantidades_1_lista)

        if score < UMBRAL or j < 0:
            resultados.append({
                "Descripcion_RAW": desc_raw_1,
                "Clave_Cruce": desc_cruce_1,
                "Clave_Cruce_Match": None,
                "Similitud": None,
                "Similitud_Pct": None,
                "Nivel": "SIN MATCH >=90%",
                "Solo_en_Descripcion_1": None,
                "Solo_en_Descripcion_2": None,
                "Cantidades_1": cantidades_1 if cantidades_1 else None,
                "Cantidades_2": None,
                "Cambio_Cantidad_Medida": None,
                "Estado": "SIN MATCH >=90%"
            })
            continue

        desc_cruce_2 = df.at[j, "Clave_Cruce"]
        solo_1, solo_2 = diferencia_tokens(desc_cruce_1, desc_cruce_2)
        cantidades_1, cantidades_2, cambio_cantidad = comparar_cantidades(desc_cruce_1, desc_cruce_2)
        nivel = clasificar_nivel(score)

        if desc_cruce_1 == desc_cruce_2:
            estado = "MATCH EXACTO NORMALIZADO"
        elif cambio_cantidad == "SI":
            estado = "REVISAR CANTIDAD/MEDIDA"
        else:
            estado = nivel

        resultados.append({
            "Descripcion_RAW": desc_raw_1,
            "Clave_Cruce": desc_cruce_1,
            "Clave_Cruce_Match": desc_cruce_2,
            "Similitud": round(score, 4),
            "Similitud_Pct": round(score, 4),
            "Nivel": nivel,
            "Solo_en_Descripcion_1": solo_1 if solo_1 else None,
            "Solo_en_Descripcion_2": solo_2 if solo_2 else None,
            "Cantidades_1": cantidades_1 if cantidades_1 else None,
            "Cantidades_2": cantidades_2 if cantidades_2 else None,
            "Cambio_Cantidad_Medida": cambio_cantidad,
            "Estado": estado
        })

    df_resultado = pd.DataFrame(resultados)

    # 5. Resumen consolidado del territorio
    orden_resumen = [
        "SIN MATCH >=90%",
        "REVISAR CANTIDAD/MEDIDA",
        "90-<95% | ALTA",
        "98-100% | CASI IDENTICA",
        "MATCH EXACTO NORMALIZADO",
        "95-<98% | MUY ALTA"
    ]

    conteos = Counter(df_resultado["Estado"].fillna(""))
    total = len(df_resultado)

    filas_resumen = [{"Indicador": "Grand Total", "Cantidad": total, "Pct": 1.0}]
    for indicador in orden_resumen:
        cantidad = int(conteos.get(indicador, 0))
        filas_resumen.append({
            "Indicador": indicador,
            "Cantidad": cantidad,
            "Pct": round(cantidad / total, 4) if total else 0.0
        })

    df_resumen = pd.DataFrame(filas_resumen)

    # 6. Inyección directa en la sesión DuckDB del país
    con.register("df_temp_pares", df_resultado)
    con.execute("CREATE OR REPLACE TABLE pares_similitud_90 AS SELECT * FROM df_temp_pares")
    con.unregister("df_temp_pares")

    con.register("df_temp_resumen", df_resumen)
    con.execute("CREATE OR REPLACE TABLE resumen_similitud_90 AS SELECT * FROM df_temp_resumen")
    con.unregister("df_temp_resumen")

    con_match = total - int(conteos.get("SIN MATCH >=90%", 0))
    print(f"-> [OK] Similitud completada: {total:,} registros procesados | Con Match >= 90%: {con_match:,}")