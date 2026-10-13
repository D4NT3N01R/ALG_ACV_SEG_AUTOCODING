# -*- coding: utf-8 -*-
"""
COMPARADOR Y AUDITOR DE VARIANZA DE AUTOCODIFICACIÓN (RAW VIEJO VS DATA SYSTEM ACTUAL)
- Conciliación matemática exacta por estado: Inicial, Mantenidos, Salidas, Entradas y Final.
- Desglose granular de causa raíz para cada ítem que cambió de estatus.
- Extracción de EAN Previo y Actual, Descripciones, LPC e Item_Type de OGRDS.
- Detalle SKU por SKU con trazabilidad completa y venta valor impactada.
- Exportación ejecutiva en Excel con formato corporativo.
"""

import glob
import os
import re
import time
import duckdb
import pandas as pd
import xlsxwriter

from config import BASE_OUT_DIR, PAISES

DIR_VIEJO = r"C:\Projects\MELI\Pipe_AutoCode\PONDERACION_SALIDA_FINAL"
DIR_NUEVO = BASE_OUT_DIR
DIR_SALIDA_COMP = "COMPARATIVO_AUTOCODING_SALIDA"


def limpiar_texto_xml(val) -> str:
    if val is None or pd.isna(val):
        return ""
    return re.sub(r"[\x00-\x08\x0B-\x0C\x0E-\x1F]", "", str(val)).strip()


def normalizar_col(col_name: str) -> str:
    return str(col_name).strip().upper().replace(" ", "_").replace("-", "_")


def resolver_archivo(directorio: str, pais: str) -> str:
    exacto = os.path.join(
        directorio, f"MELI_{pais}_Auditoria_Autocoding_Final.xlsx"
    )
    if os.path.exists(exacto):
        return exacto
    candidatos = glob.glob(os.path.join(directorio, f"*{pais}*.xlsx"))
    candidatos = [
        c
        for c in candidatos
        if not os.path.basename(c).startswith("~$")
        and not os.path.basename(c).startswith("COMPARATIVO")
    ]
    if candidatos:
        candidatos.sort(key=os.path.getmtime, reverse=True)
        return candidatos[0]
    return exacto


def cargar_hojas_items(ruta_excel: str) -> pd.DataFrame:
    if not os.path.exists(ruta_excel):
        raise FileNotFoundError(f"No existe el archivo: {ruta_excel}")

    try:
        xl = pd.ExcelFile(ruta_excel, engine="calamine")
    except Exception:
        xl = pd.ExcelFile(ruta_excel)

    sheet_names = xl.sheet_names

    hojas_objetivo = [
        h
        for h in sheet_names
        if "TOTAL" in h.upper() and ("ITEM" in h.upper() or "ITEMS" in h.upper())
    ]
    if not hojas_objetivo:
        hojas_objetivo = [
            h
            for h in sheet_names
            if "90%" in h.upper()
            and ("ITEM" in h.upper() or "ITEMS" in h.upper())
            and not any(
                excl in h.upper() for excl in ["LEVEL", "CATEGORIA", "CATEGORY"]
            )
        ]

    if not hojas_objetivo:
        raise ValueError(
            f"No se localizaron hojas de ítems en '{ruta_excel}'. Hojas: {sheet_names}"
        )

    hojas_objetivo.sort()
    dfs = []
    for h in hojas_objetivo:
        try:
            df_part = pd.read_excel(
                xl, sheet_name=h, engine="calamine", dtype=str
            )
        except Exception:
            df_part = pd.read_excel(xl, sheet_name=h, dtype=str)
        dfs.append(df_part)

    df_full = pd.concat(dfs, ignore_index=True)
    cols_map = {c: normalizar_col(c) for c in df_full.columns}

    def buscar_col(keywords):
        for k, norm in cols_map.items():
            if any(w in norm for w in keywords):
                return k
        return None

    c_sku = (
        buscar_col(["SKU", "INTERNAL_CODE", "CODE"]) or df_full.columns[0]
    )
    c_ean = buscar_col(["EAN", "BARCODE", "PREDICTED_BARCODE"])
    c_desc = (
        buscar_col(["DESCRIPCION", "PRODUCTO", "DESC"]) or df_full.columns[6]
    )
    c_lpc = buscar_col(["LPC", "OGRDS"]) or df_full.columns[2]
    c_type = buscar_col(["ITEM_TYPE", "TYPE", "TIPO"]) or df_full.columns[3]
    c_status = (
        buscar_col(["STATUS_AUTOCODING", "STATUS", "AUTOCOD"])
        or df_full.columns[5]
    )
    c_vta = buscar_col(["VENTA_VALOR", "VENTA", "VALOR", "SALES"])

    df_clean = pd.DataFrame({
        "SKU": (
            df_full[c_sku]
            .astype(str)
            .str.replace(r"\.0$", "", regex=True)
            .str.strip()
        ),
        "EAN": (
            df_full[c_ean]
            .fillna("SIN EAN")
            .astype(str)
            .str.replace(r"\.0$", "", regex=True)
            .str.strip()
            if c_ean
            else "SIN EAN"
        ),
        "Descripcion": (
            df_full[c_desc].fillna("SIN DESCRIPCION").astype(str).str.strip()
        ),
        "LPC": df_full[c_lpc].fillna("NO MATCH").astype(str).str.strip(),
        "Item_Type": (
            df_full[c_type].fillna("NO MATCH").astype(str).str.strip()
        ),
        "Status_Autocoding": (
            df_full[c_status].fillna("SIN STATUS").astype(str).str.strip()
        ),
        "Venta_Valor": (
            pd.to_numeric(
                df_full[c_vta].str.replace(r"[\$,]", "", regex=True),
                errors="coerce",
            ).fillna(0.0)
            if c_vta
            else 0.0
        ),
    })

    return df_clean[df_clean["SKU"] != ""]


def auditar_pais(pais: str):
    t0 = time.time()
    ruta_vieja = resolver_archivo(DIR_VIEJO, pais)
    ruta_nueva = resolver_archivo(DIR_NUEVO, pais)

    print("\n" + "=" * 80)
    print(f"AUDITORÍA Y CONCILIACIÓN EXACTA DE AUTOCODIFICACIÓN: {pais}")
    print(f"-> Base Anterior (RAW / Histórica): {os.path.abspath(ruta_vieja)}")
    print(f"-> Base Actual (DATA SYSTEM)      : {os.path.abspath(ruta_nueva)}")
    print("=" * 80)

    if not os.path.exists(ruta_vieja):
        print(f"[ALERTA] Archivo previo no localizado: '{ruta_vieja}'. Saltando.")
        return
    if not os.path.exists(ruta_nueva):
        print(f"[ALERTA] Archivo actual no localizado: '{ruta_nueva}'. Saltando.")
        return

    df_viejo = cargar_hojas_items(ruta_vieja)
    df_nuevo = cargar_hojas_items(ruta_nueva)

    con = duckdb.connect()
    con.register("df_v", df_viejo)
    con.register("df_n", df_nuevo)

    con.execute("""
    CREATE OR REPLACE TABLE base_v AS
    SELECT 
        LPAD(REGEXP_REPLACE(SKU, '[^0-9A-Za-z]', '', 'g'), 13, '0') AS SKU_NORM,
        CASE 
            WHEN TRIM(EAN) IN ('', '0', 'nan', 'NaN', 'None', 'SIN EAN') THEN 'SIN EAN'
            ELSE TRIM(EAN)
        END AS EAN,
        Descripcion, LPC, Item_Type, Status_Autocoding
    FROM df_v;

    CREATE OR REPLACE TABLE base_n AS
    SELECT 
        LPAD(REGEXP_REPLACE(SKU, '[^0-9A-Za-z]', '', 'g'), 13, '0') AS SKU_NORM,
        CASE 
            WHEN TRIM(EAN) IN ('', '0', 'nan', 'NaN', 'None', 'SIN EAN') THEN 'SIN EAN'
            ELSE TRIM(EAN)
        END AS EAN,
        Descripcion, LPC, Item_Type, Status_Autocoding, Venta_Valor
    FROM df_n;
    """)

    # 1. Matriz de Flujos de Conciliación
    df_conciliacion = con.execute("""
    WITH orden_estatus AS (
        SELECT 'AUTOCODING' AS Status, 1 AS ord
        UNION ALL SELECT 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN', 2
        UNION ALL SELECT 'NUEVA DESCRIPCIÓN CON MÁS DE UN SKU', 3
        UNION ALL SELECT 'NUEVA DESCRIPCIÓN CON SKU ÚNICO', 4
    ),
    raw_inicial AS (
        SELECT Status_Autocoding AS Status, COUNT(*) AS Cnt_Inicial
        FROM base_v
        GROUP BY Status_Autocoding
    ),
    mantenidos AS (
        SELECT v.Status_Autocoding AS Status, COUNT(*) AS Cnt_Mantenidos
        FROM base_v v
        JOIN base_n n ON v.SKU_NORM = n.SKU_NORM
        WHERE v.Status_Autocoding = n.Status_Autocoding
        GROUP BY v.Status_Autocoding
    ),
    salidas AS (
        SELECT v.Status_Autocoding AS Status, COUNT(*) AS Cnt_Salidas
        FROM base_v v
        LEFT JOIN base_n n ON v.SKU_NORM = n.SKU_NORM
        WHERE n.SKU_NORM IS NULL OR v.Status_Autocoding != n.Status_Autocoding
        GROUP BY v.Status_Autocoding
    ),
    entradas AS (
        SELECT n.Status_Autocoding AS Status, COUNT(*) AS Cnt_Entradas
        FROM base_n n
        LEFT JOIN base_v v ON n.SKU_NORM = v.SKU_NORM
        WHERE v.SKU_NORM IS NULL OR v.Status_Autocoding != n.Status_Autocoding
        GROUP BY n.Status_Autocoding
    ),
    sistema_actual AS (
        SELECT Status_Autocoding AS Status, COUNT(*) AS Cnt_Actual
        FROM base_n
        GROUP BY Status_Autocoding
    ),
    totales AS (
        SELECT 
            (SELECT COUNT(*) FROM base_v) AS Tot_Inicial,
            (SELECT COUNT(*) FROM base_n) AS Tot_Actual
    )
    SELECT 
        o.Status AS Estatus_Autocodificacion,
        COALESCE(r.Cnt_Inicial, 0) AS Base_Inicial_RAW,
        ROUND(COALESCE(r.Cnt_Inicial, 0) * 1.0 / NULLIF(tot.Tot_Inicial, 0), 4) AS Pct_Base_Inicial,
        COALESCE(m.Cnt_Mantenidos, 0) AS Se_Mantuvieron_Mismo_Estatus,
        ROUND(COALESCE(m.Cnt_Mantenidos, 0) * 1.0 / NULLIF(r.Cnt_Inicial, 0), 4) AS Pct_Retencion_Estatus,
        COALESCE(s.Cnt_Salidas, 0) AS Salieron_A_Otros_Estatus,
        COALESCE(e.Cnt_Entradas, 0) AS Entraron_De_Otros_Estatus,
        COALESCE(a.Cnt_Actual, 0) AS Base_Final_DATA_SYSTEM,
        ROUND(COALESCE(a.Cnt_Actual, 0) * 1.0 / NULLIF(tot.Tot_Actual, 0), 4) AS Pct_Base_Final,
        (COALESCE(a.Cnt_Actual, 0) - COALESCE(r.Cnt_Inicial, 0)) AS Variacion_Neta_SKUs,
        ROUND((COALESCE(a.Cnt_Actual, 0) * 1.0 / NULLIF(tot.Tot_Actual, 0)) - 
              (COALESCE(r.Cnt_Inicial, 0) * 1.0 / NULLIF(tot.Tot_Inicial, 0)), 4) AS Variacion_Neta_Pct
    FROM orden_estatus o
    CROSS JOIN totales tot
    LEFT JOIN raw_inicial r ON o.Status = r.Status
    LEFT JOIN mantenidos m ON o.Status = m.Status
    LEFT JOIN salidas s ON o.Status = s.Status
    LEFT JOIN entradas e ON o.Status = e.Status
    LEFT JOIN sistema_actual a ON o.Status = a.Status
    ORDER BY o.ord ASC;
    """).fetchdf()

    # 2. Desglose Específico de Salidas de Autocoding (con EAN previo y nuevo)
    con.execute("""
    CREATE OR REPLACE TABLE drop_autocoding_detalle AS
    SELECT 
        v.SKU_NORM AS SKU,
        CASE 
            WHEN UPPER(TRIM(v.Item_Type)) = 'STANDARD' THEN 'SI' 
            ELSE 'NO' 
        END AS Era_Standard_Previamente,
        COALESCE(NULLIF(TRIM(n.EAN), ''), 'SIN EAN') AS EAN_Base_Actual,
        COALESCE(NULLIF(TRIM(v.EAN), ''), 'SIN EAN') AS EAN_Base_Previa,
        v.Descripcion AS Descripcion_Base_Previa,
        COALESCE(n.Descripcion, 'NO PRESENTE EN BASE ACTUAL') AS Descripcion_Base_Actual,
        v.Status_Autocoding AS Status_Previo,
        COALESCE(n.Status_Autocoding, 'SIN VENTA EN EXTRACCIÓN ORACLE') AS Status_Actual,
        v.Item_Type AS Item_Type_Previo,
        COALESCE(n.Item_Type, 'NO MATCH') AS Item_Type_OGRDS_Actual,
        v.LPC AS LPC_Previo,
        COALESCE(n.LPC, 'NO MATCH') AS LPC_OGRDS_Actual,
        ROUND(COALESCE(n.Venta_Valor, 0.0), 2) AS Venta_Valor_Actual,
        CASE 
            WHEN n.SKU_NORM IS NULL 
                THEN '1. Sin transacciones en extracción Oracle RAWDATA (Periodo / Cadena excluida)'
            WHEN n.LPC IN ('NO MATCH', '', 'NULL') 
                THEN '2. Sin coincidencia de catálogo OGRDS en base actual (LPC NO MATCH)'
            WHEN UPPER(TRIM(v.Item_Type)) = 'STANDARD' AND UPPER(TRIM(n.Item_Type)) = 'CONSOLIDATED'
                THEN '3. Reclasificado en OGRDS: Pasó de Standard a CONSOLIDATED (Regla: sólo Standard autocodifica)'
            WHEN UPPER(TRIM(v.Item_Type)) = 'STANDARD' AND UPPER(TRIM(n.Item_Type)) = 'PRODUCT GROUP'
                THEN '4. Reclasificado en OGRDS: Pasó de Standard a PRODUCT GROUP'
            WHEN UPPER(TRIM(v.Item_Type)) = 'STANDARD' AND UPPER(TRIM(n.Item_Type)) LIKE '%(IN)%'
                THEN '5. Reclasificado en OGRDS: Pasó de Standard a bolsa (IN)'
            WHEN UPPER(TRIM(v.Item_Type)) = 'STANDARD' AND UPPER(TRIM(n.Item_Type)) LIKE '%(OUT)%'
                THEN '6. Reclasificado en OGRDS: Pasó de Standard a bolsa (OUT)'
            WHEN UPPER(TRIM(v.Item_Type)) = 'STANDARD' AND n.Status_Autocoding = 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN'
                THEN '7. Es Standard pero desplazado a secundario (un SKU hermano líder tomó el Autocoding)'
            WHEN UPPER(TRIM(v.Item_Type)) = 'STANDARD' AND n.Status_Autocoding = 'NUEVA DESCRIPCIÓN CON SKU ÚNICO'
                THEN '8. Es Standard pero degradado a SKU Único (cambio en texto de descripción / sin líder en lote)'
            WHEN UPPER(TRIM(v.Item_Type)) = 'STANDARD' AND n.Status_Autocoding = 'NUEVA DESCRIPCIÓN CON MÁS DE UN SKU'
                THEN '9. Es Standard pero degradado a Múltiple SKU (cambio en texto de descripción en el lote)'
            WHEN UPPER(TRIM(v.Item_Type)) != 'STANDARD' AND UPPER(TRIM(v.Item_Type)) = 'CONSOLIDATED'
                THEN '10. Depuración de catálogo previo: Era CONSOLIDATED con NanKey comodín (falso positivo corregido)'
            WHEN UPPER(TRIM(v.Item_Type)) != 'STANDARD' AND (UPPER(TRIM(v.Item_Type)) LIKE '%(IN)%' OR UPPER(TRIM(v.Item_Type)) LIKE '%(OUT)%')
                THEN '11. Depuración de catálogo previo: Era bolsa (IN)/(OUT) con NanKey comodín (falso positivo corregido)'
            WHEN UPPER(TRIM(v.Item_Type)) != 'STANDARD'
                THEN '12. Depuración de catálogo previo: Era ' || UPPER(TRIM(COALESCE(v.Item_Type, 'NO STANDARD'))) || ' (falso positivo corregido)'
            ELSE '13. Otra variación de catálogo o jerarquía'
        END AS Causa_Raiz_Especifica
    FROM base_v v
    LEFT JOIN base_n n ON v.SKU_NORM = n.SKU_NORM
    WHERE v.Status_Autocoding = 'AUTOCODING'
      AND (n.SKU_NORM IS NULL OR n.Status_Autocoding != 'AUTOCODING');
    """)

    df_causas_salidas = con.execute("""
    SELECT 
        Causa_Raiz_Especifica,
        COUNT(*) AS Cantidad_SKUs,
        ROUND(COUNT(*) * 1.0 / NULLIF((SELECT COUNT(*) FROM drop_autocoding_detalle), 0), 4) AS Pct_Del_Total_Salidas,
        ROUND(SUM(Venta_Valor_Actual), 2) AS Venta_Valor_Impactada
    FROM drop_autocoding_detalle
    GROUP BY Causa_Raiz_Especifica
    ORDER BY 2 DESC;
    """).fetchdf()

    # 3. Entradas Nuevas a Autocoding (con EAN previo y nuevo)
    con.execute("""
    CREATE OR REPLACE TABLE entradas_autocoding_detalle AS
    SELECT 
        n.SKU_NORM AS SKU,
        COALESCE(NULLIF(TRIM(n.EAN), ''), 'SIN EAN') AS EAN_Base_Actual,
        COALESCE(NULLIF(TRIM(v.EAN), ''), 'SIN EAN') AS EAN_Base_Previa,
        COALESCE(v.Status_Autocoding, 'NO EXISTÍA EN BASE PREVIA') AS Status_Previo,
        n.Status_Autocoding AS Status_Actual,
        n.Item_Type AS Item_Type_OGRDS_Actual,
        n.LPC AS LPC_OGRDS_Actual,
        COALESCE(v.Descripcion, 'NO PRESENTE EN BASE PREVIA') AS Descripcion_Base_Previa,
        n.Descripcion AS Descripcion_Base_Actual,
        ROUND(n.Venta_Valor, 2) AS Venta_Valor_Actual,
        CASE 
            WHEN v.SKU_NORM IS NULL 
                THEN 'SKU nuevo incorporado en la extracción actual que cumplió criterio Standard con LPC'
            WHEN v.Status_Autocoding = 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN' 
                THEN 'Promovido desde Posible Autocoding a Líder Autocodificado en la extracción actual'
            WHEN v.Status_Autocoding LIKE '%NUEVA DESCRIPCIÓN%' 
                THEN 'Promovido desde Nueva Descripción por cruce directo Standard con LPC en OGRDS actual'
            ELSE 'Transición desde otro estatus previo'
        END AS Origen_Entrada
    FROM base_n n
    LEFT JOIN base_v v ON n.SKU_NORM = v.SKU_NORM
    WHERE n.Status_Autocoding = 'AUTOCODING'
      AND (v.SKU_NORM IS NULL OR v.Status_Autocoding != 'AUTOCODING');
    """)

    df_causas_entradas = con.execute("""
    SELECT 
        Origen_Entrada,
        COUNT(*) AS Cantidad_SKUs,
        ROUND(COUNT(*) * 1.0 / NULLIF((SELECT COUNT(*) FROM entradas_autocoding_detalle), 0), 4) AS Pct_Del_Total_Entradas,
        ROUND(SUM(Venta_Valor_Actual), 2) AS Venta_Valor_Impactada
    FROM entradas_autocoding_detalle
    GROUP BY Origen_Entrada
    ORDER BY 2 DESC;
    """).fetchdf()

    tot_salidas = con.execute(
        "SELECT COUNT(*) FROM drop_autocoding_detalle"
    ).fetchone()[0]
    tot_entradas = con.execute(
        "SELECT COUNT(*) FROM entradas_autocoding_detalle"
    ).fetchone()[0]
    print(f"-> Salidas brutas de Autocoding : {tot_salidas:,} SKUs")
    print(f"-> Entradas nuevas a Autocoding: {tot_entradas:,} SKUs")
    print(f"-> Variación neta               : {tot_entradas - tot_salidas:,} SKUs")

    # 4. Generación del Archivo Excel
    os.makedirs(DIR_SALIDA_COMP, exist_ok=True)
    out_path = os.path.join(
        DIR_SALIDA_COMP, f"MELI_{pais}_Comparativo_Varianza_Autocoding.xlsx"
    )

    wb = xlsxwriter.Workbook(out_path, {"constant_memory": False})

    fmt_title = wb.add_format(
        {"bold": True, "font_size": 13, "font_color": "#1B365D"}
    )
    fmt_sec_hdr = wb.add_format({
        "bold": True,
        "bg_color": "#1B365D",
        "font_color": "white",
        "font_size": 10,
        "border": 1,
    })
    fmt_tbl_hdr = wb.add_format({
        "bold": True,
        "bg_color": "#2F5597",
        "font_color": "white",
        "align": "center",
        "font_size": 9,
        "border": 1,
    })
    fmt_txt = wb.add_format({"font_size": 9, "border": 1})
    fmt_center = wb.add_format(
        {"font_size": 9, "border": 1, "align": "center"}
    )
    fmt_int = wb.add_format(
        {"num_format": "#,##0", "font_size": 9, "border": 1, "align": "right"}
    )
    fmt_c = wb.add_format({
        "num_format": "$#,##0.00",
        "font_size": 9,
        "border": 1,
        "align": "right",
    })
    fmt_p = wb.add_format(
        {"num_format": "0.00%", "font_size": 9, "border": 1, "align": "right"}
    )
    fmt_total = wb.add_format(
        {"bold": True, "bg_color": "#D9E1F2", "font_size": 9, "border": 1}
    )
    fmt_total_int = wb.add_format({
        "bold": True,
        "bg_color": "#D9E1F2",
        "num_format": "#,##0",
        "font_size": 9,
        "border": 1,
        "align": "right",
    })
    fmt_total_c = wb.add_format({
        "bold": True,
        "bg_color": "#D9E1F2",
        "num_format": "$#,##0.00",
        "font_size": 9,
        "border": 1,
        "align": "right",
    })

    # PESTAÑA 1: Resumen de Conciliación
    ws_res = wb.add_worksheet("Resumen_Conciliacion")
    ws_res.hide_gridlines(2)
    ws_res.write(
        "A1",
        f"CONCILIACIÓN INTEGRAL DE AUTOCODIFICACIÓN ({pais})",
        fmt_title,
    )

    # I. Matriz de Flujos
    ws_res.merge_range(
        "A3:K3",
        "I. MATRIZ DE CONCILIACIÓN DE FLUJOS (INICIAL -> MANTENIDOS -> SALIDAS -> ENTRADAS -> FINAL)",
        fmt_sec_hdr,
    )
    cols_flujo = [
        "Estatus de Autocodificación",
        "Base Previa (RAW)",
        "% Previa",
        "Se Mantuvieron (Mismo Estatus)",
        "% Retención",
        "Salieron (A Otros Estatus)",
        "Entraron (De Otros Estatus)",
        "Base Actual (DATA SYSTEM)",
        "% Actual",
        "Variación Neta SKUs",
        "Variación Neta %",
    ]
    for c_idx, h in enumerate(cols_flujo):
        ws_res.write(3, c_idx, h, fmt_tbl_hdr)

    for r_idx, row in df_conciliacion.iterrows():
        f = 4 + r_idx
        ws_res.write(f, 0, row["Estatus_Autocodificacion"], fmt_txt)
        ws_res.write(f, 1, row["Base_Inicial_RAW"], fmt_int)
        ws_res.write(f, 2, row["Pct_Base_Inicial"], fmt_p)
        ws_res.write(f, 3, row["Se_Mantuvieron_Mismo_Estatus"], fmt_int)
        ws_res.write(f, 4, row["Pct_Retencion_Estatus"], fmt_p)
        ws_res.write(f, 5, row["Salieron_A_Otros_Estatus"], fmt_int)
        ws_res.write(f, 6, row["Entraron_De_Otros_Estatus"], fmt_int)
        ws_res.write(f, 7, row["Base_Final_DATA_SYSTEM"], fmt_int)
        ws_res.write(f, 8, row["Pct_Base_Final"], fmt_p)
        ws_res.write(f, 9, row["Variacion_Neta_SKUs"], fmt_int)
        ws_res.write(f, 10, row["Variacion_Neta_Pct"], fmt_p)

    f_tot = 4 + len(df_conciliacion)
    ws_res.write(f_tot, 0, "Grand Total", fmt_total)
    ws_res.write(f_tot, 1, df_conciliacion["Base_Inicial_RAW"].sum(), fmt_total_int)
    ws_res.write(f_tot, 2, 1.0, fmt_p)
    ws_res.write(f_tot, 3, df_conciliacion["Se_Mantuvieron_Mismo_Estatus"].sum(), fmt_total_int)
    ws_res.write(f_tot, 4, "-", fmt_center)
    ws_res.write(f_tot, 5, df_conciliacion["Salieron_A_Otros_Estatus"].sum(), fmt_total_int)
    ws_res.write(f_tot, 6, df_conciliacion["Entraron_De_Otros_Estatus"].sum(), fmt_total_int)
    ws_res.write(f_tot, 7, df_conciliacion["Base_Final_DATA_SYSTEM"].sum(), fmt_total_int)
    ws_res.write(f_tot, 8, 1.0, fmt_p)
    ws_res.write(f_tot, 9, df_conciliacion["Variacion_Neta_SKUs"].sum(), fmt_total_int)
    ws_res.write(f_tot, 10, 0.0, fmt_p)

    # II. Desglose Específico de Salidas de Autocoding
    r_sal = f_tot + 3
    ws_res.merge_range(
        r_sal,
        0,
        r_sal,
        3,
        f"II. DESGLOSE ESPECÍFICO DE CAUSA RAÍZ (TOTAL {tot_salidas:,} SKUs QUE DEJARON DE SER AUTOCODING)",
        fmt_sec_hdr,
    )
    for c_idx, h in enumerate([
        "Causa Raíz Diagnosticada",
        "Cantidad SKUs",
        "% del Total Salidas",
        "Venta Valor Impactada",
    ]):
        ws_res.write(r_sal + 1, c_idx, h, fmt_tbl_hdr)

    for r_idx, row in df_causas_salidas.iterrows():
        f = r_sal + 2 + r_idx
        ws_res.write(f, 0, row["Causa_Raiz_Especifica"], fmt_txt)
        ws_res.write(f, 1, row["Cantidad_SKUs"], fmt_int)
        ws_res.write(f, 2, row["Pct_Del_Total_Salidas"], fmt_p)
        ws_res.write(f, 3, row["Venta_Valor_Impactada"], fmt_c)

    f_tot_sal = r_sal + 2 + len(df_causas_salidas)
    ws_res.write(f_tot_sal, 0, "Total Salidas de Autocoding", fmt_total)
    ws_res.write(f_tot_sal, 1, df_causas_salidas["Cantidad_SKUs"].sum(), fmt_total_int)
    ws_res.write(f_tot_sal, 2, 1.0, fmt_p)
    ws_res.write(f_tot_sal, 3, df_causas_salidas["Venta_Valor_Impactada"].sum(), fmt_total_c)

    # III. Desglose de Entradas Nuevas
    r_ent = f_tot_sal + 3
    ws_res.merge_range(
        r_ent,
        0,
        r_ent,
        3,
        f"III. DESGLOSE DE NUEVAS ENTRADAS A AUTOCODING (TOTAL {tot_entradas:,} SKUs PROMOVIDOS)",
        fmt_sec_hdr,
    )
    for c_idx, h in enumerate([
        "Origen de la Promoción a Autocoding",
        "Cantidad SKUs",
        "% del Total Entradas",
        "Venta Valor Aportada",
    ]):
        ws_res.write(r_ent + 1, c_idx, h, fmt_tbl_hdr)

    for r_idx, row in df_causas_entradas.iterrows():
        f = r_ent + 2 + r_idx
        ws_res.write(f, 0, row["Origen_Entrada"], fmt_txt)
        ws_res.write(f, 1, row["Cantidad_SKUs"], fmt_int)
        ws_res.write(f, 2, row["Pct_Del_Total_Entradas"], fmt_p)
        ws_res.write(f, 3, row["Venta_Valor_Impactada"], fmt_c)

    f_tot_ent = r_ent + 2 + len(df_causas_entradas)
    ws_res.write(f_tot_ent, 0, "Total Nuevas Entradas", fmt_total)
    ws_res.write(f_tot_ent, 1, df_causas_entradas["Cantidad_SKUs"].sum(), fmt_total_int)
    ws_res.write(f_tot_ent, 2, 1.0, fmt_p)
    ws_res.write(f_tot_ent, 3, df_causas_entradas["Venta_Valor_Impactada"].sum(), fmt_total_c)

    ws_res.set_column("A:A", 54)
    ws_res.set_column("B:K", 20)

    # PESTAÑA 2: Detalle SKU por SKU de Salidas de Autocoding (con EAN previo y actual)
    ws_sal = wb.add_worksheet("Detalle_Salidas_Autocoding")
    ws_sal.hide_gridlines(2)
    ws_sal.freeze_panes(1, 0)

    hdrs_sal = [
        "SKU (Internal Code)",
        "Era_Standard_Previamente",
        "EAN_Base_Actual",
        "EAN_Base_Previa",
        "Descripcion_Base_Actual",
        "Descripcion_Base_Previa",
        "Status_Previo",
        "Status_Actual",
        "Item_Type_Previo",
        "Item_Type_OGRDS_Actual",
        "LPC_Previo",
        "LPC_OGRDS_Actual",
        "Venta_Valor_Actual",
        "Causa_Raiz_Especifica",
    ]
    for c_idx, h in enumerate(hdrs_sal):
        ws_sal.write(0, c_idx, h, fmt_tbl_hdr)

    cur_sal = con.cursor()
    cur_sal.execute("""
        SELECT 
            SKU, Era_Standard_Previamente, EAN_Base_Actual, EAN_Base_Previa,
            Descripcion_Base_Actual, Descripcion_Base_Previa,
            Status_Previo, Status_Actual, Item_Type_Previo, Item_Type_OGRDS_Actual,
            LPC_Previo, LPC_OGRDS_Actual, Venta_Valor_Actual, Causa_Raiz_Especifica
        FROM drop_autocoding_detalle
        ORDER BY Venta_Valor_Actual DESC
    """)

    r_out = 1
    while True:
        chunk = cur_sal.fetchmany(50000)
        if not chunk:
            break
        for row in chunk:
            ws_sal.write_string(r_out, 0, limpiar_texto_xml(row[0]), fmt_center)
            ws_sal.write_string(r_out, 1, limpiar_texto_xml(row[1]), fmt_center)
            ws_sal.write_string(r_out, 2, limpiar_texto_xml(row[2]), fmt_center)
            ws_sal.write_string(r_out, 3, limpiar_texto_xml(row[3]), fmt_center)
            ws_sal.write_string(r_out, 4, limpiar_texto_xml(row[4]), fmt_txt)
            ws_sal.write_string(r_out, 5, limpiar_texto_xml(row[5]), fmt_txt)
            ws_sal.write_string(r_out, 6, limpiar_texto_xml(row[6]), fmt_txt)
            ws_sal.write_string(r_out, 7, limpiar_texto_xml(row[7]), fmt_txt)
            ws_sal.write_string(r_out, 8, limpiar_texto_xml(row[8]), fmt_center)
            ws_sal.write_string(r_out, 9, limpiar_texto_xml(row[9]), fmt_center)
            ws_sal.write_string(r_out, 10, limpiar_texto_xml(row[10]), fmt_txt)
            ws_sal.write_string(r_out, 11, limpiar_texto_xml(row[11]), fmt_txt)
            ws_sal.write_number(r_out, 12, float(row[12] or 0.0), fmt_c)
            ws_sal.write_string(r_out, 13, limpiar_texto_xml(row[13]), fmt_txt)
            r_out += 1
    cur_sal.close()

    ws_sal.set_column("A:D", 18)  # SKU, EANs
    ws_sal.set_column("E:F", 45)  # Descripciones
    ws_sal.set_column("G:H", 35)  # Status
    ws_sal.set_column("I:J", 22)  # Item_Types
    ws_sal.set_column("K:L", 25)  # LPCs
    ws_sal.set_column("M:M", 18)  # Venta
    ws_sal.set_column("N:N", 55)  # Causa Raiz

    # PESTAÑA 3: Detalle SKU por SKU de Nuevas Entradas a Autocoding (con EAN previo y actual)
    ws_ent = wb.add_worksheet("Detalle_Entradas_Autocoding")
    ws_ent.hide_gridlines(2)
    ws_ent.freeze_panes(1, 0)

    hdrs_ent = [
        "SKU (Internal Code)",
        "EAN_Base_Actual",
        "EAN_Base_Previa",
        "Status_Previo",
        "Status_Actual",
        "Item_Type_OGRDS_Actual",
        "LPC_OGRDS_Actual",
        "Descripcion_Base_Actual",
        "Descripcion_Base_Previa",
        "Venta_Valor_Actual",
        "Origen_Entrada",
    ]
    for c_idx, h in enumerate(hdrs_ent):
        ws_ent.write(0, c_idx, h, fmt_tbl_hdr)

    cur_ent = con.cursor()
    cur_ent.execute("""
        SELECT 
            SKU, EAN_Base_Actual, EAN_Base_Previa,
            Status_Previo, Status_Actual, Item_Type_OGRDS_Actual, LPC_OGRDS_Actual,
            Descripcion_Base_Actual, Descripcion_Base_Previa, Venta_Valor_Actual, Origen_Entrada
        FROM entradas_autocoding_detalle
        ORDER BY Venta_Valor_Actual DESC
    """)

    r_out = 1
    while True:
        chunk = cur_ent.fetchmany(50000)
        if not chunk:
            break
        for row in chunk:
            ws_ent.write_string(r_out, 0, limpiar_texto_xml(row[0]), fmt_center)
            ws_ent.write_string(r_out, 1, limpiar_texto_xml(row[1]), fmt_center)
            ws_ent.write_string(r_out, 2, limpiar_texto_xml(row[2]), fmt_center)
            ws_ent.write_string(r_out, 3, limpiar_texto_xml(row[3]), fmt_txt)
            ws_ent.write_string(r_out, 4, limpiar_texto_xml(row[4]), fmt_txt)
            ws_ent.write_string(r_out, 5, limpiar_texto_xml(row[5]), fmt_center)
            ws_ent.write_string(r_out, 6, limpiar_texto_xml(row[6]), fmt_txt)
            ws_ent.write_string(r_out, 7, limpiar_texto_xml(row[7]), fmt_txt)
            ws_ent.write_string(r_out, 8, limpiar_texto_xml(row[8]), fmt_txt)
            ws_ent.write_number(r_out, 9, float(row[9] or 0.0), fmt_c)
            ws_ent.write_string(r_out, 10, limpiar_texto_xml(row[10]), fmt_txt)
            r_out += 1
    cur_ent.close()

    ws_ent.set_column("A:C", 18)  # SKU, EANs
    ws_ent.set_column("D:E", 35)  # Status
    ws_ent.set_column("F:G", 25)  # Item_Type, LPC
    ws_ent.set_column("H:I", 45)  # Descripciones
    ws_ent.set_column("J:J", 18)  # Venta
    ws_ent.set_column("K:K", 55)  # Origen

    wb.close()
    con.close()

    print(
        f"-> [ÉXITO] Archivo generado en {time.time() - t0:.2f} s:"
        f" {os.path.abspath(out_path)}"
    )


def main():
    print("=" * 80)
    print("AUDITOR EJECUTIVO DE VARIACIÓN Y TRAZABILIDAD DE AUTOCODIFICACIÓN")
    print(f"Países a procesar: {PAISES}")
    print("=" * 80)

    for p in PAISES:
        auditar_pais(p.strip().upper())


if __name__ == "__main__":
    main()