# -*- coding: utf-8 -*-
"""
Motor Relacional DuckDB Puro (Optimizado para Datasets Masivos / 50M+ filas):
- Ingesta en modo VIEW (cero materialización de 53M filas en RAM, streaming columnar directo).
- PRAGMA preserve_insertion_order = false para acelerar agregaciones de alta densidad.
- Bypass de Regex en SKU cuando ya viene normalizado a 13 dígitos desde el integrador.
- Pasa pasivamente 'LPC Sugerida_y_Normalizada', 'LPC_FINAL_SUGERIDA' y 'STATUS_RECUPERADO'.
- Balanceo Cap-and-Trade 90.99% nativo y métricas basadas en la propuesta validada.
"""

import os
import duckdb
import pandas as pd

from config import (
    PAISES,
    BASE_OUT_DIR,
    FILE_INPUT_PARQUET,
    FILE_PHARMA,
    FILE_PERECEDEROS,
    UMBRAL_PAIS,
    FILAS_MAX_POR_HOJA,
    MAPA_ISO
)


class ACVDataEngine:
    def __init__(self, filtro_pais: str):
        self.filtro_pais = filtro_pais.upper()
        self.iso2 = MAPA_ISO.get(self.filtro_pais, self.filtro_pais[:2])
        self.con = duckdb.connect()

    def extraer_transacciones(self):
        # Desactivar preservación de orden ahorra hasta un 40% de memoria en 50M+ filas
        self.con.execute("""
            PRAGMA threads = 8;
            PRAGMA memory_limit = '14GB';
            PRAGMA preserve_insertion_order = false;
        """)

        archivo_in = FILE_INPUT_PARQUET
        if not os.path.exists(archivo_in):
            candidatos = [
                FILE_INPUT_PARQUET.replace(".parquet", f"{self.filtro_pais}.parquet"),
                f"base_balanceo_acv{self.filtro_pais}.parquet",
                f"base_balanceo_acv_{self.filtro_pais}.parquet"
            ]
            for c in candidatos:
                if os.path.exists(c):
                    archivo_in = c
                    break

        if not os.path.exists(archivo_in):
            raise FileNotFoundError(f"No existe '{FILE_INPUT_PARQUET}' ni sus variantes. Corre primero 'integradoracv.py'.")

        cols_pq = {
            r[0].strip().upper(): r[0].strip()
            for r in self.con.execute(f"DESCRIBE SELECT * FROM read_parquet('{archivo_in}')").fetchall()
        }
        col_sug_pq = (
            cols_pq.get("LPC_SUGERIDA_Y_NORMALIZADA")
            or cols_pq.get("LPC SUGERIDA_Y_NORMALIZADA")
            or cols_pq.get("LPC_ARMONIZADA")
            or cols_pq.get("LPC ARMONIZADA")
        )
        expr_sug_pq = f'NULLIF(TRIM(TRY_CAST("{col_sug_pq}" AS VARCHAR)), \'\')' if col_sug_pq else "NULL"

        col_lili_pq = (
            cols_pq.get("LPC_FINAL_SUGERIDA")
            or cols_pq.get("LPC FINAL SUGERIDA")
            or cols_pq.get("LPC_FINAL_PROPUESTA")
            or cols_pq.get("LPC FINAL PROPUESTA")
        )
        expr_lili_pq = f'NULLIF(TRIM(TRY_CAST("{col_lili_pq}" AS VARCHAR)), \'\')' if col_lili_pq else "NULL"

        col_strec_pq = (
            cols_pq.get("STATUS_RECUPERADO")
            or cols_pq.get("STATUS RECUPERADO")
            or cols_pq.get("ESTATUS_RECUPERADO")
        )
        expr_strec_pq = f'NULLIF(TRIM(TRY_CAST("{col_strec_pq}" AS VARCHAR)), \'\')' if col_strec_pq else "NULL"

        # VISTA en lugar de TABLA: No materializa 53M filas en RAM, lee en streaming columnar
        self.con.execute(f"""
        CREATE OR REPLACE VIEW ventas_unificadas AS
        WITH raw_tx AS (
            SELECT 
                '{self.filtro_pais}' AS Pais,
                COALESCE(TRIM(ID_CADENA), 'SIN_CADENA') AS ID_Cadena,
                COALESCE(NULLIF(TRIM(DEPARTMENT_DESCRIPTION), ''), 'SIN CATEGORIA') AS Categoria_Completa_MELI,
                COALESCE(NULLIF(TRIM(DEPARTMENT_DESCRIPTION), ''), 'SIN CATEGORIA') AS Categoria_L1,
                COALESCE(NULLIF(TRIM(CATEGORIA_NIQ), ''), 'CATEGORIA_NO_IDENTIFICADA') AS CATEGORIA_NIQ,
                CASE 
                    WHEN LENGTH(TRIM(COALESCE(SKU, '0'))) = 13 THEN TRIM(SKU)
                    ELSE LPAD(REGEXP_REPLACE(COALESCE(SKU, '0'), '[^0-9A-Za-z]', '', 'g'), 13, '0')
                END AS SKU,
                PREDICTED_BARCODE,
                DESCRIPCION_PRODUCTO,
                TRY_CAST(VTS_VALOR AS DOUBLE) AS Venta,
                NULLIF(TRIM(NANKEY), '') AS NanKey_Base,
                NULLIF(TRIM(LPC), '') AS LPC_Base,
                NULLIF(TRIM(ITEM_TYPE), '') AS Item_Type_Base,
                {expr_sug_pq} AS LPC_Sug_Norm_Base,
                {expr_lili_pq} AS LPC_Final_Sugerida_Base,
                {expr_strec_pq} AS Status_Recuperado_Base
            FROM read_parquet('{archivo_in}')
            WHERE TRY_CAST(VTS_VALOR AS DOUBLE) > 0
        )
        SELECT 
            Pais,
            ID_Cadena,
            Categoria_Completa_MELI,
            Categoria_L1,
            CATEGORIA_NIQ,
            SKU,
            CASE 
                WHEN PREDICTED_BARCODE IS NULL OR TRIM(PREDICTED_BARCODE) IN ('', '0', 'SIN EAN', 'NULL', 'NaN') THEN 'SIN EAN'
                WHEN TRIM(PREDICTED_BARCODE) = SKU THEN 'SIN EAN'
                ELSE TRIM(PREDICTED_BARCODE)
            END AS Predicted_Barcode,
            COALESCE(NULLIF(TRIM(DESCRIPCION_PRODUCTO), ''), 'SKU_' || SKU) AS Descripcion,
            Venta,
            NanKey_Base,
            LPC_Base,
            Item_Type_Base,
            LPC_Sug_Norm_Base,
            LPC_Final_Sugerida_Base,
            Status_Recuperado_Base
        FROM raw_tx;
        """)

        tot_trans = self.con.execute("SELECT COUNT(*) FROM ventas_unificadas").fetchone()[0]
        tot_vta = self.con.execute("SELECT SUM(Venta) FROM ventas_unificadas").fetchone()[0]
        print(f"-> Transacciones cargadas: {tot_trans:,} | Venta Total: ${tot_vta:,.2f}")

    def procesar_catalogo(self):
        # items_base se calcula directo desde el streaming del Parquet a solo 1.5M filas
        self.con.execute("""
        CREATE OR REPLACE TABLE items_base AS
        SELECT 
            SKU,
            COALESCE(MAX(ID_Cadena), 'SIN_CADENA') AS ID_Cadena,
            COALESCE(MAX(Predicted_Barcode), 'SIN EAN') AS Predicted_Barcode,
            MAX(Descripcion) AS Descripcion,
            MAX(Categoria_Completa_MELI) AS Categoria_Completa_MELI,
            MAX(Categoria_L1) AS Categoria_L1,
            MAX(NanKey_Base) AS direct_NanKey,
            COALESCE(NULLIF(TRIM(MAX(CATEGORIA_NIQ)), ''), 'CATEGORIA_NO_IDENTIFICADA') AS CATEGORIA_NIQ_BASE,
            MAX(LPC_Base) AS direct_LPC,
            MAX(Item_Type_Base) AS direct_Item_Type,
            COALESCE(MAX(LPC_Sug_Norm_Base), '') AS direct_LPC_Sug_Norm,
            COALESCE(MAX(LPC_Final_Sugerida_Base), '') AS direct_LPC_Final_Sugerida,
            COALESCE(MAX(Status_Recuperado_Base), '') AS direct_Status_Recuperado,
            SUM(Venta) AS Venta_Total
        FROM ventas_unificadas
        GROUP BY SKU;
        """)

        self.con.execute("""
        CREATE OR REPLACE TABLE items_clasificados AS
        WITH lideres AS (
            SELECT 
                Descripcion,
                direct_NanKey AS Lider_NanKey,
                CATEGORIA_NIQ_BASE AS Lider_Cat_NIQ,
                ROW_NUMBER() OVER (PARTITION BY Descripcion ORDER BY Venta_Total DESC, SKU ASC) AS rn
            FROM items_base
            WHERE direct_NanKey IS NOT NULL AND direct_NanKey NOT IN ('', 'SIN NANKEY', 'None')
        )
        SELECT 
            a.*,
            l.Lider_NanKey,
            COALESCE(l.Lider_Cat_NIQ, a.CATEGORIA_NIQ_BASE) AS CATEGORIA_NIQ
        FROM items_base a
        LEFT JOIN (SELECT * FROM lideres WHERE rn = 1) l ON a.Descripcion = l.Descripcion;
        """)

        self.con.execute("""
        CREATE OR REPLACE TABLE cat_totales_mercado AS
        SELECT 
            CATEGORIA_NIQ,
            SUM(Venta_Total) AS Venta_Mercado_Cat,
            COUNT(DISTINCT SKU) AS Total_SKUs_Mercado_Cat
        FROM items_clasificados
        WHERE CATEGORIA_NIQ != 'CATEGORIA_NO_IDENTIFICADA'
        GROUP BY CATEGORIA_NIQ;
        """)

        self.con.execute(f"""
        CREATE OR REPLACE TABLE pareto_nacional_full AS
        WITH acumulados AS (
            SELECT 
                ROW_NUMBER() OVER(ORDER BY Venta_Total DESC, SKU ASC) AS Ranking,
                *,
                (Venta_Total / SUM(Venta_Total) OVER()) AS Peso_Venta,
                (SUM(Venta_Total) OVER(ORDER BY Venta_Total DESC, SKU ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) / SUM(Venta_Total) OVER()) AS Peso_Acumulado
            FROM items_clasificados
        )
        SELECT *, CASE WHEN Peso_Acumulado <= {UMBRAL_PAIS} THEN 1 ELSE 0 END AS En_Pareto_Nacional
        FROM acumulados;
        """)

        self.con.execute("""
        CREATE OR REPLACE TABLE skus_90_sin_categoria AS
        SELECT * FROM pareto_nacional_full WHERE En_Pareto_Nacional = 1 AND CATEGORIA_NIQ = 'CATEGORIA_NO_IDENTIFICADA';

        CREATE OR REPLACE TABLE base_balanceo_inicial AS
        SELECT * FROM pareto_nacional_full WHERE En_Pareto_Nacional = 1 AND CATEGORIA_NIQ != 'CATEGORIA_NO_IDENTIFICADA';
        """)

        tot_p90 = self.con.execute("SELECT COUNT(*) FROM pareto_nacional_full WHERE En_Pareto_Nacional = 1").fetchone()[0]
        tot_ini = self.con.execute("SELECT COUNT(*) FROM base_balanceo_inicial").fetchone()[0]
        print(f"\n[PARETO {UMBRAL_PAIS*100:.2f}%] Entrada: {tot_p90:,} SKUs | Base Categorizada: {tot_ini:,} SKUs.")

        self.con.execute(f"""
        CREATE OR REPLACE TABLE pareto_categorizado_acum AS
        WITH base AS (
            SELECT 
                b.*,
                t.Venta_Mercado_Cat,
                SUM(b.Venta_Total) OVER (PARTITION BY b.CATEGORIA_NIQ ORDER BY b.Venta_Total DESC, b.SKU ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) / NULLIF(t.Venta_Mercado_Cat, 0) AS Cat_Acum_Venta
            FROM base_balanceo_inicial b
            JOIN cat_totales_mercado t ON b.CATEGORIA_NIQ = t.CATEGORIA_NIQ
        )
        SELECT *, CASE WHEN COALESCE(LAG(Cat_Acum_Venta) OVER (PARTITION BY CATEGORIA_NIQ ORDER BY Venta_Total DESC, SKU ASC), 0.0) >= {UMBRAL_PAIS} THEN 1 ELSE 0 END AS Es_Excedente_Recorte
        FROM base;
        """)

        tot_org = self.con.execute("SELECT COUNT(*) FROM pareto_categorizado_acum WHERE Es_Excedente_Recorte = 0").fetchone()[0]
        tot_ced = self.con.execute("SELECT COUNT(*) FROM pareto_categorizado_acum WHERE Es_Excedente_Recorte = 1").fetchone()[0]
        print(f"[BALANCEO NIQ] Orgánicos Conservados: {tot_org:,} | Donantes Cedidos: {tot_ced:,}")

        self.con.execute("""
        CREATE OR REPLACE TABLE bolsa_presupuesto_donante AS
        SELECT COALESCE(SUM(Venta_Total), 0.0) AS Bolsa_Venta_Disponible FROM pareto_categorizado_acum WHERE Es_Excedente_Recorte = 1;
        """)

        self.con.execute(f"""
        CREATE OR REPLACE TABLE cat_cobertura_post_recorte AS
        SELECT 
            t.CATEGORIA_NIQ,
            t.Venta_Mercado_Cat,
            COALESCE(SUM(p.Venta_Total) FILTER (WHERE p.Es_Excedente_Recorte = 0), 0.0) AS Venta_Base_Organica,
            GREATEST(0.0, ({UMBRAL_PAIS} * t.Venta_Mercado_Cat) - COALESCE(SUM(p.Venta_Total) FILTER (WHERE p.Es_Excedente_Recorte = 0), 0.0)) AS Monto_Deficit_Requerido
        FROM cat_totales_mercado t
        LEFT JOIN pareto_categorizado_acum p ON t.CATEGORIA_NIQ = p.CATEGORIA_NIQ
        GROUP BY t.CATEGORIA_NIQ, t.Venta_Mercado_Cat;
        """)

        self.con.execute("""
        CREATE OR REPLACE TABLE deficit_candidates_ranked AS
        WITH cat_ranking AS (
            SELECT CATEGORIA_NIQ, Venta_Mercado_Cat, Monto_Deficit_Requerido,
                   DENSE_RANK() OVER (ORDER BY Venta_Mercado_Cat DESC, CATEGORIA_NIQ ASC) AS Rank_Cat_Prioridad
            FROM cat_cobertura_post_recorte WHERE Monto_Deficit_Requerido > 0
        ),
        candidatos_raw AS (
            SELECT p.*, c.Monto_Deficit_Requerido, c.Rank_Cat_Prioridad,
                   SUM(p.Venta_Total) OVER (PARTITION BY p.CATEGORIA_NIQ ORDER BY p.Venta_Total DESC, p.SKU ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS Venta_Acum_Incremental_Cat
            FROM pareto_nacional_full p
            JOIN cat_ranking c ON p.CATEGORIA_NIQ = c.CATEGORIA_NIQ
            WHERE p.En_Pareto_Nacional = 0 AND p.CATEGORIA_NIQ != 'CATEGORIA_NO_IDENTIFICADA'
        ),
        candidatos_para_meta AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY CATEGORIA_NIQ ORDER BY Venta_Total DESC, SKU ASC) AS Sku_Rank_En_Cat
            FROM candidatos_raw
            WHERE (Venta_Acum_Incremental_Cat - Venta_Total) < Monto_Deficit_Requerido
        ),
        candidatos_globales AS (
            SELECT *, SUM(Venta_Total) OVER (ORDER BY Rank_Cat_Prioridad ASC, Sku_Rank_En_Cat ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS Global_Acum_Venta_Absorbida
            FROM candidatos_para_meta
        )
        SELECT * FROM candidatos_globales
        WHERE (Global_Acum_Venta_Absorbida - Venta_Total) < COALESCE((SELECT Bolsa_Venta_Disponible FROM bolsa_presupuesto_donante), 0.0);
        """)

        tot_abs = self.con.execute("SELECT COUNT(*) FROM deficit_candidates_ranked").fetchone()[0]
        print(f"[ABSORCIÓN] SKUs Absorbidos para Salvar Categorías: {tot_abs:,}")

        self.con.execute("""
        CREATE OR REPLACE TABLE pareto_90_base AS
        SELECT Ranking, ID_Cadena, SKU, Predicted_Barcode, Descripcion, Categoria_Completa_MELI, Categoria_L1,
               Venta_Total, direct_NanKey, Lider_NanKey, CATEGORIA_NIQ, Peso_Venta, Peso_Acumulado, 'ORGANICO' AS Origen_Item,
               direct_LPC, direct_Item_Type, direct_LPC_Sug_Norm, direct_LPC_Final_Sugerida, direct_Status_Recuperado
        FROM pareto_categorizado_acum WHERE Es_Excedente_Recorte = 0
        UNION ALL
        SELECT Ranking, ID_Cadena, SKU, Predicted_Barcode, Descripcion, Categoria_Completa_MELI, Categoria_L1,
               Venta_Total, direct_NanKey, Lider_NanKey, CATEGORIA_NIQ, Peso_Venta, Peso_Acumulado, 'ABSORBIDO_BALANCEO' AS Origen_Item,
               direct_LPC, direct_Item_Type, direct_LPC_Sug_Norm, direct_LPC_Final_Sugerida, direct_Status_Recuperado
        FROM deficit_candidates_ranked;
        """)

        self.con.execute("""
        CREATE OR REPLACE TABLE pareto_items_detalle AS
        SELECT 
            ROW_NUMBER() OVER(ORDER BY a.Venta_Total DESC, a.SKU) AS Ranking_Prioritario,
            a.ID_Cadena, a.SKU, a.Predicted_Barcode,
            COALESCE(a.direct_NanKey, a.Lider_NanKey) AS NanKey,
            a.Descripcion, a.Categoria_Completa_MELI, a.CATEGORIA_NIQ,
            a.Venta_Total,
            (a.Venta_Total / SUM(a.Venta_Total) OVER()) AS Peso_En_Prioritarios,
            (SUM(a.Venta_Total) OVER(ORDER BY a.Venta_Total DESC, a.SKU ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) / SUM(a.Venta_Total) OVER()) AS Acumulado_En_Prioritarios,
            a.Peso_Venta AS Peso_En_Pais, a.Peso_Acumulado AS Acumulado_En_Pais, a.Origen_Item,
            a.direct_LPC, a.direct_Item_Type, a.direct_LPC_Sug_Norm, a.direct_LPC_Final_Sugerida, a.direct_Status_Recuperado
        FROM pareto_90_base a;
        """)

        self.con.execute("""
        CREATE OR REPLACE TABLE items_consolidados AS
        SELECT 
            ROW_NUMBER() OVER(ORDER BY u.Venta_Total DESC, u.SKU) AS Ranking,
            u.ID_Cadena, u.SKU, u.Predicted_Barcode,
            COALESCE(p.NanKey, u.direct_NanKey, u.Lider_NanKey) AS NanKey,
            u.Descripcion, u.Categoria_Completa_MELI, u.CATEGORIA_NIQ,
            u.Venta_Total, u.Peso_Venta, u.Peso_Acumulado,
            CASE WHEN p.SKU IS NOT NULL THEN 'DENTRO DEL 90%' ELSE 'FUERA DEL 90% (10% RESTANTE)' END AS Estatus_90,
            COALESCE(p.Origen_Item, 'FUERA_DEL_90') AS Origen_Item,
            COALESCE(p.direct_LPC, u.direct_LPC) AS direct_LPC,
            COALESCE(p.direct_Item_Type, u.direct_Item_Type) AS direct_Item_Type,
            COALESCE(p.direct_LPC_Sug_Norm, u.direct_LPC_Sug_Norm, '') AS direct_LPC_Sug_Norm,
            COALESCE(p.direct_LPC_Final_Sugerida, u.direct_LPC_Final_Sugerida, '') AS direct_LPC_Final_Sugerida,
            COALESCE(p.direct_Status_Recuperado, u.direct_Status_Recuperado, '') AS direct_Status_Recuperado
        FROM pareto_nacional_full u
        LEFT JOIN pareto_items_detalle p ON u.SKU = p.SKU;
        """)

    def procesar_auditoria_lpc(self):
        print(f"\n-> Aplicando auditoría LPC ({self.filtro_pais})...")
        es_pharma = "1" if self.filtro_pais in ["MEX", "COL", "BRA"] else "0"

        if self.filtro_pais in ["MEX", "COL", "BRA"] and os.path.exists(FILE_PHARMA):
            df_ph = pd.read_excel(FILE_PHARMA, dtype=str)
            cols_ph = {str(c).strip().upper(): c for c in df_ph.columns}
            col_p = next((cols_ph[k] for k in cols_ph if "PAIS" in k or "COUNTRY" in k), None)
            col_pc = next((cols_ph[k] for k in cols_ph if "PC" in k or "COD" in k), None)
            col_desc = next((cols_ph[k] for k in cols_ph if any(x in k for x in ["CATEGOR", "DESC", "NOMBRE", "LPC"])), df_ph.columns[-1])
            target = {"MEX": "MEXICO", "COL": "COLOMBIA", "BRA": "BRASIL"}.get(self.filtro_pais, self.filtro_pais)
            df_f_ph = df_ph[df_ph[col_p].astype(str).str.upper().str.contains(target[:4], na=False)].copy()
            df_f_ph["PC_NORM"] = df_f_ph[col_pc].astype(str).str.replace(r'\.0$', '', regex=True).str.strip().str.lstrip('0') if col_pc else ""
            df_f_ph["DESC_NORM"] = df_f_ph[col_desc].fillna("").astype(str).str.upper().str.replace(r'^PHARMA[-_\s]*', '', regex=True).str.strip() if col_desc else ""
            self.con.register("df_ph_t", df_f_ph[["PC_NORM", "DESC_NORM"]].drop_duplicates())
            self.con.execute("CREATE OR REPLACE TABLE pharma_ref AS SELECT DISTINCT PC_NORM, DESC_NORM FROM df_ph_t WHERE PC_NORM != '' OR DESC_NORM != '';")
            self.con.unregister("df_ph_t")
        else:
            self.con.execute("CREATE OR REPLACE TABLE pharma_ref (PC_NORM VARCHAR, DESC_NORM VARCHAR);")

        if os.path.exists(FILE_PERECEDEROS):
            df_pr = pd.read_excel(FILE_PERECEDEROS, dtype=str)
            cols_pr = {str(c).strip().upper(): c for c in df_pr.columns}
            col_c = next((cols_pr[k] for k in cols_pr if "COUNTRY" in k or "PAIS" in k), None)
            col_l = next((cols_pr[k] for k in cols_pr if "LPC" in k), None)
            df_f_pr = df_pr[df_pr[col_c].astype(str).str.strip().str.upper() == self.iso2].copy()
            df_f_pr["LPC_NORM"] = df_f_pr[col_l].astype(str).str.strip().str.upper()
            self.con.register("df_pr_t", df_f_pr[["LPC_NORM"]].drop_duplicates())
            self.con.execute("CREATE OR REPLACE TABLE perecederos_ref AS SELECT DISTINCT LPC_NORM FROM df_pr_t WHERE LPC_NORM != '';")
            self.con.unregister("df_pr_t")
        else:
            self.con.execute("CREATE OR REPLACE TABLE perecederos_ref (LPC_NORM VARCHAR);")

        self.con.execute("""
        CREATE OR REPLACE TABLE lideres_lpc_desc AS
        WITH c AS (
            SELECT 
                Descripcion, 
                direct_LPC AS LPC, 
                direct_Item_Type AS Item_Type,
                ROW_NUMBER() OVER (PARTITION BY Descripcion ORDER BY Ranking ASC, SKU ASC) AS rn
            FROM items_consolidados
            WHERE direct_LPC IS NOT NULL 
              AND TRIM(direct_LPC) != '' 
              AND UPPER(TRIM(direct_LPC)) NOT IN ('NO MATCH', 'NAN', 'NULL', 'SIN MATCH', '')
        )
        SELECT Descripcion, LPC AS Lider_LPC, Item_Type AS Lider_Item_Type FROM c WHERE rn = 1;
        """)

        # aud_items_90
        self.con.execute(f"""
        CREATE OR REPLACE TABLE aud_items_90 AS
        WITH matched AS (
            SELECT 
                p.*,
                CASE 
                    WHEN p.direct_LPC IS NOT NULL AND TRIM(p.direct_LPC) != '' AND UPPER(TRIM(p.direct_LPC)) NOT IN ('NO MATCH', 'NAN', 'NULL', '') 
                        THEN TRIM(p.direct_LPC)
                    WHEN p.NanKey IS NOT NULL AND p.NanKey NOT IN ('', 'SIN NANKEY', 'None') AND ld.Lider_LPC IS NOT NULL AND TRIM(ld.Lider_LPC) != '' 
                        THEN TRIM(ld.Lider_LPC)
                    ELSE 'NO MATCH' 
                END AS LPC_Final,
                
                CASE 
                    WHEN p.direct_LPC IS NOT NULL AND TRIM(p.direct_LPC) != '' AND UPPER(TRIM(p.direct_LPC)) NOT IN ('NO MATCH', 'NAN', 'NULL', '') 
                        THEN COALESCE(NULLIF(TRIM(p.direct_Item_Type), ''), 'NO MATCH')
                    WHEN p.NanKey IS NOT NULL AND p.NanKey NOT IN ('', 'SIN NANKEY', 'None') AND ld.Lider_LPC IS NOT NULL AND TRIM(ld.Lider_LPC) != '' 
                        THEN COALESCE(NULLIF(TRIM(ld.Lider_Item_Type), ''), 'Standard')
                    ELSE 'NO MATCH' 
                END AS Item_Type_Final,
                
                CASE 
                    WHEN (p.direct_LPC IS NULL OR TRIM(p.direct_LPC) = '' OR UPPER(TRIM(p.direct_LPC)) IN ('NO MATCH', 'NAN', 'NULL', ''))
                         AND p.NanKey IS NOT NULL AND p.NanKey NOT IN ('', 'SIN NANKEY', 'None')
                         AND ld.Lider_LPC IS NOT NULL AND TRIM(ld.Lider_LPC) != '' 
                    THEN 1 ELSE 0 
                END AS es_cirugia
            FROM pareto_items_detalle p
            LEFT JOIN lideres_lpc_desc ld ON p.Descripcion = ld.Descripcion
        ),
        eval_grupos AS (
            SELECT 
                m.*,
                COUNT(*) OVER (PARTITION BY m.Descripcion) AS total_skus_desc,
                MAX(CASE WHEN UPPER(TRIM(m.Item_Type_Final)) = 'STANDARD' AND m.LPC_Final NOT IN ('NO MATCH', '') THEN 1 ELSE 0 END) 
                    OVER (PARTITION BY m.Descripcion) AS tiene_standard_desc,
                FIRST_VALUE(m.NanKey) OVER (
                    PARTITION BY m.Descripcion 
                    ORDER BY 
                        CASE WHEN UPPER(TRIM(m.Item_Type_Final)) = 'STANDARD' AND m.LPC_Final NOT IN ('NO MATCH', '') THEN 0 ELSE 1 END ASC,
                        m.Venta_Total DESC, 
                        m.SKU ASC
                ) AS nankey_lider_desc
            FROM matched m
        ),
        clasif_autocoding AS (
            SELECT 
                eg.*,
                CASE 
                    WHEN UPPER(TRIM(eg.Item_Type_Final)) = 'STANDARD' AND eg.LPC_Final NOT IN ('NO MATCH', '') 
                        THEN 'AUTOCODING'
                    WHEN eg.tiene_standard_desc = 1 
                        THEN 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN'
                    WHEN eg.total_skus_desc > 1 
                        THEN 'NUEVA DESCRIPCIÓN CON MÁS DE UN SKU'
                    ELSE 'NUEVA DESCRIPCIÓN CON SKU ÚNICO'
                END AS Status_Autocoding_Final,
                
                CASE 
                    WHEN eg.tiene_standard_desc = 1 AND UPPER(TRIM(eg.Item_Type_Final)) != 'STANDARD'
                        THEN COALESCE(NULLIF(TRIM(eg.nankey_lider_desc), ''), eg.NanKey, 'SIN NANKEY')
                    ELSE COALESCE(NULLIF(TRIM(eg.NanKey), ''), 'SIN NANKEY')
                END AS NanKey_Final
            FROM eval_grupos eg
        ),
        seg AS (
            SELECT 
                c.*,
                CASE 
                    WHEN c.LPC_Final = 'NO MATCH' THEN 'NO MATCH'
                    WHEN c.Status_Autocoding_Final = 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN' OR c.es_cirugia = 1 THEN
                        CASE 
                            WHEN UPPER(c.LPC_Final) LIKE '%(IN)%' THEN '(IN)-Standard-Autocoding_surgery'
                            WHEN UPPER(c.LPC_Final) LIKE '%(OUT)%' THEN '(OUT)-Standard-Autocoding_surgery'
                            ELSE 'Standard-Autocoding_surgery'
                        END
                    WHEN {es_pharma} = 1 AND (
                        UPPER(c.LPC_Final) LIKE '%PHARMA%' OR UPPER(c.LPC_Final) LIKE '%FARMACIA%'
                        OR EXISTS (SELECT 1 FROM pharma_ref pr WHERE pr.PC_NORM != '' AND (NULLIF(LTRIM(REGEXP_EXTRACT(c.LPC_Final, '(\\d+)', 1), '0'), '') = pr.PC_NORM OR REGEXP_EXTRACT(c.LPC_Final, '(\\d+)', 1) LIKE pr.PC_NORM || '%'))
                        OR EXISTS (SELECT 1 FROM pharma_ref pr WHERE pr.DESC_NORM != '' AND LENGTH(pr.DESC_NORM) >= 4 AND UPPER(c.LPC_Final) LIKE '%' || pr.DESC_NORM || '%')
                    ) THEN CASE WHEN UPPER(c.LPC_Final) LIKE '%(IN)%' THEN 'PHARMA-(IN)' ELSE 'PHARMA-(Standard)' END
                    
                    WHEN UPPER(TRIM(c.LPC_Final)) IN (SELECT LPC_NORM FROM perecederos_ref)
                        OR UPPER(c.LPC_Final) LIKE '%PERECEDER%' OR UPPER(c.LPC_Final) LIKE '%PERECIV%'
                    THEN CASE WHEN UPPER(c.LPC_Final) LIKE '%(IN)%' THEN 'PERECEDEROS-(IN)' ELSE 'PERECEDEROS-(Consolidated)' END

                    WHEN UPPER(c.LPC_Final) LIKE '%(IN)%' THEN '(IN)'
                    WHEN UPPER(c.LPC_Final) LIKE '%(OUT)%' THEN '(OUT)'
                    ELSE COALESCE(NULLIF(TRIM(c.Item_Type_Final), ''), 'OTROS')
                END AS Segmento_Base,

                CASE 
                    WHEN REGEXP_MATCHES(c.Descripcion, '(?i)\\b(combo|kit|set|duo|trio)\\b|\\s\\+\\s|^\\s*\\+\\s*')
                         OR UPPER(c.LPC_Final) LIKE '%BANDED%'
                    THEN 'POSIBLE BANDED PACK'
                    ELSE 'INDIVIDUAL'
                END AS Posible_Banded_Pack_Flag
            FROM clasif_autocoding c
        )
        SELECT 
            SKU AS "SKU- Internal Code",
            Predicted_Barcode AS "EAN- From Meli",
            LPC_Final AS "LPC- From OGRDs  loads",
            Item_Type_Final AS "Item_Type",
            NanKey_Final AS "NanKey",
            ROUND(Venta_Total, 2) AS "Venta Valor",
            Status_Autocoding_Final AS Status_Autocoding,
            Descripcion AS Descripcion_MELI,
            Categoria_Completa_MELI AS "Categoria_Completa_MELI_ Meli Commercial departments",
            CATEGORIA_NIQ AS "Meli _Categoria_L5 to match NIQ",
            CATEGORIA_NIQ,
            CASE WHEN UPPER(TRIM(Item_Type_Final)) = 'STANDARD' THEN 'NO' ELSE 'SI' END AS "Resultado esperado",
            Segmento_Base AS "Interpretación",
            CASE WHEN UPPER(TRIM(Item_Type_Final)) = 'STANDARD' THEN 'NO' ELSE 'SI' END AS "Items to predict LPC_Eber",
            Posible_Banded_Pack_Flag AS "Posible Banded Pack",
            COALESCE(direct_LPC_Sug_Norm, '') AS "LPC Sugerida_y_Normalizada",
            COALESCE(direct_LPC_Final_Sugerida, '') AS "LPC_FINAL_SUGERIDA",
            COALESCE(direct_Status_Recuperado, '') AS "STATUS_RECUPERADO"
        FROM seg ORDER BY Ranking_Prioritario ASC;
        """)

        # aud_items_tot
        self.con.execute(f"""
        CREATE OR REPLACE TABLE aud_items_tot AS
        WITH matched AS (
            SELECT 
                u.*,
                COALESCE(a."LPC- From OGRDs  loads", CASE 
                    WHEN u.direct_LPC IS NOT NULL AND TRIM(u.direct_LPC) != '' AND UPPER(TRIM(u.direct_LPC)) NOT IN ('NO MATCH', 'NAN', 'NULL', '') 
                        THEN TRIM(u.direct_LPC)
                    WHEN u.NanKey IS NOT NULL AND u.NanKey NOT IN ('', 'SIN NANKEY', 'None') AND ld.Lider_LPC IS NOT NULL AND TRIM(ld.Lider_LPC) != '' 
                        THEN TRIM(ld.Lider_LPC)
                    ELSE 'NO MATCH' END) AS LPC_Final,
                
                COALESCE(a."Item_Type", CASE 
                    WHEN u.direct_LPC IS NOT NULL AND TRIM(u.direct_LPC) != '' AND UPPER(TRIM(u.direct_LPC)) NOT IN ('NO MATCH', 'NAN', 'NULL', '') 
                        THEN COALESCE(NULLIF(TRIM(u.direct_Item_Type), ''), 'NO MATCH')
                    WHEN u.NanKey IS NOT NULL AND u.NanKey NOT IN ('', 'SIN NANKEY', 'None') AND ld.Lider_LPC IS NOT NULL AND TRIM(ld.Lider_LPC) != '' 
                        THEN COALESCE(NULLIF(TRIM(ld.Lider_Item_Type), ''), 'Standard')
                    ELSE 'NO MATCH' END) AS Item_Type_Final,
                
                CASE 
                    WHEN a."Interpretación" LIKE '%Standard-Autocoding_surgery%' THEN 1
                    WHEN a."SKU- Internal Code" IS NULL 
                         AND (u.direct_LPC IS NULL OR TRIM(u.direct_LPC) = '' OR UPPER(TRIM(u.direct_LPC)) IN ('NO MATCH', 'NAN', 'NULL', ''))
                         AND u.NanKey IS NOT NULL AND u.NanKey NOT IN ('', 'SIN NANKEY', 'None')
                         AND ld.Lider_LPC IS NOT NULL AND TRIM(ld.Lider_LPC) != '' 
                    THEN 1 ELSE 0 
                END AS es_cirugia,

                a."Interpretación" AS pareto_Segmento_Base,
                a."Posible Banded Pack" AS pareto_Banded_Flag,
                a.Status_Autocoding AS pareto_Status_Autocoding,
                a.NanKey AS pareto_NanKey
            FROM items_consolidados u
            LEFT JOIN aud_items_90 a ON u.SKU = a."SKU- Internal Code"
            LEFT JOIN lideres_lpc_desc ld ON u.Descripcion = ld.Descripcion
        ),
        eval_grupos AS (
            SELECT 
                m.*,
                COALESCE(m.pareto_Status_Autocoding, 
                    CASE 
                        WHEN UPPER(TRIM(m.Item_Type_Final)) = 'STANDARD' AND m.LPC_Final NOT IN ('NO MATCH', '') 
                            THEN 'AUTOCODING'
                        WHEN MAX(CASE WHEN UPPER(TRIM(m.Item_Type_Final)) = 'STANDARD' AND m.LPC_Final NOT IN ('NO MATCH', '') THEN 1 ELSE 0 END) OVER (PARTITION BY m.Descripcion) = 1 
                            THEN 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN'
                        WHEN COUNT(*) OVER (PARTITION BY m.Descripcion) > 1 
                            THEN 'NUEVA DESCRIPCIÓN CON MÁS DE UN SKU' 
                        ELSE 'NUEVA DESCRIPCIÓN CON SKU ÚNICO' 
                    END
                ) AS Status_Autocoding_Final,
                
                COALESCE(m.pareto_NanKey, 
                    CASE 
                        WHEN MAX(CASE WHEN UPPER(TRIM(m.Item_Type_Final)) = 'STANDARD' AND m.LPC_Final NOT IN ('NO MATCH', '') THEN 1 ELSE 0 END) OVER (PARTITION BY m.Descripcion) = 1 AND UPPER(TRIM(m.Item_Type_Final)) != 'STANDARD'
                            THEN COALESCE(NULLIF(TRIM(FIRST_VALUE(m.NanKey) OVER (PARTITION BY m.Descripcion ORDER BY CASE WHEN UPPER(TRIM(m.Item_Type_Final)) = 'STANDARD' AND m.LPC_Final NOT IN ('NO MATCH', '') THEN 0 ELSE 1 END ASC, m.Venta_Total DESC, m.SKU ASC)), ''), m.NanKey, 'SIN NANKEY')
                        ELSE COALESCE(NULLIF(TRIM(m.NanKey), ''), 'SIN NANKEY')
                    END
                ) AS NanKey_Final
            FROM matched m
        ),
        seg AS (
            SELECT 
                c.*,
                COALESCE(pareto_Segmento_Base, CASE 
                    WHEN c.LPC_Final = 'NO MATCH' THEN 'NO MATCH'
                    WHEN c.Status_Autocoding_Final = 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN' OR c.es_cirugia = 1 THEN
                        CASE 
                            WHEN UPPER(c.LPC_Final) LIKE '%(IN)%' THEN '(IN)-Standard-Autocoding_surgery'
                            WHEN UPPER(c.LPC_Final) LIKE '%(OUT)%' THEN '(OUT)-Standard-Autocoding_surgery'
                            ELSE 'Standard-Autocoding_surgery'
                        END
                    WHEN {es_pharma} = 1 AND (
                        UPPER(c.LPC_Final) LIKE '%PHARMA%' OR UPPER(c.LPC_Final) LIKE '%FARMACIA%'
                        OR EXISTS (SELECT 1 FROM pharma_ref pr WHERE pr.PC_NORM != '' AND (NULLIF(LTRIM(REGEXP_EXTRACT(c.LPC_Final, '(\\d+)', 1), '0'), '') = pr.PC_NORM OR REGEXP_EXTRACT(c.LPC_Final, '(\\d+)', 1) LIKE pr.PC_NORM || '%'))
                        OR EXISTS (SELECT 1 FROM pharma_ref pr WHERE pr.DESC_NORM != '' AND LENGTH(pr.DESC_NORM) >= 4 AND UPPER(c.LPC_Final) LIKE '%' || pr.DESC_NORM || '%')
                    ) THEN CASE WHEN UPPER(c.LPC_Final) LIKE '%(IN)%' THEN 'PHARMA-(IN)' ELSE 'PHARMA-(Standard)' END
                    
                    WHEN UPPER(TRIM(c.LPC_Final)) IN (SELECT LPC_NORM FROM perecederos_ref)
                        OR UPPER(c.LPC_Final) LIKE '%PERECEDER%' OR UPPER(c.LPC_Final) LIKE '%PERECIV%'
                    THEN CASE WHEN UPPER(c.LPC_Final) LIKE '%(IN)%' THEN 'PERECEDEROS-(IN)' ELSE 'PERECEDEROS-(Consolidated)' END

                    WHEN UPPER(c.LPC_Final) LIKE '%(IN)%' THEN '(IN)'
                    WHEN UPPER(c.LPC_Final) LIKE '%(OUT)%' THEN '(OUT)'
                    ELSE COALESCE(NULLIF(TRIM(c.Item_Type_Final), ''), 'OTROS')
                END) AS Segmento_Base,

                COALESCE(pareto_Banded_Flag, CASE 
                    WHEN REGEXP_MATCHES(c.Descripcion, '(?i)\\b(combo|kit|set|duo|trio)\\b|\\s\\+\\s|^\\s*\\+\\s*')
                         OR UPPER(c.LPC_Final) LIKE '%BANDED%'
                    THEN 'POSIBLE BANDED PACK'
                    ELSE 'INDIVIDUAL'
                END) AS Posible_Banded_Pack_Flag
            FROM eval_grupos c
        )
        SELECT 
            SKU AS "SKU- Internal Code",
            Predicted_Barcode AS "EAN- From Meli",
            LPC_Final AS "LPC- From OGRDs  loads",
            Item_Type_Final AS "Item_Type",
            NanKey_Final AS "NanKey",
            ROUND(Venta_Total, 2) AS "Venta Valor",
            Status_Autocoding_Final AS Status_Autocoding,
            Descripcion AS Descripcion_MELI,
            Categoria_Completa_MELI AS "Categoria_Completa_MELI_ Meli Commercial departments",
            CATEGORIA_NIQ AS "Meli _Categoria_L5 to match NIQ",
            CATEGORIA_NIQ,
            CASE WHEN UPPER(TRIM(Item_Type_Final)) = 'STANDARD' THEN 'NO' ELSE 'SI' END AS "Resultado esperado",
            Segmento_Base AS "Interpretación",
            CASE WHEN UPPER(TRIM(Item_Type_Final)) = 'STANDARD' THEN 'NO' ELSE 'SI' END AS "Items to predict LPC_Eber",
            Posible_Banded_Pack_Flag AS "Posible Banded Pack",
            COALESCE(direct_LPC_Sug_Norm, '') AS "LPC Sugerida_y_Normalizada",
            COALESCE(direct_LPC_Final_Sugerida, '') AS "LPC_FINAL_SUGERIDA",
            COALESCE(direct_Status_Recuperado, '') AS "STATUS_RECUPERADO"
        FROM seg ORDER BY Ranking ASC;
        """)

        # Tablas de resumen para la hoja Summary
        self.con.execute("""
        CREATE OR REPLACE TABLE summary_autocoding_90 AS
        WITH ord AS (
            SELECT 'AUTOCODING' AS s, 1 AS o 
            UNION ALL SELECT 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN', 2 
            UNION ALL SELECT 'NUEVA DESCRIPCIÓN CON MÁS DE UN SKU', 3 
            UNION ALL SELECT 'NUEVA DESCRIPCIÓN CON SKU ÚNICO', 4
        ),
        cnt AS (SELECT Status_Autocoding AS s, COUNT(*) AS c FROM aud_items_90 GROUP BY Status_Autocoding)
        SELECT ord.s AS Row_Labels, COALESCE(cnt.c, 0) AS Count_of_Descripcion_MELI, 
               ROUND(COALESCE(cnt.c, 0) * 1.0 / NULLIF((SELECT COUNT(*) FROM aud_items_90), 0), 4) AS Pct_Top90
        FROM ord LEFT JOIN cnt ON ord.s = cnt.s ORDER BY ord.o ASC;

        CREATE OR REPLACE TABLE summary_autocoding_total AS
        WITH ord AS (
            SELECT 'AUTOCODING' AS s, 1 AS o 
            UNION ALL SELECT 'POSIBLE AUTOCODING POR IGUALDAD DE DESCRIPCIÓN', 2 
            UNION ALL SELECT 'NUEVA DESCRIPCIÓN CON MÁS DE UN SKU', 3 
            UNION ALL SELECT 'NUEVA DESCRIPCIÓN CON SKU ÚNICO', 4
        ),
        cnt AS (SELECT Status_Autocoding AS s, COUNT(*) AS c FROM aud_items_tot GROUP BY Status_Autocoding)
        SELECT ord.s AS Row_Labels, COALESCE(cnt.c, 0) AS Count_of_Descripcion_MELI, 
               ROUND(COALESCE(cnt.c, 0) * 1.0 / NULLIF((SELECT COUNT(*) FROM aud_items_tot), 0), 4) AS Pct_Total
        FROM ord LEFT JOIN cnt ON ord.s = cnt.s ORDER BY ord.o ASC;

        CREATE OR REPLACE TABLE summary_segmentos_90 AS
        WITH cnt AS (SELECT "Interpretación" AS Segmento, COUNT(*) AS c FROM aud_items_90 GROUP BY "Interpretación")
        SELECT Segmento AS Row_Labels, c AS Count_of_SKUs, 
               ROUND(c * 1.0 / NULLIF((SELECT COUNT(*) FROM aud_items_90), 0), 4) AS Pct_Top90
        FROM cnt
        ORDER BY CASE 
            WHEN Segmento = 'PHARMA-(IN)' THEN 1 WHEN Segmento = 'PHARMA-(Standard)' THEN 2
            WHEN Segmento = 'PERECEDEROS-(IN)' THEN 3 WHEN Segmento = 'PERECEDEROS-(Consolidated)' THEN 4
            WHEN Segmento = 'Standard' THEN 5 
            WHEN Segmento = '(IN)-Standard-Autocoding_surgery' THEN 6
            WHEN Segmento = '(OUT)-Standard-Autocoding_surgery' THEN 7
            WHEN Segmento = 'Standard-Autocoding_surgery' THEN 8
            WHEN Segmento = '(IN)' THEN 9 WHEN Segmento = '(OUT)' THEN 10
            WHEN Segmento = 'Consolidated' THEN 11
            WHEN Segmento = 'NO MATCH' THEN 12
            ELSE 20 END ASC, c DESC;

        CREATE OR REPLACE TABLE summary_banded_90 AS
        WITH cnt AS (SELECT "Posible Banded Pack" AS Tipo_Empaque, COUNT(*) AS c FROM aud_items_90 GROUP BY "Posible Banded Pack")
        SELECT Tipo_Empaque AS Row_Labels, c AS Count_of_SKUs, 
               ROUND(c * 1.0 / NULLIF((SELECT COUNT(*) FROM aud_items_90), 0), 4) AS Pct_Top90
        FROM cnt ORDER BY CASE WHEN Tipo_Empaque = 'INDIVIDUAL' THEN 1 ELSE 2 END ASC;

        CREATE OR REPLACE TABLE summary_segmentos_total AS
        WITH cnt AS (SELECT "Interpretación" AS Segmento, COUNT(*) AS c FROM aud_items_tot GROUP BY "Interpretación")
        SELECT Segmento AS Row_Labels, c AS Count_of_SKUs, 
               ROUND(c * 1.0 / NULLIF((SELECT COUNT(*) FROM aud_items_tot), 0), 4) AS Pct_Total
        FROM cnt
        ORDER BY CASE 
            WHEN Segmento = 'PHARMA-(IN)' THEN 1 WHEN Segmento = 'PHARMA-(Standard)' THEN 2
            WHEN Segmento = 'PERECEDEROS-(IN)' THEN 3 WHEN Segmento = 'PERECEDEROS-(Consolidated)' THEN 4
            WHEN Segmento = 'Standard' THEN 5 
            WHEN Segmento = '(IN)-Standard-Autocoding_surgery' THEN 6
            WHEN Segmento = '(OUT)-Standard-Autocoding_surgery' THEN 7
            WHEN Segmento = 'Standard-Autocoding_surgery' THEN 8
            WHEN Segmento = '(IN)' THEN 9 WHEN Segmento = '(OUT)' THEN 10
            WHEN Segmento = 'Consolidated' THEN 11
            WHEN Segmento = 'NO MATCH' THEN 12
            ELSE 20 END ASC, c DESC;

        CREATE OR REPLACE TABLE summary_banded_total AS
        WITH cnt AS (SELECT "Posible Banded Pack" AS Tipo_Empaque, COUNT(*) AS c FROM aud_items_tot GROUP BY "Posible Banded Pack")
        SELECT Tipo_Empaque AS Row_Labels, c AS Count_of_SKUs, 
               ROUND(c * 1.0 / NULLIF((SELECT COUNT(*) FROM aud_items_tot), 0), 4) AS Pct_Total
        FROM cnt ORDER BY CASE WHEN Tipo_Empaque = 'INDIVIDUAL' THEN 1 ELSE 2 END ASC;
        """)

        # items_al_90_level_categoria evaluado sobre la propuesta normalizada
        self.con.execute(f"""
        CREATE OR REPLACE TABLE items_al_90_level_categoria AS
        WITH p90_clasif AS (
            SELECT 
                CATEGORIA_NIQ,
                "Venta Valor",
                CASE 
                    WHEN UPPER(CATEGORIA_NIQ) LIKE '(OUT)%' THEN 'OUT'
                    WHEN UPPER(CATEGORIA_NIQ) LIKE '(IN)%' THEN 'IN'
                    WHEN UPPER("LPC Sugerida_y_Normalizada") LIKE '%(OUT)%' THEN 'OUT'
                    WHEN UPPER("LPC Sugerida_y_Normalizada") LIKE '%(IN)%' THEN 'IN'
                    ELSE 'ESTANDAR'
                END AS Tipo_Segmento
            FROM aud_items_90
        ),
        p90_agg AS (
            SELECT 
                CATEGORIA_NIQ,
                COALESCE(SUM("Venta Valor") FILTER (WHERE Tipo_Segmento = 'ESTANDAR'), 0.0) AS Venta_Estandar,
                COALESCE(SUM("Venta Valor") FILTER (WHERE Tipo_Segmento = 'IN'), 0.0) AS Venta_IN,
                COALESCE(SUM("Venta Valor") FILTER (WHERE Tipo_Segmento = 'OUT'), 0.0) AS Venta_OUT,
                COALESCE(SUM("Venta Valor"), 0.0) AS Venta_Final_Top90,
                COUNT(*) AS SKUs_Top90
            FROM p90_clasif
            GROUP BY CATEGORIA_NIQ
        )
        SELECT 
            m.CATEGORIA_NIQ AS "Categoria NielsenIQ",
            ROUND(m.Venta_Mercado_Cat, 2) AS "Venta Mercado Total",
            m.Total_SKUs_Mercado_Cat AS "SKUs Universo",
            ROUND(COALESCE(p.Venta_Estandar, 0.0), 2) AS "Venta Estándar",
            ROUND(COALESCE(p.Venta_IN, 0.0), 2) AS "Venta IN",
            ROUND(COALESCE(p.Venta_OUT, 0.0), 2) AS "Venta OUT",
            ROUND(COALESCE(p.Venta_Final_Top90, 0.0), 2) AS "Venta Final Top90",
            ROUND(COALESCE(p.Venta_Estandar, 0.0) / NULLIF(m.Venta_Mercado_Cat, 0), 4) AS "% Estándar",
            ROUND(COALESCE(p.Venta_IN, 0.0) / NULLIF(m.Venta_Mercado_Cat, 0), 4) AS "% IN",
            ROUND(COALESCE(p.Venta_OUT, 0.0) / NULLIF(m.Venta_Mercado_Cat, 0), 4) AS "% OUT",
            ROUND(COALESCE(p.Venta_Final_Top90, 0.0) / NULLIF(m.Venta_Mercado_Cat, 0), 4) AS "% Cobertura Total",
            {UMBRAL_PAIS} AS "Meta ACV"
        FROM cat_totales_mercado m
        LEFT JOIN p90_agg p ON m.CATEGORIA_NIQ = p.CATEGORIA_NIQ
        ORDER BY m.Venta_Mercado_Cat DESC;
        """)

        tot_90 = self.con.execute("SELECT COUNT(*) FROM aud_items_90").fetchone()[0]
        tot_tot = self.con.execute("SELECT COUNT(*) FROM aud_items_tot").fetchone()[0]
        print(f"-> Auditoría terminada: {tot_90:,} SKUs al 90% | {tot_tot:,} SKUs al 100%.")
        return tot_90, tot_tot

    def close(self):
        self.con.close()