# -*- coding: utf-8 -*-
"""
COMPARATIVO SEMANAL ACUMULATIVO CONTRA MASTER 90/90 (HIST_86W + 12WKS + SEMANAS PREVIAS)
- Compara cualquier semana (W47, W48, W49, ...) estrictamente contra FIRST_PERIOD_SEEN < period_actual.
- Auto-actualiza (UPSERT) el Parquet maestro HISTORIAL_SKUS_90/master_skus_90_{PAIS}.parquet sin contaminar re-corridas.
- Soporta modo integrado (Fase 2 con con_vivo) y modo standalone/menú [4] leyendo subcarpetas WK* en red (copia local 4MB).
- Exporta: Resumen_Auditoria_Ventas_{PAIS}_Nuevos_{NIVEL}_{SEMANA}.xlsx
"""

import csv
import glob
import os
import re
import shutil
import tempfile
import time
import duckdb
import xlsxwriter
from python_calamine import CalamineWorkbook

from config import BASE_OUT_DIR, PAISES

DIR_MASTER_90 = "HISTORIAL_SKUS_90"
NIVEL_DEFAULT = "90"
MAX_FILAS_EXCEL = 1_048_575
RE_XML_ILLEGAL = re.compile(r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]")


def _clean(v) -> str:
    return "" if v is None else RE_XML_ILLEGAL.sub("", str(v).strip())


def _norm_key(sku: str) -> str:
    s = re.sub(r"[^0-9A-Z]", "", _clean(sku).upper())
    s = re.sub(r"^0*ML[A-Z]", "", s)
    return s.lstrip("0")


def _expr_key_sql(col_sql: str) -> str:
    return (
        f"LTRIM(REGEXP_REPLACE("
        f"REGEXP_REPLACE(UPPER(COALESCE(CAST({col_sql} AS VARCHAR), '')), '[^0-9A-Z]', '', 'g'), "
        f"'^0*ML[A-Z]', ''), '0')"
    )


def _normalizar_tag_semana(semana_tag: str | None) -> str | None:
    if not semana_tag:
        return None
    s = semana_tag.strip().upper()
    m = re.search(r"(\d+)", s)
    if not m:
        return s
    return f"W{int(m.group(1)):02d}"


def _semana_tag_a_period(tag_sem: str) -> int:
    m = re.search(r"(\d+)", tag_sem or "")
    if not m:
        raise ValueError(f"No se pudo deducir period_id desde '{tag_sem}'.")
    w_num = int(m.group(1))
    # W80+ = correlativa desde W1 2025 (2348); W01..W53 = semana anual 2026 (W01 = 2400)
    return (2348 + w_num - 1) if w_num >= 80 else (2400 + w_num - 1)


def _hojas(wb: CalamineWorkbook, nivel: str) -> list[str]:
    n = nivel.strip().upper()
    if n == "TOTAL":
        return [h for h in wb.sheet_names if "TOTAL" in h.upper() and "ITEM" in h.upper()]
    return [h for h in wb.sheet_names if "90" in h and "CATEGORIA" not in h.upper() and "LEVEL" not in h.upper()]


def _copiar_bloques(origen: str, destino: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(destino)), exist_ok=True)
    with open(origen, "rb") as f_src, open(destino, "wb") as f_dst:
        shutil.copyfileobj(f_src, f_dst, length=4 * 1024 * 1024)


def _resolver_excel_semanal(pais: str, semana_tag: str | None = None) -> tuple[str | None, str | None]:
    """Busca el Excel semanal en BASE_OUT_DIR y sus subcarpetas WK* (1 nivel)."""
    tag_obj = _normalizar_tag_semana(semana_tag)
    patrones = [
        os.path.join(BASE_OUT_DIR, f"MELI_{pais}_Auditoria_Autocoding_Final_W*.xlsx"),
        os.path.join(BASE_OUT_DIR, "*", f"MELI_{pais}_Auditoria_Autocoding_Final_W*.xlsx"),
    ]
    candidatos = []
    for pat in patrones:
        for f in glob.glob(pat):
            nombre = os.path.basename(f)
            if not os.path.isfile(f) or nombre.startswith("~$"):
                continue
            up = nombre.upper()
            if "WK35" in up or "NUEVOS" in up:
                continue
            m = re.search(r"_(W\d+)(?:\D|$)", up)
            if not m:
                continue
            tag_f = _normalizar_tag_semana(m.group(1))
            if tag_obj and tag_f != tag_obj:
                continue
            candidatos.append((_semana_tag_a_period(tag_f), os.path.getmtime(f), f, tag_f))

    if not candidatos:
        return None, tag_obj

    candidatos.sort(key=lambda x: (x[0], x[1]), reverse=True)
    return candidatos[0][2], candidatos[0][3]


def _cargar_semana_desde_excel(con: duckdb.DuckDBPyConnection, ruta_sem: str, nivel: str) -> tuple[str, list[str], str]:
    """Copia el Excel de red a disco local (si aplica) y lo carga en '_comp_wk_act' vía calamine."""
    ruta_local = ruta_sem
    tmp_xlsx = None
    if ruta_sem.startswith("\\\\"):
        tam_mb = os.path.getsize(ruta_sem) / (1024 * 1024)
        print(f"-> Copiando de red ({tam_mb:.1f} MB): {os.path.basename(ruta_sem)}...", flush=True)
        fd_x, tmp_xlsx = tempfile.mkstemp(suffix=".xlsx")
        os.close(fd_x)
        _copiar_bloques(ruta_sem, tmp_xlsx)
        ruta_local = tmp_xlsx

    fd, tmp_w = tempfile.mkstemp(suffix=".csv")
    os.close(fd)
    headers = []
    try:
        wb = CalamineWorkbook.from_path(ruta_local)
        hojas = _hojas(wb, nivel)
        if not hojas:
            raise ValueError(f"Sin hojas para NIVEL='{nivel}' en '{ruta_sem}': {wb.sheet_names}")

        with open(tmp_w, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            for idx_h, h in enumerate(hojas):
                it = iter(wb.get_sheet_by_name(h).to_python())
                hdr_raw = [_clean(c) for c in next(it, [])]
                if idx_h == 0:
                    headers = [c if c else f"COL_{i}" for i, c in enumerate(hdr_raw)]
                    w.writerow(["__KEY__"] + headers)
                idx_s = next(i for i, c in enumerate(hdr_raw) if "SKU" in c.upper() or "EXTERNAL" in c.upper())
                n_cols = len(headers)
                for row in it:
                    if not row or len(row) <= idx_s:
                        continue
                    sku = _clean(row[idx_s])
                    if not sku:
                        continue
                    w.writerow([_norm_key(sku)] + [_clean(row[i]) if i < len(row) else "" for i in range(n_cols)])

        tmp_sql = tmp_w.replace("\\", "/")
        con.execute(f"""
            CREATE OR REPLACE TABLE _comp_wk_act AS
            SELECT * FROM read_csv('{tmp_sql}', all_varchar=true, header=true);
        """)
    finally:
        if os.path.exists(tmp_w):
            os.remove(tmp_w)
        if tmp_xlsx and os.path.exists(tmp_xlsx):
            os.remove(tmp_xlsx)

    return "_comp_wk_act", headers, 'w."__KEY__"'


def _upsert_master_90(
    con: duckdb.DuckDBPyConnection,
    ruta_master: str,
    tabla_wk: str,
    expr_key_wk: str,
    period_id: int,
    tag_sem: str,
) -> None:
    """Agrega los SKUs de la semana al Parquet maestro conservando el MIN(FIRST_PERIOD_SEEN)."""
    master_sql = ruta_master.replace("\\", "/")
    tmp_pq = ruta_master + ".tmp"
    tmp_sql = tmp_pq.replace("\\", "/")

    con.execute(f"""
        COPY (
            SELECT
                KEY_SKU,
                MIN(FIRST_PERIOD_SEEN) AS FIRST_PERIOD_SEEN,
                ARG_MIN(FIRST_SOURCE, FIRST_PERIOD_SEEN) AS FIRST_SOURCE
            FROM (
                SELECT KEY_SKU, FIRST_PERIOD_SEEN, FIRST_SOURCE
                FROM read_parquet('{master_sql}')
                UNION ALL
                SELECT DISTINCT
                    {expr_key_wk} AS KEY_SKU,
                    CAST({int(period_id)} AS BIGINT) AS FIRST_PERIOD_SEEN,
                    '{tag_sem}' AS FIRST_SOURCE
                FROM {tabla_wk} w
                WHERE {expr_key_wk} != ''
            )
            GROUP BY KEY_SKU
        ) TO '{tmp_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)
    os.replace(tmp_pq, ruta_master)


def comparar_semana_vs_12wks(
    pais: str,
    semana_tag: str | None = None,
    nivel: str = NIVEL_DEFAULT,
    con_vivo: duckdb.DuckDBPyConnection | None = None,
    ruta_excel_semanal: str | None = None,
    period_id: int | None = None,
) -> str | None:
    """
    Compara la semana solicitada contra el Master 90/90 histórico (FIRST_PERIOD_SEEN < period_actual)
    y exporta únicamente los SKUs nuevos nuevos reales.
    """
    t0 = time.time()
    pais = pais.strip().upper()
    nivel = nivel.strip().upper()

    ruta_master = os.path.join(DIR_MASTER_90, f"master_skus_90_{pais}.parquet")
    if not os.path.isfile(ruta_master):
        print(f"[OMITIDO COMP {pais}] No se encontró '{ruta_master}'. Corre primero el generador de master 90/90.")
        return None

    es_con_propia = con_vivo is None
    con = duckdb.connect() if es_con_propia else con_vivo
    if es_con_propia:
        con.execute("PRAGMA threads = 8;")

    try:
        # 1) Resolver fuente de la semana a evaluar y carpeta de salida
        if con_vivo is not None:
            tabla_wk = "aud_items_90" if nivel == "90" else "aud_items_tot"
            headers = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {tabla_wk}").fetchall()]
            col_sku = next(c for c in headers if "SKU" in c.upper())
            expr_key_wk = _expr_key_sql(f'w."{col_sku}"')
            tag_sem = _normalizar_tag_semana(semana_tag) or "SEM"
            pid_actual = int(period_id) if period_id else _semana_tag_a_period(tag_sem)
            dir_salida = BASE_OUT_DIR
        else:
            if ruta_excel_semanal and os.path.isfile(ruta_excel_semanal):
                ruta_sem = ruta_excel_semanal
                m = re.search(r"_(W\d+)(?:\D|$)", os.path.basename(ruta_sem).upper())
                tag_sem = _normalizar_tag_semana(semana_tag or (m.group(1) if m else None)) or "SEM"
            else:
                ruta_sem, tag_sem = _resolver_excel_semanal(pais, semana_tag=semana_tag)
            if not ruta_sem or not tag_sem:
                print(f"[OMITIDO COMP {pais} | {semana_tag or 'ULTIMA'}] No se encontró Excel semanal en '{BASE_OUT_DIR}'.")
                return None
            pid_actual = int(period_id) if period_id else _semana_tag_a_period(tag_sem)
            dir_salida = os.path.dirname(ruta_sem)
            tabla_wk, headers, expr_key_wk = _cargar_semana_desde_excel(con, ruta_sem, nivel)

        # 2) Cargar SKUs históricos estrictamente anteriores a la semana evaluada
        master_sql = ruta_master.replace("\\", "/")
        con.execute(f"""
            CREATE OR REPLACE TABLE _comp_hist_skus AS
            SELECT KEY_SKU, FIRST_SOURCE
            FROM read_parquet('{master_sql}')
            WHERE FIRST_PERIOD_SEEN < {int(pid_actual)};
        """)
        tot_hist = con.execute("SELECT COUNT(*) FROM _comp_hist_skus").fetchone()[0]
        fuentes_hist = [
            f"{r[0]} ({r[1]:,})"
            for r in con.execute(
                f"SELECT FIRST_SOURCE, COUNT(*) FROM read_parquet('{master_sql}') "
                f"WHERE FIRST_PERIOD_SEEN < {int(pid_actual)} "
                f"GROUP BY 1 ORDER BY MIN(FIRST_PERIOD_SEEN)"
            ).fetchall()
        ]
        resumen_base = " + ".join(fuentes_hist) if fuentes_hist else "SIN HISTORIAL PREVIO"

        # 3) Filtrar nuevos nuevos reales (LEFT JOIN ... WHERE IS NULL)
        cols_sel = ", ".join(f'w."{c}"' for c in headers)
        con.execute(f"""
            CREATE OR REPLACE TABLE _comp_nuevos AS
            SELECT {cols_sel}
            FROM {tabla_wk} w
            LEFT JOIN _comp_hist_skus h ON {expr_key_wk} = h.KEY_SKU
            WHERE h.KEY_SKU IS NULL;
        """)

        col_vta = next((c for c in headers if "VENTA" in c.upper()), None)
        vta_expr = f'COALESCE(SUM(TRY_CAST(REPLACE(REPLACE(CAST("{col_vta}" AS VARCHAR), \'$\', \'\'), \',\', \'\') AS DOUBLE)), 0.0)' if col_vta else "0.0"

        tot_wk, vta_wk = con.execute(f"SELECT COUNT(*), {vta_expr} FROM {tabla_wk}").fetchone()
        tot_new, vta_new = con.execute(f"SELECT COUNT(*), {vta_expr} FROM _comp_nuevos").fetchone()
        pct_new = (tot_new / tot_wk) if tot_wk else 0.0

        # 4) Exportar Excel primero en disco local y subir en bloques de 4MB (cero corrupción en red)
        out_xlsx = os.path.join(dir_salida, f"MELI_{pais}_Nuevos_{nivel}_{tag_sem}.xlsx")
        fd_out, tmp_out = tempfile.mkstemp(suffix=".xlsx")
        os.close(fd_out)

        try:
            wb_out = xlsxwriter.Workbook(
                tmp_out,
                {"constant_memory": True, "strings_to_urls": False, "strings_to_formulas": False},
            )
            f_hdr = wb_out.add_format({"bold": True, "font_color": "#FFFFFF", "bg_color": "#1F497D", "border": 1})
            f_txt = wb_out.add_format({"border": 1})
            f_int = wb_out.add_format({"num_format": "#,##0", "border": 1})
            f_pct = wb_out.add_format({"num_format": "0.00%", "border": 1})
            f_mon = wb_out.add_format({"num_format": "$#,##0.00", "border": 1})

            ws_sum = wb_out.add_worksheet("Summary")
            ws_sum.hide_gridlines(2)
            ws_sum.set_column("A:A", 42)
            ws_sum.set_column("B:B", 68)
            ws_sum.write_row(0, 0, ["Métrica", "Valor"], f_hdr)
            ws_sum.write(1, 0, "País", f_txt); ws_sum.write(1, 1, pais, f_txt)
            ws_sum.write(2, 0, "Semana Evaluada", f_txt); ws_sum.write(2, 1, f"{tag_sem} (P{pid_actual} | Nivel {nivel}%)", f_txt)
            ws_sum.write(3, 0, "Base Histórica Comparada (< P actual)", f_txt); ws_sum.write(3, 1, resumen_base, f_txt)
            ws_sum.write(4, 0, "SKUs Únicos en Base Histórica 90/90", f_txt); ws_sum.write(4, 1, tot_hist, f_int)
            ws_sum.write(5, 0, f"Total SKUs {tag_sem} ({nivel}%)", f_txt); ws_sum.write(5, 1, tot_wk, f_int)
            ws_sum.write(6, 0, "SKUs Ya Existentes en 90/90 Previo", f_txt); ws_sum.write(6, 1, tot_wk - tot_new, f_int)
            ws_sum.write(7, 0, "SKUs Nuevos Reales (Excluyentes)", f_txt); ws_sum.write(7, 1, tot_new, f_int)
            ws_sum.write(8, 0, "% Nuevos sobre Semana", f_txt); ws_sum.write(8, 1, pct_new, f_pct)
            if col_vta:
                ws_sum.write(9, 0, f"Venta Valor Total {tag_sem}", f_txt); ws_sum.write(9, 1, vta_wk, f_mon)
                ws_sum.write(10, 0, "Venta Valor SKUs Nuevos Reales", f_txt); ws_sum.write(10, 1, vta_new, f_mon)

            cur = con.execute("SELECT * FROM _comp_nuevos")
            parte, fila_ws = 1, 1
            ws = wb_out.add_worksheet("Items_Nuevos")
            ws.hide_gridlines(2)
            ws.write_row(0, 0, headers, f_hdr)

            while True:
                chunk = cur.fetchmany(50_000)
                if not chunk:
                    break
                for row in chunk:
                    if fila_ws >= MAX_FILAS_EXCEL:
                        parte += 1
                        ws = wb_out.add_worksheet(f"Items_Nuevos_P{parte}")
                        ws.hide_gridlines(2)
                        ws.write_row(0, 0, headers, f_hdr)
                        fila_ws = 1
                    ws.write_row(fila_ws, 0, [("" if v is None else v) for v in row])
                    fila_ws += 1

            wb_out.close()
            _copiar_bloques(tmp_out, out_xlsx)
        finally:
            if os.path.exists(tmp_out):
                os.remove(tmp_out)

        # 5) Auto-actualizar el Master 90/90 con la semana procesada (solo nivel 90)
        if nivel == "90":
            _upsert_master_90(con, ruta_master, tabla_wk, expr_key_wk, pid_actual, tag_sem)

        print(
            f"[OK NUEVOS {pais} | {tag_sem} (P{pid_actual})] {time.time() - t0:.1f}s | "
            f"Base previa: {tot_hist:,} | Semana: {tot_wk:,} | Nuevos Reales: {tot_new:,} ({pct_new*100:.2f}%) -> {out_xlsx}",
            flush=True,
        )
        return out_xlsx

    finally:
        con.execute("DROP TABLE IF EXISTS _comp_hist_skus;")
        con.execute("DROP TABLE IF EXISTS _comp_nuevos;")
        con.execute("DROP TABLE IF EXISTS _comp_wk_act;")
        if es_con_propia:
            con.close()


def main():
    todos = ["ARG", "BRA", "CHI", "COL", "MEX", "PER", "URY"]
    default_p = ", ".join(PAISES if isinstance(PAISES, list) else [PAISES])
    raw_p = input(f"Países [Enter = {default_p} | ej: PER,CHI | TODOS]: ").strip().upper()
    if not raw_p:
        lista_paises = [PAISES] if isinstance(PAISES, str) else list(PAISES)
    elif raw_p in ("TODOS", "ALL", "7"):
        lista_paises = todos
    else:
        lista_paises = [p.strip() for p in raw_p.replace(" ", ",").split(",") if p.strip()]

    raw_s = input("Semana(s) a comparar (ej: W47 | W47,W48,W49 | Enter = última disponible): ").strip().upper()
    semanas = [s.strip() for s in raw_s.replace(" ", ",").split(",") if s.strip()] if raw_s else [None]

    nv = input(f"Nivel [90 / TOTAL | Enter = {NIVEL_DEFAULT}]: ").strip().upper()
    nivel = nv if nv in ("90", "TOTAL") else NIVEL_DEFAULT

    for p in lista_paises:
        for sem in semanas:
            comparar_semana_vs_12wks(p.strip().upper(), semana_tag=sem, nivel=nivel)


if __name__ == "__main__":
    main()