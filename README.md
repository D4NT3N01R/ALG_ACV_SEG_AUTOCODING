# MELI ACV 90/90 (BAU) — Guía Rápida de Ejecución

Pipeline interactivo (**Python + DuckDB + Oracle SIRVAL**) para la corrida semanal de Mercado Libre LATAM (`ARG, BRA, CHI, COL, MEX, PER, URY`).

---

## 1. Qué cambió respecto a la versión anterior

Ya **no** es solo ejecutar `python main.py` y esperar el Excel final:
* **Menú CLI interactivo en 2 Fases:** eliges países, semanas y modo en caliente (no necesitas editar `config.py` en cada corrida).
* **Gates de control antes de entregar a validación:** detiene el flujo si quedan `NANKEY = -1` y audita cambios contra la semana anterior.
* **Integración directa en memoria:** lee el `.parquet` validado directo desde red (sin CSV intermedio ni catálogos viejos).
* **Conectado al servidor compartido** (`USAR_SERVIDOR_RED = True` en `config.py`).

---

## 2. Backup mínimo para correr en tu equipo

Coloca estas carpetas/archivos en la raíz del proyecto (junto a los `.py` y los catálogos base de Pharma/Perecederos):

* `HISTORIAL_ORACLE/` — Parquets crudos semanales (necesarios para Fase 2 y `WKOLD` en Gate 2).
* `SNAPSHOTS_90/` — Cortes ligeros del 90/90 previo para Gate 2.
* `CACHE_ORACLE/` — Cachés de `CHARS` y `DESCRIPTIONS` (evitan re-consultar Oracle).
* `estado_pipeline.json` — Trazabilidad de semanas aprobadas y países en `STAND_BY_GATE1`.
* `HISTORIAL_SKUS_90/` — Solo si vas a correr el comparativo de nuevos (`[4] COMP 90` o al final de Fase 2).

**Dependencias (Python 3.10+):**
```bash
pip install duckdb oracledb pandas pyarrow xlsxwriter python-calamine openpyxl
```

---

## 3. Navegación CLI (`python main.py`)

```text
  [1] FASE 1    : Extracción Oracle + Gate 1 & Gate 2 -> Nuevo RR29 (CSV)
  [2] FASE 2    : Post-validación (Integrador + Balanceo 90.99% + Excel)
  [3] ESTADO    : Ver trazabilidad (estado_pipeline.json)
  [4] COMP 90   : Comparativo de SKUs nuevos reales vs Master 90/90
  [5] RECUPERAR : Inyectar NANKEYs de Gate 1 desde servidor -> Nuevo RR29
  [0] SALIR
```

### Flujo semanal paso a paso

1. **`[1] FASE 1` (Extracción + Gates)**
   * Capturas país(es) (`PER`, `ARG,MEX` o `TODOS`) y eliges modo:
     * **`[1]` Última semana automática (default BAU):** busca la última semana cerrada en `RAWDATA` hacia atrás.
     * **`[2]` Rango personalizado:** pide semana inicio/fin en formato **correlativo** (ver sección 6).
     * **`[3]` Incremental acumulado** / **`[4]` Solo re-evaluar Gates** sobre último Parquet local (sin Oracle).
   * **Gate 1 (`NANKEY = -1`, bloqueante):** si tras rescatar en `XCODES` siguen quedando `-1`, frena en `STAND_BY_GATE1` y exporta la evidencia en `GATES_REPORTES/{PAIS}/GATE1_NANKEY_MENOS1_*.csv`.
   * **Gate 2 (`WKOLD` vs `WKNEW`, no bloqueante):** reporta cambios de `NANKEY` o descripción (`< 90%` similitud) y marca si afectan al 90/90 anterior, pero deja continuar el flujo.
   * **Salida aprobada:** sube `RR29_BUFF_{PAIS}_{WXX}_P{PID}_{FECHA}.csv` a red (`SALIDA_NUEVO_RR29\{PAIS}\`).

2. **`[5] RECUPERAR` (Solo si un país quedó en `STAND_BY_GATE1`)**
   * Sube/edita el archivo `GATE1_NANKEY_MENOS1_{PAIS}_*.csv` (o `.xlsx`) con los `NANKEY` llenos en `BAU MELI\GATES_REPORTES\{PAIS}\`.
   * Corre `[5]` (o directo `python recuperador_gate1.py MEX`): inyecta los `NANKEY`, consulta `PC/CATEGORIA` en Oracle, recalcula `ITEM_TYPE`, corre Gate 2 y exporta el Nuevo RR29.
   * Si aún quedan `-1`, pregunta en consola si deseas forzar la exportación del CSV con faltantes (`[s/N]`).

3. **Paso externo:** correr procesado de RR29 luego predicción de LIDWINA y corrección de `CATEGORIA_NIQ` y dejar el `.parquet` en `BAU MELI\PREDICCION_CAT_CORREGIDA\`.

4. **`[2] FASE 2` (Balanceo ACV 90.99% + Entregable)**
   * Eliges país(es) y si corre comparativo de nuevos al cierre (`[S/n]`).
   * Seleccionas la semana disponible de `HISTORIAL_ORACLE/{PAIS}` (marca por default la última aprobada).
   * Para el Parquet de validación: **`Enter`** auto-detecta el más reciente en `PREDICCION_CAT_CORREGIDA\`, o puedes pegar una ruta manual.
   * Exporta `MELI_{PAIS}_Auditoria_Autocoding_Final_{WXX}.xlsx` en `PONDERACION_SALIDA\` (en **BRA** omite `Total_de_Items` por rendimiento), guarda el snapshot en `SNAPSHOTS_90/` y actualiza el Master si aplica.

5. **`[3] ESTADO` y `[4] COMP 90`**
   * `[3]` Muestra la última corrida, estatus de Gates y snapshots por país.
   * `[4]` Permite re-correr el comparativo de SKUs nuevos reales indicando semana(s) **anuales** (ej. `W51`).

---

## 4. Rutas en Servidor (`\\10.7.75.72\NEWPlat\Data RAW PC146 Perecederos\BAU MELI`)

| Carpeta | Uso |
| :--- | :--- |
| `SALIDA_NUEVO_RR29\{PAIS}\` | **Salida Fase 1 / Recuperador:** CSV del Nuevo RR29. |
| `PREDICCION_CAT_CORREGIDA\` | **Entrada Fase 2:** `.parquet` con predicción y `CATEGORIA_NIQ`. |
| `PONDERACION_SALIDA\` | **Salida Fase 2 / COMP 90:** Excels finales de auditoría y nuevos. |

## 4.5. Ruta en local

| `GATES_REPORTES\{PAIS}\` | **Entrada Recuperador `[5]`:** CSV/XLSX editado con `NANKEY` corregidos. |

(si es la unica ruta en local, muevo los gates manualmente a la VM, me dio flojera jaja, perdon)
---

## 5. Scripts Esenciales

| Script | Rol |
| :--- | :--- |
| `main.py` | Menú CLI y orquestador de todo el flujo. |
| `config.py` | Credenciales Oracle, rutas red/local, umbral `0.9099`, calendario y mapeo de países. |
| `ext_oracle_data.py` | Extracción Oracle (`RAWDATA` + `BUFFERDETAIL`, fallback a `DESCRIPTIONS`, rescate `XCODES` y `CHARS`). |
| `gatevalidator.py` | Gate 1 (`-1`), Gate 2 (`WKOLD` vs `WKNEW`) y exportación del Nuevo RR29. |
| `recuperador_gate1.py` | Inyección de `NANKEY` desde servidor + enriquecimiento en Oracle. |
| `integradoracv.py` | Cruce en memoria Oracle + Parquet de validación y normalización LPC a 5 dígitos. |
| `duckdb_engine.py` | Balanceo Cap-and-Trade `90.99%`, Autocoding, segmentos y Banded Packs. |
| `excel_builder.py` | Exportación del libro Excel final y gráficas ACV. |
| `comparativo_12wks.py` | Detección de SKUs nuevos reales contra `HISTORIAL_SKUS_90/` + UPSERT automático. |
| `state_manager.py` | Persistencia de `estado_pipeline.json`, snapshots y versionado. |

---

## 6. Puntos Clave de Operación

* **Semanas correlativas vs. anuales:** el **Modo 2 de Fase 1** pide **semana correlativa** (ancla `W1 2025 = P2348`; ej. `103` = `W51 2026 / P2450`, `104` = `W52 2026 / P2451`). Los nombres de archivo y `[4] COMP 90` usan **semana anual** (`W51`).
* **Reintento automático de `-1`:** si vuelves a correr Fase 1 (Modo 1, 2 o 3) sobre una semana que ya existe en checkpoint/historial con filas en `-1`, solo re-consulta `XCODES + CHARS` sin bajar todo de nuevo.
* **Fallback si `BUFFERDETAIL` ya se purgó:** `ext_oracle_data.py` consulta automáticamente `HISTORIAL_ORACLE` + `CACHE_ORACLE` + `{esquema}.DESCRIPTIONS` (con checkpoint cada 50 lotes, reanudable).
* **Antes de ejecutar:** valida VPN activa (Oracle + VM SMB) y cierra cualquier Excel/CSV del pipeline que tengas abierto para evitar `PermissionError`.
