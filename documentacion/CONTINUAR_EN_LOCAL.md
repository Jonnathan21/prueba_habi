# Continuar en local — guía detallada

Todo lo de abajo YA se probó y funciona en el entorno donde armé este repo,
excepto lo marcado explícitamente como "sin probar aquí" (por restricciones de
red del sandbox). Este documento es tu checklist para retomar en tu PC.

## 0. Setup base

```bash
cd habi_prueba
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

`requirements.txt` ya incluye todo lo usado para correr el pipeline local:
pandas/duckdb/pyarrow/lxml/requests/pytest/pyyaml/matplotlib/dagster/
dagster-webserver/tabulate/dbt-duckdb. Las dependencias de GCP
(google-cloud-bigquery, google-cloud-storage, dbt-bigquery) están comentadas
al final del archivo -- solo hacen falta para la sección 5 (BigQuery real).

## 1. Verificación rápida de que todo sigue funcionando

```bash
python ingesta/extraer.py --skip-remote
python transformacion/python_alternativa/run.py
pytest tests/ -v          # deben pasar 17/17
python analisis/generar_graficos.py
```

Si los 17 tests pasan y `data/consumo/fact_segmento_co.csv` tiene 16 filas, estás
en el mismo punto donde quedé yo.

## 2. Probar la API real de NY (pendiente, no se pudo probar aquí)

```bash
python ingesta/extraer.py     # SIN --skip-remote
```

Qué revisar si falla:
- **Error 403/429**: SODA tiene rate limit sin API key. Si pasa, registra un
  `app token` gratis en https://data.ny.gov/profile/edit/developer_settings y
  agrégalo como header `X-App-Token` en `desde_api_remota()` (`ingesta/extraer.py`).
- **Timeout**: revisa tu red; el endpoint es `https://data.ny.gov/resource/yv49-emnc.json`.
- **Campos distintos a los esperados**: SODA a veces cambia nombres de columna
  entre datasets. Si pasa, ajusta el parseo en `staging.py` (aún no tiene una
  función `staging_ny()` — hay que crearla siguiendo el mismo patrón que
  `staging_usa()`).
- Confirma que el manifest (`data/raw/_manifest.jsonl`) registra la corrida con
  `source: ny_state_surplus` y que corriendo el script una segunda vez retoma
  desde el offset guardado (idempotencia) en vez de descargar todo de nuevo.

Una vez funcione, hay una pieza que falta y vale la pena cerrar antes de la
sustentación: **`staging_ny()` y usarla en `fact_segmento_co` o en un fact
adicional** — ahora mismo la fuente remota se ingiere a raw pero no se
transforma. Aunque no es requisito estricto (el pipeline ya cumple con
ingesta+transformación+consumo con las otras 3 fuentes), completar esto la
hace ver más sólida en la sustentación.

## 3. Dagster — ya probado y funcionando aquí (sin la fuente NY, por red)

Archivo: `orquestacion/dagster_defs.py`. Son 8 assets que ENVUELVEN las
funciones ya construidas en `ingesta/extraer.py` y
`transformacion/python_alternativa/{staging,consumo,validar_contrato}.py` — no
duplica lógica de negocio en dos lugares.

```bash
# opción A: con la UI (recomendado para la sustentación, se ve el lineage)
dagster dev -f orquestacion/dagster_defs.py
# abre http://localhost:3000, click "Materialize all"

# opción B: sin UI, para probar rápido
python orquestacion/dagster_defs.py
```

Con la UI abierta puedes:
- Ver el gráfico de dependencias raw → staging → consumo → contrato.
- Materializar solo un asset (útil para probar `raw_ny_state_surplus` sola
  una vez tengas red real).
- Ver la metadata que cada asset expone (filas, margen promedio, preview de
  la tabla) — configurada en `MaterializeResult(metadata=...)`.

**Cerrado en local**: `raw_ny_state_surplus` y `staging_ny_state_surplus` ya
están en el `materialize()` del `__main__` y en `Definitions` — confirmado
`Dagster materialize exitoso: True` contra la API real de NY, con las 10
assets corriendo end-to-end (raw → staging → consumo → contrato).

**Cerrado**: `schedule_diario` (`ScheduleDefinition`, cron `0 6 * * *`) corre
`pipeline_completo_job` (todas las assets) una vez al día, según la cadencia
de batch diario definida en `arquitectura/DISENO.md`. En la UI de Dagster
(`dagster dev`), sección **Automation**, se ve el schedule y se puede activar
con el toggle — muestra la parte de "actualización periódica" en vivo, no
solo en el diagrama.

## 4. dbt — ya probado y funcionando aquí (`dbt build` en verde, 10/10)

Carpeta: `transformacion/dbt_opcional/`. Reproduce en SQL exactamente la misma
lógica y los mismos números que la versión Python (`stg_co_transacciones` y
`fct_segmento_co`), con tests nativos de dbt en vez de asserts en Python.

```bash
cd transformacion/dbt_opcional
dbt build --profiles-dir .
```

Debe dar `Done. PASS=19 WARN=0 ERROR=0` (incluye `stg_usa_transactions` y
`stg_macro_housing_index`, agregados y validados fila a fila contra la versión
Python — mismos 6000/36 registros, misma suma de `fair_market_value` y de
`price_index`). Para inspeccionar el resultado:

```bash
python3 -c "
import duckdb
con = duckdb.connect('habi.duckdb')
print(con.execute('select * from main.fct_segmento_co').df())
"
```

**Cerrado**: `stg_usa_transactions.sql` y `stg_macro_housing_index.sql` ya
están, con tests y validados contra la versión Python. Nota de implementación:
`stg_usa_transactions` usa `read_ndjson_objects` + `json_extract_string` en vez
de `read_json_auto` — la inferencia automática de DuckDB detecta
`transaction_date` como `DATE` y "corrige" el año corrupto de forma
**incorrecta** (`'0024-06-18'` se vuelve año `24`, no `2024`, porque interpreta
el `00` inicial como ruido). Extraer el string crudo evita esa trampa y deja
la corrección de año explícita, igual que en Python.

**Lo que falta si quieres que dbt cubra el 100%** (NY sigue sin modelo dbt —
tampoco está en `fact_segmento_co` en la versión Python, ver `CASO.md` punto 7):
- `stg_ny_state_surplus.sql` (opcional, mismo patrón que los otros).
- ~~Tests adicionales~~ -- hecho: 17 tests nuevos (`models/schema.yml` +
  `tests/*.sql`), todos en `severity: warn` para no bloquear el build, cubriendo
  calidad de datos (rangos, `accepted_values` en `tipo`/`transaction_type`,
  grain de `stg_macro_housing_index`) y reglas de negocio (fórmula del margen
  recalculada de forma independiente, `tasa_conversion_pct` entre 0-100,
  cardinalidad de `fact_segmento_co`). Se optó por tests genéricos + singulares
  en vez de instalar `dbt_utils` (`accepted_range`, etc.) -- con 4 modelos y un
  puñado de reglas puntuales, una dependencia nueva no se justificaba; SQL
  plano en `tests/` es igual de expresivo y más fácil de explicar en la
  sustentación. Probado en verde contra duckdb Y BigQuery (36/36 en ambos).
- Documentación generada: `dbt docs generate && dbt docs serve` — da un sitio
  navegable con el lineage y las descripciones de cada columna, muy vistoso
  para la sustentación.

**Nota de decisión para la sustentación**: la prueba dice explícitamente que
dbt es un plus, no un requisito, y que Python/SQL estructurado y testeado es
"plenamente válido". Tener AMBAS versiones (Python ya completa y probada, dbt
parcial pero probado y con los mismos resultados) es más fuerte que elegir
una sola — demuestra que entiendes cuándo cada herramienta aplica, no que
dependes de una.

## 5. BigQuery real — implementación (no solo diseño), probada contra el proyecto GCP `habi-503701`

`arquitectura/DISENO.md` documentaba el flujo GCS → BigQuery → dbt → Dagster
como diseño. Esto va un paso más allá: está implementado y corrido de
verdad contra un proyecto GCP real (`habi-503701`), no solo descrito.

**Qué se armó:**
- Service account `habi-pipeline-local` con `BigQuery Data Editor`,
  `BigQuery Job User`, `Storage Object Admin` (+ `Storage Admin` puntual para
  crear el bucket una vez).
- Bucket `gs://habi-raw-503701` (región `US`, para coincidir con el dataset
  `raw` de BigQuery).
- `ingesta/subir_a_gcp.py`: sube `data/raw/` a
  `gs://habi-raw-503701/raw/<fuente>/fecha_extraccion=YYYY-MM-DD/` y crea (o
  reemplaza) external tables en `habi-503701.raw` con particionamiento Hive
  automático sobre `fecha_extraccion`.
- `transformacion/dbt_opcional/`: target `bigquery` nuevo en `profiles.yml`
  (método `oauth`, usa `GOOGLE_APPLICATION_CREDENTIALS`). Los 3 modelos de
  staging (`stg_co_transacciones`, `stg_usa_transactions`,
  `stg_macro_housing_index`) tienen ahora una rama `{% if target.type ==
  'bigquery' %}` que lee de `{{ source('raw', ...) }}` en vez de
  `read_parquet`/`read_ndjson_objects` — misma lógica de negocio, sintaxis de
  cada dialecto. `fct_segmento_co` no necesitó cambios (SQL ya portable) más
  que `{{ config(schema='consumo') }}` para que caiga en un dataset separado
  de `staging` (ver `macros/generate_schema_name.sql`).
- `orquestacion/dagster_defs.py`: `landing_gcs_bigquery` (grupo
  `cloud_landing`) + un asset **por modelo dbt**, en `cloud_staging` o
  `cloud_consumo` según corresponda (`dbt_stg_co_transacciones`,
  `dbt_fact_segmento_co`, etc. — ver `_DBT_MODELOS_CLOUD`), espejo de los
  grupos `raw`/`staging`/`consumo` locales para que se vea de inmediato en
  la UI de Dagster que son la misma capa, versión BigQuery. Cada uno corre
  `dbt build --select <modelo>` por separado en vez de un solo `dbt build`
  opaco, para que el lineage staging→gold se vea real. Deliberadamente
  **fuera** del schedule diario y del `materialize()` del `__main__` —
  tocan un proyecto GCP real (cuesta dinero, aunque marginal) y requieren
  credenciales, así que se disparan a mano vía el job `pipeline_bigquery_job`.
  **Por qué no `dagster-dbt`** (daría esto nativo, vía `@dbt_assets`): su
  versión más reciente (0.29.15) ya fija `dagster==1.13.15` -- coincide con
  este proyecto -- pero requiere Python `<3.14`; este venv es 3.14.4.
  Confirmado con `pip install dagster-dbt`: falla al compilar `cffi`.

**Nota (repo público):** si estás clonando este repo desde fuera, no hay
ninguna key en texto plano — ver `README.md` sección 5 para el flujo con
`orquestacion/gcp_key.enc.json` (cifrado) + `HABI_GCP_KEY_PASSPHRASE`. Lo de
abajo asume que ya tienes `GOOGLE_APPLICATION_CREDENTIALS` apuntando a un
archivo JSON plano (tu propia key, o la ya descifrada).

**Comando para reproducir de punta a punta** (requiere `GOOGLE_APPLICATION_CREDENTIALS`
apuntando a la key de la service account, con los roles de arriba):

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/ruta/a/habi-pipeline-local.json
pip install google-cloud-bigquery google-cloud-storage dbt-bigquery   # no vienen por defecto, ver requirements.txt

python ingesta/subir_a_gcp.py --incluir-ny        # sube raw a GCS + crea external tables
cd transformacion/dbt_opcional
dbt build --profiles-dir . --target bigquery       # staging + consumo en BigQuery real
```

O vía Dagster (recomendado para la sustentación — se ve en la UI):
```bash
dagster dev -f orquestacion/dagster_defs.py
# UI -> Jobs -> pipeline_bigquery_job -> Launch Run
```

Resultado verificado: `dbt build --target bigquery` da `PASS=19 WARN=0
ERROR=0`, y `habi-503701.consumo.fct_segmento_co` tiene los mismos 16 filas y
el mismo margen promedio (**-0.2826%**) que la versión local en DuckDB —
validado fila a fila, no solo "corrió sin error".

**Hallazgo real durante la implementación, vale la pena mencionarlo en la
sustentación**: si se deja que BigQuery autodetecte el esquema de una external
table JSON (`autodetect=True`), infiere `transaction_date` como tipo `DATE` —
y en el proceso "corrige" el año corrupto de forma incorrecta
(`'0024-06-18'` se autodetecta con año `24`, no `2024`), exactamente el mismo
problema que ya se había encontrado con `read_json_auto` en DuckDB, pero acá
es peor: pasa al **definir la tabla**, no en cada query, así que ni
recasteando después se recupera el string original. La solución fue forzar un
esquema explícito (todo `STRING`) en `ingesta/subir_a_gcp.py` para las fuentes
JSON — mismo principio de "raw = fiel a la fuente, sin interpretar tipos" que
ya aplicaba a nivel local, ahora también a nivel de external table.

**Otro hallazgo**: la última versión de `dagster-dbt` (0.28.8, la que daría
lineage automático por-modelo-dbt en la UI de Dagster) fija `dagster==1.12.8`,
que no soporta Python 3.14. Por eso `dbt_build_bigquery` envuelve `dbt build`
por subprocess (mismo patrón que el resto de `dagster_defs.py`: "los assets
envuelven, no duplican lógica") en vez de usar `@dbt_assets` — se pierde el
lineage nativo por modelo, se gana no depender de un paquete roto en este
entorno. Si se corre en un entorno con Python ≤3.13, vale la pena revisar de
nuevo `dagster-dbt` para ese lineage más fino.

**Costos**: con este volumen (decenas de miles de filas) el costo real es
centavos — BigQuery on-demand cobra por bytes escaneados y GCS por GB/mes.
Recomendado dejar un budget alert bajo (~$5 USD) en la cuenta de facturación,
ver el paso de billing en la consola.

## 6. Checklist antes de la sustentación

- [x] Confirmar que la API de NY funciona end-to-end (sección 2)
- [x] Completar `staging_ny()` y conectarla en Dagster (`staging_ny_state_surplus`)
- [x] Correr `dagster dev` y familiarizarte con la UI (te van a preguntar cómo
      se ve en producción — mostrar la UI en vivo es más convincente que el diagrama)
- [x] Terminar los modelos dbt de USA y macro (`stg_usa_transactions`,
      `stg_macro_housing_index`) — hecho y validado contra Python
- [x] Implementación real contra BigQuery (sección 5) — GCS + external tables +
      dbt target bigquery + assets de Dagster, probado end-to-end contra
      `habi-503701`, mismos resultados que la versión local
- [ ] Releer `documentacion/CASO.md` completo — ahí están todas las decisiones
      que te van a preguntar en la entrevista, incluida la corrección de
      criterio sobre los IDs duplicados
- [ ] Practicar explicar el hallazgo de negocio (margen -0.28% vs. mercado +6%)
      sin mirar el documento — es el punto más fuerte de todo el caso
