# Prueba Técnica — Data Platform Engineer · Habi

Pipeline de datos end-to-end (ingesta → staging → consumo → análisis de
negocio), con una implementación real y corrida contra GCP (GCS + BigQuery +
dbt + Dagster), no solo diseñada en un documento.

**Hallazgo principal:** el mercado inmobiliario colombiano se apreció 6% en
2024, pero el margen implícito promedio del portafolio de Habi fue **-0.28%**
— prácticamente en punto de equilibrio. Detalle completo, gráficos y
recomendaciones en [`analisis/README.md`](analisis/README.md).

## Cómo probarlo en tu máquina

Requisitos: **Python 3.11+** (se desarrolló y probó con 3.14; no usa sintaxis
específica de esa versión, pero no se validó en versiones anteriores) y `git`.

### 1. Clonar e instalar

**Linux / macOS / WSL:**
```bash
git clone <URL-DE-ESTE-REPO>
cd habi_prueba
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**Windows (PowerShell):**
```powershell
git clone <URL-DE-ESTE-REPO>
cd habi_prueba
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```
> Si PowerShell bloquea la activación (`... no se puede cargar porque la
> ejecución de scripts está deshabilitada`), corre una vez:
> `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` y reintenta.

### 2. Correr el pipeline local (sin ninguna cuenta cloud — 100% local)

Mismos comandos en Windows y Linux/macOS una vez el entorno virtual está activo:

```bash
# Ingesta: 3 fuentes locales (CSV, JSON paginado, XML)
# + API remota real de NY (data.ny.gov) -- quítale --skip-remote si tienes internet
python ingesta/extraer.py --skip-remote

# Staging -> consumo -> validación de contrato
python transformacion/python_alternativa/run.py

# Tests (17 casos: ingesta + staging + consumo)
pytest tests/ -v

# Gráficos del análisis de negocio (data/consumo -> analisis/img/*.png)
python analisis/generar_graficos.py
```

Si los 17 tests pasan y `data/consumo/fact_segmento_co.csv` tiene 16 filas,
el pipeline está corriendo igual que en el entorno donde se construyó.

Salida:
- `data/raw/` — parquet/jsonl por fuente + `_manifest.jsonl` (log de ingesta, idempotente)
- `data/staging/` — datos tipados y limpios + `_staging_log.jsonl`
- `data/consumo/fact_segmento_co.parquet` (y `.csv`) — tabla lista para el análisis

### 3. dbt (mismo resultado, en SQL, sobre DuckDB local)

```bash
cd transformacion/dbt_opcional
pip install dbt-duckdb   # ya viene en requirements.txt
dbt build --profiles-dir . --target dev
```
Debe dar `Done. PASS=19 WARN=0 ERROR=0`.

### 4. Dagster (orquestación, con UI)

Desde la raíz del repo, con el entorno virtual activo:
```bash
dagster dev -f orquestacion/dagster_defs.py
```
Abre `http://localhost:3000` → **Materialize all**. Se ve el lineage
raw → staging → consumo → contrato, y en la pestaña **Automation** el
schedule diario (`0 6 * * *`).

### 5. Probar contra BigQuery real (opcional)

La sección "cloud" del pipeline (GCS → BigQuery external tables → dbt →
Dagster) corre contra un proyecto GCP real, no es solo diseño — ver
`documentacion/CONTINUAR_EN_LOCAL.md` sección 5 para el detalle técnico
completo y los hallazgos de esa implementación.

La credencial de la service account **no está en texto plano en este repo**
(es público). Está cifrada en `orquestacion/gcp_key.enc.json`. Para probarla:

1. La passphrase de descifrado va en el correo con el que se entrega esta
   prueba (pegada en el cuerpo o adjunta) -- no está en este repo a
   propósito, porque es público. Si no la tienes a mano, pídemela.
2. Instala las dependencias opcionales de GCP:
   ```bash
   pip install google-cloud-bigquery google-cloud-storage dbt-bigquery cryptography
   ```
3. Exporta la passphrase y levanta Dagster — el descifrado ocurre al vuelo,
   en memoria, solo mientras corre el asset. Puedes pegarla directo en el
   comando, o guardarla en un archivo local `passphrase.txt` en la raíz del
   repo para no volver a pegarla cada vez -- **ya está en `.gitignore`, nunca
   se sube a GitHub pase lo que pase**, pero de todas formas no lo compartas
   ni lo subas a ningún otro lado.

   **Linux / macOS / WSL:**
   ```bash
   export HABI_GCP_KEY_PASSPHRASE="<la passphrase que te compartieron>"
   # o, si la guardaste en passphrase.txt:
   export HABI_GCP_KEY_PASSPHRASE="$(cat passphrase.txt)"

   dagster dev -f orquestacion/dagster_defs.py
   ```
   **Windows (PowerShell):**
   ```powershell
   $env:HABI_GCP_KEY_PASSPHRASE = "<la passphrase que te compartieron>"
   # o, si la guardaste en passphrase.txt:
   $env:HABI_GCP_KEY_PASSPHRASE = (Get-Content passphrase.txt -Raw).Trim()

   dagster dev -f orquestacion/dagster_defs.py
   ```
4. En la UI: **Jobs → `pipeline_bigquery_job` → Launch Run**. Sube
   `data/raw/` a GCS, crea las external tables en BigQuery y corre
   `dbt build --target bigquery`.

   O sin UI:
   ```bash
   python ingesta/subir_a_gcp.py --incluir-ny
   cd transformacion/dbt_opcional && dbt build --profiles-dir . --target bigquery
   ```

Esta service account es de un solo uso, con permisos mínimos y de solo
lectura/escritura sobre los datasets de esta prueba — no reutilices la
passphrase para nada más.

## Organización del repo (y por qué)

```
fuentes/            fuentes crudas tal como se recibieron (no se editan)
ingesta/            código de extracción -> escribe a data/raw/
  extraer.py          un extractor por tipo de fuente (csv/json paginado/xml/api)
  subir_a_gcp.py       sube data/raw/ a GCS y crea external tables en BigQuery
  utils.py            metadata de proveniencia + manifest (idempotencia, auditoría)
transformacion/     capas staging -> consumo (Python completo + dbt paralelo)
contratos/          contrato de datos versionado sobre la capa de consumo
arquitectura/       diseño cloud (obligatorio)
analisis/           hallazgo de negocio para usuario no técnico
orquestacion/       Dagster: assets que envuelven ingesta/staging/consumo/contrato
  secretos_gcp.py     cifrado/descifrado de la credencial de GCP (ver sección 5)
documentacion/      CASO.md (decisiones) + CONTINUAR_EN_LOCAL.md (detalle técnico)
tests/              pruebas sobre ingesta y transformación
data/               zona de trabajo local (raw/staging/consumo) -- regenerable,
                    no es la fuente de verdad; se recrea corriendo el pipeline
                    (no se versiona, ver .gitignore)
```

Separo **código** (`ingesta/`, `transformacion/`) de **datos generados**
(`data/`) porque son ciclos de vida distintos: el código se versiona siempre,
los datos son un artefacto reproducible del código + las fuentes.

## Fuentes elegidas

| Fuente | Uso |
|---|---|
| `co_transacciones_habi.csv` | Núcleo del análisis (negocio real de Habi) |
| `usa_transactions_page_*.json` | Ingesta de API paginada + contexto de mercado |
| `macro_housing_index.xml` | Serie de tendencia mensual |
| NY State Surplus Real Estate Sales (API remota, data.ny.gov) | Conexión real a fuente remota vía API pública (SODA), paginación `$limit/$offset` — confirmada funcionando end-to-end, idempotencia validada con corridas repetidas |
| `india_metro_housing.csv` | **Excluida** — sin fecha, no permite serie temporal ni cruce honesto con el índice macro; no aporta al negocio de Habi en CO |

Justificación completa de cada decisión en [`documentacion/CASO.md`](documentacion/CASO.md).

## Estado del proyecto

- [x] Ingesta (raw) — 3 fuentes locales + API remota real, con tests
- [x] Transformación (staging → consumo), 17 tests pasando
- [x] Contrato de datos — validado automáticamente en cada corrida
- [x] dbt — 4 fuentes en staging + 5 modelos gold (uno por fuente, más un
      cruce CO×macro y una unión de las 3 transaccionales), 61 tests en
      DuckDB y en BigQuery real (ver `documentacion/CASO.md` sección 5.1)
- [x] Arquitectura cloud (GCP) — diseño en `arquitectura/DISENO.md`, con el
      tramo GCS → BigQuery → dbt → Dagster implementado y corrido contra un
      proyecto GCP real (detalle en `documentacion/CONTINUAR_EN_LOCAL.md`)
- [x] Dagster — orquestación probada con UI y `materialize()`, job separado
      para el tramo BigQuery
- [x] Análisis de negocio — `analisis/README.md`

Lo que queda como diseño (no implementación) y por qué, en `documentacion/CASO.md` punto 7.
