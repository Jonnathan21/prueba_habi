# Documentación del caso

> Este documento se va completando a medida que avanza la prueba. Estado actual:
> fuentes + ingesta. Faltan: problema de negocio formal, transformación, contrato,
> arquitectura, análisis.

## 1. Exploración de fuentes y decisiones

Perfilé las 4 fuentes incluidas antes de decidir. Hallazgos:

| Fuente | Filas | Calidad observada |
|---|---|---|
| `co_transacciones_habi.csv` | 45,900 | 367 nulos en `precio_cop`; **900 IDs duplicados**; columna `estado` con 4 valores (publicada/vendida/comprada/remodelacion) que mapea el ciclo compra→remodelación→venta del negocio de Habi |
| `india_metro_housing.csv` | 18,000 | Sin nulos, pero **sin columna de fecha** |
| `usa_transactions_page_*.json` | 6,000 (6 páginas) | `transaction_date` con año corrupto de forma sistemática (`0024-01-01` en vez de `2024-01-01`); nulos esperados en `lease_rate`/`sale_price` según el tipo de transacción (no es error, es estructura condicional del dato) |
| `macro_housing_index.xml` | 36 obs. (12 meses x 3 países) | Sin problemas aparentes |

### Incluidas
- **`co_transacciones_habi.csv`** — es la fuente con más valor de negocio: es data propia de Habi y la única con el campo `estado`, que permite modelar el funnel real compra→remodelación→venta (ver problema de negocio en la sección 2, pendiente de redactar).
- **`usa_transactions_page_*.json`** — cumple el requisito de ingesta de API paginada real (`meta.next`) y aporta contexto de mercado (comparación opcional de atractivo de expansión).
- **`macro_housing_index.xml`** — serie de tendencia mensual, útil para contextualizar si el mercado CO está en expansión o contracción durante el período de la data de Habi.
- **NY State Surplus Real Estate Sales (API remota, data.ny.gov)** — fuente remota real vía API pública SODA, para demostrar conexión a origen fuera del entorno local (paginación `$limit/$offset`).

### Excluida
- **`india_metro_housing.csv`** — sin fecha, no permite construir serie temporal ni cruzarla honestamente con el índice macro mensual (asumir un año sería inventar el dato, no interpretarlo). Tampoco aporta al negocio de Habi, que no opera en India. Se exploró y se descarta conscientemente, no por omisión.

## 2. Capa RAW — definición y decisiones de implementación

**Definición usada en esta solución:** raw es la copia más fiel posible a la fuente.
No se corrigen fechas, no se convierten monedas, no se deduplica, no se tipa más
allá de lo necesario para que el archivo sea legible. Lo único que se agrega es
metadata de proveniencia (`_source`, `_source_uri`, `_ingested_at`, `_run_id`) para
trazabilidad — esto es metadata operativa, no transformación de negocio.

Decisiones concretas por tipo de fuente:

- **CSV** → se lee con `dtype=str` (todo como texto) para no forzar una interpretación
  de tipos antes de tiempo; ese es trabajo de staging. Se lee en chunks de 5,000 filas
  para demostrar manejo de volumen con criterio, aunque el archivo actual (45.9k filas)
  no lo requiera estrictamente — así el patrón escala si la fuente crece.
- **JSON paginado** → se trata literalmente como una API: se parte de la página 1 y
  se sigue `meta.next` hasta agotar páginas, en vez de asumir que existen 6 archivos.
  Se preserva la estructura anidada (`property.state`, `authority.name`, etc.) porque
  aplanarla ya sería una decisión de staging.
- **XML** → el parseo estructural (recorrer `<country>/<observation>`) es inevitable
  para que el dato sea consultable, pero los valores (`month`, `price_index`) se
  guardan como string, sin castear a fecha/decimal todavía.
- **API remota (NY SODA)** → paginación real vía `$limit`/`$offset`, con reintentos
  (backoff exponencial simple) ante fallas transitorias, e idempotencia: si una corrida
  se interrumpe, la siguiente retoma desde el último `offset` confirmado en el manifest
  en vez de re-descargar todo desde cero.

**Idempotencia general:** cada corrida de ingesta queda registrada en
`data/raw/_manifest.jsonl` (log append-only) con fuente, cantidad de registros,
timestamp y estado. Para las fuentes locales (snapshots completos) esto sirve para
auditoría; para la API remota además sirve para retomar la extracción sin duplicar.

**Nota de entorno:** la extracción contra la API real de NY no se pudo probar en el
entorno donde preparé este repositorio por restricciones de salida de red del sandbox
(allowlist de dominios). El código está implementado y su lógica de paginación se
probó contra la fuente JSON local (mismo patrón de `meta`/paginación). Debe ejecutarse
`python ingesta/extraer.py` (sin `--skip-remote`) desde un entorno con acceso a
internet para la validación end-to-end contra `data.ny.gov`.

## 3. Corrección de criterio: de "ciclo de vida por propiedad" a "margen por segmento"

Al perfilar los 900 IDs "duplicados" de `co_transacciones_habi.csv` esperaba encontrar
el historial de estados de una misma propiedad (publicada→comprada→remodelación→vendida).
No es así: son **filas exactamente duplicadas** (mismo estado, fecha y precio) — cada
propiedad aparece una sola vez, con **un único estado actual**. No hay trazabilidad de
ciclo de vida por unidad en esta fuente.

Esto invalida un análisis de "tiempo de ciclo por propiedad" o "margen por propiedad
individual". El problema de negocio se ajusta a lo que el dato sí permite responder:

**Pregunta de negocio final:** ¿en qué combinación ciudad × tipo de propiedad es mayor
el margen implícito (precio promedio de venta vs. precio promedio de compra, comparado
a nivel de segmento, no de unidad) y qué tan bien convierte el inventario comprado en
venta? → dónde priorizar la próxima ola de adquisiciones.

Supuesto de negocio explícito (no verificado con Habi real, documentado como tal):
- `publicada` = oportunidad de mercado, aún no es inventario de Habi.
- `comprada` / `remodelacion` / `vendida` = pipeline propio de Habi.
- La tasa de conversión se calcula solo sobre el pipeline propio (comprada+remodelación+vendida),
  no sobre `publicada`.

## 4. Otros hallazgos de calidad encontrados durante staging (no visibles en el perfilado inicial)

- **Ciudad sin normalizar**: 11 variantes de texto para 4 ciudades reales
  (`BOGOTA`, `Bogota`, `Bogotá`, `Bogota D.C.` → todas Bogotá; `B/quilla` → Barranquilla;
  `Santiago de Cali` → Cali). Se resolvió con un mapeo explícito, no con una heurística
  genérica (quitar tildes no resolvía abreviaturas ni "Santiago de Cali").
- **`fair_market_value` (USA) con formato de texto**: ~30% de los registros (1,785 de 6,000)
  traen el valor como string con separador de miles (`"288,158"`) en vez de número.
  Se normalizó quitando la coma antes de castear — ningún registro se descartó.
- **Año corrupto en `transaction_date` (USA)**: 1,169 de 6,000 registros con año
  `0024` en vez de `2024` (patrón sistemático: falta el dígito `2` inicial). Se corrigió
  con una regla explícita y documentada como asunción, no como hecho verificado contra
  la fuente original.

Resultado del pipeline: `co_transacciones_habi.csv` pasó de 45,900 a 44,640 filas
limpias (900 duplicados exactos + 360 con precio nulo eliminados, 0 por rangos inválidos).
La tabla de consumo `fact_segmento_co` queda en 16 filas (4 ciudades × 4 tipos), con
margen implícito entre **+5.4%** (Bogotá / Apartaestudio) y **-4.9%** (Cali / Casa).

## 5. Capa de consumo — por qué un modelo relacional plano y no otro paradigma

La prueba no exige un modelo relacional: documento, clave-valor, columnar o grafo
son válidos si se justifican contra el patrón de consumo. Para esta pregunta de
negocio elegí una tabla plana y agregada (`fact_segmento_co`: 16 filas, una por
`ciudad x tipo`, con las métricas ya calculadas como columnas) en vez de, por
ejemplo, un esquema estrella con dimensiones separadas o un store de documentos.
Por qué:

- **Volumen y forma del resultado**: son 16 filas finales. No hay jerarquías ni
  relaciones muchos-a-muchos que un grafo resolviera mejor, ni volumen que
  justifique un store columnar aparte de BigQuery/DuckDB (que ya son columnares).
- **No hay dimensiones que conformar**: un esquema estrella clásico
  (`dim_ciudad`, `dim_tipo` separadas del hecho) tiene sentido cuando varias
  tablas de hechos comparten esas dimensiones. Acá hay un solo hecho -- separar
  las dimensiones sería normalizar sin beneficio real, solo por convención.
- **Patrón de consumo esperado**: SQL directo o un dashboard de BI (Looker
  Studio, ver `arquitectura/DISENO.md`). Ambos leen tablas planas de forma
  nativa; un modelo documento (JSON anidado) obligaría a aplanar en cada
  consulta, agregando trabajo sin agregar expresividad para este caso.
- **Consistencia de stack**: es el mismo paradigma tabular que ya usan
  dbt/BigQuery/DuckDB en el resto del pipeline. Introducir una tecnología
  distinta (Firestore, Neo4j) para un solo artefacto de 16 filas sería
  complejidad operativa sin una pregunta de negocio que la justifique.

Si el caso creciera (más fact tables, dimensiones compartidas entre varios
análisis), un esquema estrella con dimensiones separadas sí empezaría a pagar
su complejidad -- no es que el paradigma relacional sea la respuesta universal,
es que es la respuesta correcta para el tamaño y la forma de este problema
específico.

### 5.1 Por qué solo `stg_co_transacciones` responde la pregunta de negocio elegida

De las 4 fuentes en staging, todas terminan con un modelo gold/consumo (ver
tabla abajo), pero solo una responde la pregunta de negocio elegida
(margen del pipeline propio de Habi). Las demás existen para no dejar
ninguna fuente "coja" en la capa de consumo, no porque la pregunta las
necesite:

| Modelo gold | Fuente(s) | Responde la pregunta de Habi? |
|---|---|---|
| `fact_segmento_co` | CO | Sí -- es la pregunta central |
| `fct_co_macro_mensual` | CO + macro (join por país+mes) | Sí -- profundiza el hallazgo (margen vs. mercado, mes a mes) |
| `fct_usa_transactions_resumen` | USA | No -- otro negocio (subastas de gobierno) |
| `fct_ny_state_surplus_resumen` | NY | No -- ídem |
| `fct_todas_las_fuentes` | CO + USA + NY (unión) | No -- ver abajo |

- **`stg_co_transacciones`** tiene la columna `estado` (publicada/comprada/
  remodelación/vendida) -- es la única fuente con el pipeline propio de Habi.
- **`stg_macro_housing_index`** no tiene modelo gold propio: se une a CO por
  `país + mes` en `fct_co_macro_mensual`, que operacionaliza como tabla la
  comparación margen-de-Habi vs. índice-de-mercado que ya sostiene el
  hallazgo principal del análisis (`analisis/README.md`). Es la única unión
  entre dos fuentes distintas que tiene sentido porque comparten grano
  temporal y país -- no se extendió a USA/NY por la razón siguiente.
- **`stg_usa_transactions`** y **`stg_ny_state_surplus`** sí tienen su
  propio gold (`fct_usa_transactions_resumen`: precio vs. valor de mercado
  tasado, por state x tipo x transacción; `fct_ny_state_surplus_resumen`:
  premium de puja final vs. mínima, por año), pero son subastas/ventas de un
  gobierno, un negocio distinto al de Habi, sin `estado`/ciclo de pipeline
  propio, y sin llave ni grano en común con CO (`ciudad` de Colombia no
  mapea a `state` de EE. UU.).
- **`fct_todas_las_fuentes`** demuestra que SÍ se pueden unir las 3 fuentes
  transaccionales (CO+USA+NY) en una tabla larga (`UNION ALL` con columnas
  genéricas: fuente/país/moneda/fecha/categoría/valor). Pero es
  deliberadamente una demostración técnica, no un reemplazo de
  `fact_segmento_co`: mezcla COP y USD sin convertir (columna `moneda`
  explícita para que sea imposible sumarlos por error), y `categoria` junta
  el `estado` del pipeline de Habi con clasificaciones de subastas de
  gobierno que no son el mismo eje de negocio. Útil para explorar volumen
  global en una sola query; no para ningún análisis de margen.
- `stg_ny_state_surplus.sql` (dbt) no existía hasta ahora -- solo estaba en
  Python. Se agregó con el mismo patrón dual bigquery/duckdb del resto, y
  tolerante a que no haya datos locales (`--skip-remote`): `extraer.py` deja
  el archivo vacío en vez de ausente, y `read_ndjson_objects` sobre un
  archivo vacío da 0 filas sin romper el build -- probado explícitamente
  vaciando y restaurando el archivo real.

## 6. API remota de NY — confirmada funcionando (probada en local, fuera del sandbox)

La extracción contra `data.ny.gov` (NY State Surplus Real Estate Sales) se probó
en la máquina local del candidato y funcionó: 41 registros extraídos en la
primera corrida, y **0 registros nuevos en una segunda corrida** — confirma que
la idempotencia por `offset` funciona correctamente contra la API real, no solo
en la simulación con archivos locales.

**Hallazgo adicional**: el campo `auction_date` de esta fuente real trae el
mismo patrón de año corrupto que ya se había encontrado en `usa_transactions`
(`"0023-12-12T00:00:00.000"` en vez de `"2023-12-12..."`). Al ser un dataset
público real (no sintético), esto sugiere que es un artefacto genuino de
migración de sistemas legacy en la base de datos de NY, no una particularidad
de esta prueba. Se agregó `staging_ny()` reutilizando la misma función de
corrección de año (`_fix_corrupted_year`, ahora generalizada para tolerar el
sufijo de hora ISO), además de normalización de montos (`minimum_bid`,
`final_bid`) que vienen como texto con posible `$` y comas.

## 7. Pendiente
- [x] Ingesta (raw) — incluida API remota real, confirmada funcionando
- [x] Staging (las 4 fuentes: CO, USA, macro, NY)
- [x] Consumo (fact_segmento_co) + contrato de datos validado automáticamente
- [x] Segundo modelo de consumo (`fct_co_macro_mensual`): margen mensual de
      CO vs. índice macro, ver sección 5.1 -- por qué este sí une dos fuentes
      y USA/NY no
- [x] Arquitectura cloud (GCP) — diseñada Y parcialmente implementada de verdad
      contra un proyecto GCP real (`habi-503701`): GCS + BigQuery (external
      tables) + dbt target bigquery + Dagster, ver
      `documentacion/CONTINUAR_EN_LOCAL.md` sección 5.
- [x] Análisis de negocio final
- [x] Dagster (orquestación probada con `materialize()`, incluye job separado
      `pipeline_bigquery_job` contra BigQuery real)
- [x] dbt: las 4 fuentes en staging (CO, USA, macro, NY) + 5 modelos gold
      (`fact_segmento_co`, `fct_co_macro_mensual`, `fct_usa_transactions_resumen`,
      `fct_ny_state_surplus_resumen`, `fct_todas_las_fuentes`), 61 tests
      (19 en error + 42 en warn), probado en verde en duckdb Y en BigQuery,
      incluida degradación correcta con `--skip-remote` (NY vacío)
- [x] Modelo dbt de NY + incorporación a consumo (`fct_ny_state_surplus_resumen`,
      `fct_todas_las_fuentes`) -- ver sección 5.1 por qué no se integra a
      `fact_segmento_co` directamente
- [ ] Opcional: el resto del diseño de `arquitectura/DISENO.md` (Cloud Run Jobs,
      Cloud Build CI/CD, Secret Manager, Looker Studio, Cloud Monitoring) sigue
      siendo diseño, no implementación — solo se implementó el tramo
      GCS→BigQuery→dbt→Dagster
