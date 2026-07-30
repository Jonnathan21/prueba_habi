# Diseño de arquitectura en la nube — GCP

Diseño (obligatorio). El tramo GCS → BigQuery (external tables) → dbt →
Dagster de este diagrama **sí se implementó y se corrió de verdad** contra un
proyecto GCP real (`habi-503701`) — ver
`documentacion/CONTINUAR_EN_LOCAL.md` sección 5 para el detalle y cómo
reproducirlo. Lo que sigue siendo diseño, no implementado: Cloud Run Jobs
(la ingesta real corre en local, no en un job serverless), Cloud Build CI/CD,
Secret Manager, Looker Studio, Cloud Monitoring, y Terraform (sección 5 de
este documento).

## 1. Diagrama — flujo de extremo a extremo

```mermaid
flowchart LR
    subgraph Fuentes
        CSV[CSV local<br/>co_transacciones]
        JSON[API paginada<br/>usa_transactions]
        XML[XML macro]
        NY[API remota<br/>NY SODA data.ny.gov]
    end

    subgraph Ingesta
        CRJ[Cloud Run Jobs<br/>1 job por fuente]
    end

    subgraph Landing
        GCS_RAW[(GCS<br/>gs://habi-raw/&lt;fuente&gt;/&lt;fecha&gt;/)]
    end

    subgraph Transformación
        BQ_STG[(BigQuery<br/>dataset staging)]
        DBT[dbt build<br/>staging + consumo]
        BQ_CONS[(BigQuery<br/>dataset consumo)]
    end

    subgraph Orquestación
        DAGSTER[Dagster<br/>Cloud Run / GKE]
    end

    subgraph Consumo
        LOOKER[Looker Studio<br/>dashboard]
        CONTRATO[Validación de<br/>contrato de datos]
    end

    subgraph Operación
        CB[Cloud Build<br/>CI/CD]
        CM[Cloud Monitoring<br/>+ Logging]
        SM[Secret Manager]
    end

    CSV & JSON & XML & NY --> CRJ --> GCS_RAW
    GCS_RAW -->|external tables| BQ_STG --> DBT --> BQ_CONS
    BQ_CONS --> CONTRATO --> LOOKER
    DAGSTER -.orquesta.-> CRJ
    DAGSTER -.orquesta.-> DBT
    DAGSTER -.orquesta.-> CONTRATO
    CB -.deploy.-> CRJ
    CB -.deploy.-> DAGSTER
    CRJ -.credenciales.-> SM
    CRJ & DBT & CONTRATO -.logs/métricas.-> CM
    CM -.alertas.-> SLACK[Slack / email]
```

**Flujo en palabras:** Dagster dispara los Cloud Run Jobs de ingesta según el
schedule de cada fuente → cada job escribe en GCS (`raw`) con particionamiento
por fuente y fecha de extracción → BigQuery lee ese `raw` vía external tables →
dbt materializa `staging` y `consumo` dentro de BigQuery → un job de validación
de contrato corre después del build de dbt y bloquea la promoción si falla →
Looker Studio consume directo la capa de consumo en BigQuery. Todo se despliega
vía Cloud Build al hacer push a `main`, y todo emite logs/métricas a Cloud
Monitoring con alertas a Slack.

## 2. Servicios y herramientas — con justificación

| Etapa | Servicio elegido | Alternativa descartada | Por qué |
|---|---|---|---|
| Almacenamiento raw | **GCS** (Cloud Storage) | Cargar directo a BigQuery | GCS desacopla landing de cómputo: preserva los bytes originales para poder reprocesar si cambia una regla de staging, sin depender de que BigQuery aún tenga el dato. Es el patrón estándar de landing zone. |
| Ingesta / extracción | **Cloud Run Jobs** (contenedor, batch a demanda) | Cloud Functions | Cloud Functions tiene límites de timeout más ajustados y complica manejar dependencias pesadas (lxml, pyarrow) en un runtime administrado. Cloud Run Jobs corre el mismo contenedor Docker que uso en local (paridad dev/prod), sin límite de tiempo problemático, y solo cobra por la duración real del job. |
| Ingesta / extracción | (mismo) | Dataflow | Dataflow es para paralelismo masivo o streaming. Con decenas de miles de filas por fuente, es sobre-ingeniería: agrega complejidad (pipelines Beam) sin beneficio real a este volumen. |
| Procesamiento / transformación | **dbt sobre BigQuery** | Dataflow / Spark (Databricks) | El volumen actual (~45k-6k filas por fuente) no justifica un motor distribuido. dbt da SQL declarativo, tests nativos (`not_null`, `unique`, `accepted_values`), y versionado de modelos — exactamente lo que ya se construyó en `transformacion/python_alternativa/` pero con lineage y tests de fábrica. Si el volumen crece a millones de filas (p. ej. el dataset de Kaggle de 2.2M), esta decisión se revisita: ahí Dataflow o Databricks sí se justifican. |
| Orquestación | **Dagster** (Cloud Run o GKE) | Cloud Composer (Airflow administrado) | Composer es la opción "por defecto" en GCP, pero Dagster modela activos de datos (asset-based), no solo tareas — encaja mejor con el patrón raw→staging→consumo de esta prueba, da lineage entre capas out-of-the-box, y es la herramienta que ya opero en producción, lo que reduce el riesgo operativo real de esta elección. Composer queda como alternativa válida si el equipo de Habi ya estandarizó en Airflow. |
| Almacén de consumo | **BigQuery** | Redshift / Postgres | Serverless, escala automáticamente, se integra nativo con dbt y Looker/Looker Studio, y el pricing on-demand es marginal a este volumen. No hay necesidad de gestionar clústeres. |
| Exposición | **Looker Studio** | Looker (full) | Looker Studio es gratis y conecta directo a BigQuery — suficiente para un dashboard de un solo caso de negocio. Looker (la plataforma completa, con modelo semántico LookML) se justificaría si Habi necesita gobernanza de métricas compartidas entre varios equipos/dashboards, no para este entregable puntual. |
| Observabilidad / alertas | **Cloud Monitoring + Cloud Logging** + alertas de Dagster | — | Nativo de GCP, sin costo adicional relevante a este volumen, y se integra directo con Cloud Run y BigQuery (jobs fallidos, costos de queries, latencia). |
| Secretos | **Secret Manager** | Variables de entorno en el job | Las credenciales de la API de NY (SODA app token) y futuras (Kaggle API key) no deben vivir en el código ni en variables planas del contenedor. |
| CI/CD | **Cloud Build** | GitHub Actions | Cloud Build está integrado nativamente con el resto del proyecto GCP (permisos IAM, sin credenciales cruzadas a un proveedor externo). GitHub Actions es una alternativa igual de válida si el repo ya vive ahí con esa convención de equipo. |

## 3. Actualización de datos y procesos

**Datos — batch, no streaming.** Los datos de transacciones inmobiliarias no
cambian minuto a minuto; un refresco diario (o incluso semanal, según qué tan
seguido Habi actualiza su inventario interno) es más que suficiente y evita el
costo/complejidad de streaming (Pub/Sub + Dataflow) que no aporta valor aquí.

- **Incrementalidad**: cada Cloud Run Job de ingesta escribe con partición
  `fecha_extraccion=YYYY-MM-DD` en GCS. Para la fuente CO (snapshot completo
  cada vez) se recarga completo por partición. Para la API de NY, se mantiene
  el patrón de idempotencia por `offset` ya implementado en
  `ingesta/extraer.py` (manifest), migrado en producción a una tabla de estado
  pequeña en BigQuery en vez de un archivo JSONL local.
- **Reprocesos**: como raw preserva los bytes originales particionados por
  fecha, reprocesar staging/consumo para una fecha específica es re-correr
  `dbt build` apuntando a esa partición — no requiere volver a golpear la
  fuente.

**Procesos — ciclo de vida:**
- **Versionado**: código en Git; modelos dbt versionados junto con el código;
  contrato de datos versionado por separado (`contratos/contrato_ejemplo.yml`,
  ya con política de versionado semver documentada).
- **CI/CD**: Cloud Build en cada push a `main` corre `pytest` + `dbt test`,
  construye la imagen Docker de los Cloud Run Jobs, y si todo pasa, despliega.
  Si `dbt test` o la validación de contrato fallan, el deploy se detiene —
  el pipeline nunca promueve datos que rompen el contrato a producción.
- **Despliegue**: Cloud Run Jobs se actualizan por revisión (rollback trivial
  a la revisión anterior si algo falla). Dagster se redeploya como una nueva
  imagen de contenedor con las definiciones de jobs actualizadas.
- **Observabilidad y alertas**: fallas de ingesta, fallas de `dbt test`, o
  incumplimiento del contrato disparan una alerta de Cloud Monitoring hacia
  Slack. Los runs de Dagster quedan visibles en su UI con logs por asset.

## 4. Trade-offs

| Dimensión | Evaluación |
|---|---|
| **Costo** | Bajo con el volumen actual: Cloud Run Jobs cobra por segundos de ejecución, BigQuery on-demand cobra por bytes escaneados (marginal en decenas de miles de filas), GCS es centavos por GB. El costo dominante en producción real sería Looker (si se pasa de Looker Studio) y el tiempo de mantenimiento del equipo, no el cómputo. |
| **Latencia** | Aceptable para el caso de uso: batch diario significa que el dashboard puede tener hasta 24h de desfase. Si Habi necesita ver el impacto de una compra el mismo día, este diseño no lo resuelve — requeriría acercarse a micro-batch (cada pocas horas) o streaming, con el costo adicional que eso implica. |
| **Mantenibilidad** | Alta: mismo contenedor Docker en local y en Cloud Run (paridad dev/prod), dbt da tests y documentación de los modelos "gratis", y el contrato de datos versionado evita que un cambio de esquema rompa el consumo aguas abajo sin aviso. Punto débil: esta prueba no incluye Terraform, así que la infraestructura no está como código — sería el siguiente paso natural. |
| **Escalabilidad** | Buena hasta varios millones de filas sin cambiar de arquitectura (BigQuery y GCS escalan solos). Si se integra el dataset de Kaggle (~2.2M filas) u otras fuentes de alto volumen, el punto a revisar primero es el paso de extracción (Cloud Run Job con paralelismo/chunking) y evaluar si dbt+BigQuery sigue siendo suficiente o si conviene introducir Dataflow para la etapa de staging. |

## 5. Qué implementaría primero si esto pasara a producción real
1. Terraform para GCS + BigQuery + Cloud Run Jobs (IaC, no clicks manuales).
2. Migrar el manifest JSONL local a una tabla de estado en BigQuery.
3. Definir el schedule real de Dagster según la cadencia real de actualización
   del sistema origen de Habi (esto no está en el alcance de esta prueba, es
   una pregunta para el equipo de negocio).
