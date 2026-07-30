"""
Definiciones de Dagster para el pipeline de Habi.

Diseño: en vez de reescribir la lógica de ingesta/transformación en Dagster,
los assets ENVUELVEN las funciones ya construidas y probadas en
ingesta/extraer.py, transformacion/python_alternativa/staging.py y consumo.py.
Esto evita duplicar lógica de negocio en dos lugares (Python "plano" y Dagster)
y deja Dagster como capa de orquestación/observabilidad, que es su rol real.

Correr localmente:
    pip install dagster dagster-webserver
    dagster dev -f orquestacion/dagster_defs.py
    # abre http://localhost:3000 y materializa los assets desde la UI

Correr sin UI (para CI o para probar rápido):
    python orquestacion/dagster_defs.py
"""
from __future__ import annotations
import subprocess
import sys
from pathlib import Path

# permite importar los módulos de ingesta/transformación existentes
ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = ROOT / "transformacion" / "dbt_opcional"
sys.path.insert(0, str(ROOT / "ingesta"))
sys.path.insert(0, str(ROOT / "transformacion" / "python_alternativa"))

from dagster import (
    asset, AssetExecutionContext, AssetSelection, Definitions, MaterializeResult, MetadataValue,
    define_asset_job, ScheduleDefinition,
)

import extraer as ingesta_mod
import staging as staging_mod
import consumo as consumo_mod
import validar_contrato as contrato_mod
import subir_a_gcp as subir_gcp_mod
import secretos_gcp


# ---------------------------------------------------------------------------
# Capa RAW
# ---------------------------------------------------------------------------
@asset(group_name="raw", description="Transacciones de Habi Colombia (CSV local)")
def raw_co_transacciones() -> MaterializeResult:
    n = ingesta_mod.desde_csv_local(ingesta_mod.FUENTES_DIR / "co_transacciones_habi.csv", "co_transacciones_habi")
    return MaterializeResult(metadata={"filas": n})


@asset(group_name="raw", description="Transacciones USA, API paginada (meta.next)")
def raw_usa_transactions() -> MaterializeResult:
    n = ingesta_mod.desde_json_paginado(ingesta_mod.FUENTES_DIR / "usa_transactions_page_01.json", "usa_transactions")
    return MaterializeResult(metadata={"registros": n})


@asset(group_name="raw", description="Índice macro de precios de vivienda (XML)")
def raw_macro_housing_index() -> MaterializeResult:
    n = ingesta_mod.desde_xml(ingesta_mod.FUENTES_DIR / "macro_housing_index.xml", "macro_housing_index")
    return MaterializeResult(metadata={"filas": n})


@asset(group_name="raw", description="NY State Surplus Real Estate Sales — API remota real (SODA)")
def raw_ny_state_surplus() -> MaterializeResult:
    n = ingesta_mod.desde_api_remota()
    return MaterializeResult(metadata={"registros": n})


# ---------------------------------------------------------------------------
# Capa STAGING
# ---------------------------------------------------------------------------
@asset(group_name="staging", deps=[raw_co_transacciones])
def staging_co_transacciones() -> MaterializeResult:
    df = staging_mod.staging_co()
    return MaterializeResult(metadata={"filas": len(df)})


@asset(group_name="staging", deps=[raw_usa_transactions])
def staging_usa_transactions() -> MaterializeResult:
    df = staging_mod.staging_usa()
    return MaterializeResult(metadata={"filas": len(df)})


@asset(group_name="staging", deps=[raw_macro_housing_index])
def staging_macro_housing_index() -> MaterializeResult:
    df = staging_mod.staging_macro()
    return MaterializeResult(metadata={"filas": len(df)})


@asset(group_name="staging", deps=[raw_ny_state_surplus])
def staging_ny_state_surplus() -> MaterializeResult:
    df = staging_mod.staging_ny()
    return MaterializeResult(metadata={"filas": len(df)})


# ---------------------------------------------------------------------------
# Capa CONSUMO + contrato
# ---------------------------------------------------------------------------
@asset(group_name="consumo", deps=[staging_co_transacciones])
def fact_segmento_co() -> MaterializeResult:
    df = consumo_mod.build_fact_segmento_co()
    return MaterializeResult(metadata={
        "filas": len(df),
        "margen_promedio_pct": MetadataValue.float(round(float(df["margen_implicito_pct"].mean()), 3)),
        "preview": MetadataValue.md(df.head(5).to_markdown(index=False)),
    })


@asset(group_name="consumo", deps=[fact_segmento_co])
def contrato_validado() -> MaterializeResult:
    contrato_mod.validar()
    return MaterializeResult(metadata={"status": "ok"})


# ---------------------------------------------------------------------------
# Capa CLOUD — implementación real (no solo diseño) de arquitectura/DISENO.md:
# sube raw a GCS + crea external tables en BigQuery, y corre los modelos dbt
# de staging/consumo apuntando a BigQuery en vez de DuckDB local. Requiere
# GOOGLE_APPLICATION_CREDENTIALS apuntando a la key de la service account
# (ver documentacion/CONTINUAR_EN_LOCAL.md). Deliberadamente NO está en el
# schedule diario ni en el materialize() del __main__: a diferencia del resto
# del pipeline (gratis, local), esto sí toca un proyecto GCP real y cuesta
# dinero (aunque marginal) -- se dispara a mano desde la UI cuando se quiera
# demostrar, no en cada corrida automática.
# ---------------------------------------------------------------------------
@asset(
    group_name="cloud",
    deps=[raw_co_transacciones, raw_usa_transactions, raw_macro_housing_index, raw_ny_state_surplus],
    description="Sube data/raw/ a GCS (particionado por fecha) y crea las external tables en BigQuery.raw",
)
def landing_gcs_bigquery() -> MaterializeResult:
    secretos_gcp.asegurar_credenciales_gcp()
    subidos = subir_gcp_mod.subir_todo(incluir_ny=True)
    return MaterializeResult(metadata={
        "fuentes_subidas": len(subidos),
        "uris": MetadataValue.md("\n".join(f"- `{uri}`" for uri in subidos.values())),
    })


@asset(
    group_name="cloud",
    deps=[landing_gcs_bigquery],
    description="dbt build --target bigquery: staging + consumo, materializado en BigQuery real",
)
def dbt_build_bigquery() -> MaterializeResult:
    secretos_gcp.asegurar_credenciales_gcp()
    result = subprocess.run(
        ["dbt", "build", "--profiles-dir", ".", "--target", "bigquery"],
        cwd=str(DBT_DIR), capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"dbt build --target bigquery falló:\n{result.stdout}\n{result.stderr}")
    return MaterializeResult(metadata={"log": MetadataValue.md(f"```\n{result.stdout[-3000:]}\n```")})


# ---------------------------------------------------------------------------
# Schedule — refresco diario, según la cadencia definida en arquitectura/DISENO.md
# (batch diario: aceptable para el caso de uso, no hay necesidad de streaming).
# ---------------------------------------------------------------------------
# Solo grupos locales (gratis, sin dependencias externas) -- el grupo "cloud"
# se deja fuera del schedule automático a propósito, ver nota arriba.
pipeline_completo_job = define_asset_job(
    name="pipeline_completo_job",
    selection=AssetSelection.groups("raw", "staging", "consumo"),
)

# Job separado, sin schedule: se dispara a mano desde la UI cuando se quiera
# demostrar el flujo real contra BigQuery.
pipeline_bigquery_job = define_asset_job(
    name="pipeline_bigquery_job",
    selection=AssetSelection.groups("cloud"),
)

schedule_diario = ScheduleDefinition(
    job=pipeline_completo_job,
    cron_schedule="0 6 * * *",  # 6am todos los días
    description="Refresca raw -> staging -> consumo -> contrato una vez al día.",
)


defs = Definitions(
    assets=[
        raw_co_transacciones, raw_usa_transactions, raw_macro_housing_index, raw_ny_state_surplus,
        staging_co_transacciones, staging_usa_transactions, staging_macro_housing_index, staging_ny_state_surplus,
        fact_segmento_co, contrato_validado,
        landing_gcs_bigquery, dbt_build_bigquery,
    ],
    jobs=[pipeline_completo_job, pipeline_bigquery_job],
    schedules=[schedule_diario],
)


if __name__ == "__main__":
    from dagster import materialize
    result = materialize(
        [raw_co_transacciones, raw_usa_transactions, raw_macro_housing_index, raw_ny_state_surplus,
         staging_co_transacciones, staging_usa_transactions, staging_macro_housing_index, staging_ny_state_surplus,
         fact_segmento_co, contrato_validado],
    )
    print("Dagster materialize exitoso:", result.success)
