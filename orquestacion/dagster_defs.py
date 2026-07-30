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
#
# Grupos cloud_landing/cloud_staging/cloud_consumo en vez de un solo "cloud":
# espejo de raw/staging/consumo, para que en la UI de Dagster se vea de
# inmediato que fct_co_macro_mensual (cloud_consumo) es la versión-BigQuery
# de la misma capa que fact_segmento_co (consumo) -- no un grupo aparte sin
# relación aparente. Separados de raw/staging/consumo (no fusionados) para
# que pipeline_completo_job (el schedule diario, gratis) nunca los arrastre.
# ---------------------------------------------------------------------------
@asset(
    group_name="cloud_landing",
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


def _dbt_build_select(seleccion: str) -> str:
    """Corre `dbt build --select <seleccion>` contra BigQuery -- un modelo (o
    fuente) a la vez, en vez de un solo `dbt build` opaco, para que cada
    modelo dbt sea su propio asset con lineage real en la UI de Dagster.

    No se usa dagster-dbt (que daría esto nativo, vía @dbt_assets): su
    versión más reciente (0.29.15) ya sí fija dagster==1.13.15 (coincide con
    este proyecto), pero requiere Python <3.14 -- este venv es 3.14.4.
    Probado: `pip install dagster-dbt` falla al compilar `cffi`. Confirmado
    con `dbt list --select <modelo>` (sin `+`) que el select exacto de un
    modelo ya incluye los tests genéricos Y los singulares que lo referencian
    vía ref() -- no hace falta seleccionar hacia abajo."""
    result = subprocess.run(
        ["dbt", "build", "--select", seleccion, "--profiles-dir", ".", "--target", "bigquery"],
        cwd=str(DBT_DIR), capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"dbt build --select {seleccion} falló:\n{result.stdout}\n{result.stderr}")
    return result.stdout


# (nombre del asset, selección dbt, deps, descripción, grupo) -- un asset por
# modelo dbt para que Dagster dibuje el lineage real (staging -> gold) en vez
# de un solo nodo `dbt_build_bigquery` opaco. Mismo orden que el DAG de dbt.
_DBT_MODELOS_CLOUD = [
    ("dbt_stg_co_transacciones", "stg_co_transacciones", ["landing_gcs_bigquery"],
     "dbt: staging de CO transacciones (BigQuery)", "cloud_staging"),
    ("dbt_stg_usa_transactions", "stg_usa_transactions", ["landing_gcs_bigquery"],
     "dbt: staging de USA transactions (BigQuery)", "cloud_staging"),
    ("dbt_stg_macro_housing_index", "stg_macro_housing_index", ["landing_gcs_bigquery"],
     "dbt: staging del índice macro (BigQuery)", "cloud_staging"),
    ("dbt_stg_ny_state_surplus", "stg_ny_state_surplus", ["landing_gcs_bigquery"],
     "dbt: staging de NY state surplus (BigQuery)", "cloud_staging"),
    ("dbt_fact_segmento_co", "fact_segmento_co", ["dbt_stg_co_transacciones"],
     "dbt: margen y tasa de conversión por segmento CO (gold) -- versión BigQuery de fact_segmento_co", "cloud_consumo"),
    ("dbt_fct_co_macro_mensual", "fct_co_macro_mensual",
     ["dbt_stg_co_transacciones", "dbt_stg_macro_housing_index"],
     "dbt: margen mensual de CO vs. índice macro (gold)", "cloud_consumo"),
    ("dbt_fct_usa_transactions_resumen", "fct_usa_transactions_resumen", ["dbt_stg_usa_transactions"],
     "dbt: resumen USA vs. valor de mercado tasado (gold)", "cloud_consumo"),
    ("dbt_fct_ny_state_surplus_resumen", "fct_ny_state_surplus_resumen", ["dbt_stg_ny_state_surplus"],
     "dbt: resumen anual de subastas NY (gold)", "cloud_consumo"),
    ("dbt_fct_todas_las_fuentes", "fct_todas_las_fuentes",
     ["dbt_stg_co_transacciones", "dbt_stg_usa_transactions", "dbt_stg_ny_state_surplus"],
     "dbt: unión CO+USA+NY, demostrativa (gold)", "cloud_consumo"),
]


def _crear_asset_dbt_bigquery(nombre: str, seleccion: str, deps: list[str], descripcion: str, grupo: str):
    @asset(name=nombre, group_name=grupo, deps=deps, description=descripcion)
    def _asset_dbt() -> MaterializeResult:
        secretos_gcp.asegurar_credenciales_gcp()
        log = _dbt_build_select(seleccion)
        return MaterializeResult(metadata={"log": MetadataValue.md(f"```\n{log[-2000:]}\n```")})
    return _asset_dbt


dbt_assets_bigquery = [
    _crear_asset_dbt_bigquery(nombre, seleccion, deps, descripcion, grupo)
    for nombre, seleccion, deps, descripcion, grupo in _DBT_MODELOS_CLOUD
]


# ---------------------------------------------------------------------------
# Schedule — refresco diario, según la cadencia definida en arquitectura/DISENO.md
# (batch diario: aceptable para el caso de uso, no hay necesidad de streaming).
# ---------------------------------------------------------------------------
# Solo grupos locales (gratis, sin dependencias externas) -- los grupos
# cloud_* se dejan fuera del schedule automático a propósito, ver nota arriba.
pipeline_completo_job = define_asset_job(
    name="pipeline_completo_job",
    selection=AssetSelection.groups("raw", "staging", "consumo"),
)

# Job separado, sin schedule: se dispara a mano desde la UI cuando se quiera
# demostrar el flujo real contra BigQuery.
pipeline_bigquery_job = define_asset_job(
    name="pipeline_bigquery_job",
    selection=AssetSelection.groups("cloud_landing", "cloud_staging", "cloud_consumo"),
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
        landing_gcs_bigquery, *dbt_assets_bigquery,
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
