"""
RAW local -> GCS -> BigQuery (external tables).

Implementación real (no solo diseño) del tramo "Landing" de
arquitectura/DISENO.md: los archivos que ya produjo `ingesta/extraer.py` en
`data/raw/` se suben a GCS particionados por fuente y fecha de extracción
(estilo Hive: `fecha_extraccion=YYYY-MM-DD/`), y sobre cada carpeta se crea (o
reemplaza) una external table en BigQuery -- BigQuery lee directo desde GCS,
sin copiar el dato dos veces. Esto reemplaza el paso que en producción harían
los Cloud Run Jobs de ingesta.

Requiere:
    - GOOGLE_APPLICATION_CREDENTIALS apuntando a la key de la service account
      (con roles BigQuery Data Editor, BigQuery Job User, Storage Object Admin).
    - pip install google-cloud-bigquery google-cloud-storage

Ejecución:
    python ingesta/subir_a_gcp.py                  # sube las 3 fuentes con modelo dbt (CO, USA, macro)
    python ingesta/subir_a_gcp.py --incluir-ny      # además sube NY (raw únicamente, sin modelo dbt todavía)
"""
from __future__ import annotations
import argparse
import sys
from datetime import date, timezone, datetime
from pathlib import Path

from google.cloud import bigquery, storage

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "orquestacion"))
import secretos_gcp

PROJECT = "habi-503701"
BUCKET = "habi-raw-503701"
DATASET_RAW = "raw"
RAW_DIR = Path("data/raw")

# Esquemas explícitos para las fuentes JSON: BigQuery, si se le deja autodetectar
# el esquema de un NEWLINE_DELIMITED_JSON, infiere tipos (DATE, INTEGER) a partir
# de una muestra de filas -- y con eso "corrige" el año corrupto de transaction_date
# de forma incorrecta (mismo problema que read_json_auto de DuckDB, ver
# transformacion/dbt_opcional/models/staging/stg_usa_transactions.sql), y puede
# fallar o perder datos en fair_market_value por su mezcla de tipos (número vs
# string con comas). Se fuerza todo a STRING en raw -- exactamente el mismo
# principio que ya aplica ingesta/extraer.py para CSV/JSON locales (raw = fiel a
# la fuente, sin interpretar tipos). La corrección de tipos queda para staging.
_SCHEMA_USA = [
    bigquery.SchemaField("transaction_id", "STRING"),
    bigquery.SchemaField("authority", "RECORD", fields=[bigquery.SchemaField("name", "STRING")]),
    bigquery.SchemaField("property", "RECORD", fields=[
        bigquery.SchemaField("state", "STRING"),
        bigquery.SchemaField("type", "STRING"),
        bigquery.SchemaField("fair_market_value", "STRING"),
    ]),
    bigquery.SchemaField("transaction_type", "STRING"),
    bigquery.SchemaField("transaction_date", "STRING"),
    bigquery.SchemaField("lease_rate", "STRING"),
    bigquery.SchemaField("sale_price", "STRING"),
    bigquery.SchemaField("_source", "STRING"),
    bigquery.SchemaField("_source_uri", "STRING"),
    bigquery.SchemaField("_ingested_at", "STRING"),
    bigquery.SchemaField("_run_id", "STRING"),
]
_SCHEMA_NY = [
    bigquery.SchemaField("property", "STRING"),
    bigquery.SchemaField("auction_date", "STRING"),
    bigquery.SchemaField("minimum_bid", "STRING"),
    bigquery.SchemaField("final_bid", "STRING"),
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("_source", "STRING"),
    bigquery.SchemaField("_source_uri", "STRING"),
    bigquery.SchemaField("_ingested_at", "STRING"),
]

# fuente -> (archivo local, formato, esquema explícito o None para autodetect)
# Los PARQUET no necesitan esquema explícito: ya vienen 100% string desde
# ingesta/extraer.py (dtype=str), así que el autodetect solo lee ese tipo tal cual.
FUENTES = {
    "co_transacciones_habi": ("co_transacciones_habi/co_transacciones_habi.parquet", "PARQUET", None),
    "usa_transactions": ("usa_transactions/usa_transactions.jsonl", "NEWLINE_DELIMITED_JSON", _SCHEMA_USA),
    "macro_housing_index": ("macro_housing_index/macro_housing_index.parquet", "PARQUET", None),
}
FUENTE_NY = {"ny_state_surplus": ("ny_state_surplus/ny_state_surplus.jsonl", "NEWLINE_DELIMITED_JSON", _SCHEMA_NY)}


def subir_archivo(gcs: storage.Client, local_path: Path, fuente: str, fecha: date) -> str:
    """Sube un archivo a gs://BUCKET/raw/<fuente>/fecha_extraccion=YYYY-MM-DD/<archivo>."""
    blob_path = f"raw/{fuente}/fecha_extraccion={fecha.isoformat()}/{local_path.name}"
    bucket = gcs.bucket(BUCKET)
    blob = bucket.blob(blob_path)
    blob.upload_from_filename(str(local_path))
    uri = f"gs://{BUCKET}/{blob_path}"
    print(f"[gcs]   {fuente}: {local_path} -> {uri}")
    return uri


def crear_external_table(bq: bigquery.Client, fuente: str, formato: str, esquema) -> None:
    """Crea (o reemplaza) la external table en BigQuery con particionamiento Hive
    automático sobre fecha_extraccion -- así una segunda subida en otra fecha
    queda disponible sin volver a tocar el DDL."""
    dataset_ref = bigquery.DatasetReference(PROJECT, DATASET_RAW)
    table_ref = dataset_ref.table(fuente)

    source_uri_prefix = f"gs://{BUCKET}/raw/{fuente}/"
    external_config = bigquery.ExternalConfig(formato)
    external_config.source_uris = [f"{source_uri_prefix}*"]
    hive_opts = bigquery.HivePartitioningOptions()
    hive_opts.mode = "AUTO"
    hive_opts.source_uri_prefix = source_uri_prefix
    external_config.hive_partitioning = hive_opts
    if esquema is not None:
        external_config.schema = esquema
    else:
        external_config.autodetect = True

    table = bigquery.Table(table_ref)
    table.external_data_configuration = external_config
    bq.delete_table(table_ref, not_found_ok=True)
    bq.create_table(table)
    print(f"[bq]    external table creada: {PROJECT}.{DATASET_RAW}.{fuente}")


def subir_todo(incluir_ny: bool = False) -> dict[str, str]:
    """Sube a GCS y crea/reemplaza las external tables de BigQuery para cada
    fuente. Función reusable -- la usan tanto el CLI (`main`) como el asset de
    Dagster `landing_gcs_bigquery` (orquestacion/dagster_defs.py), que la
    envuelve en vez de duplicar esta lógica o volver a llamar al script por
    subprocess. Retorna {fuente: gs://uri} de lo subido."""
    fuentes = dict(FUENTES)
    if incluir_ny:
        fuentes.update(FUENTE_NY)

    gcs = storage.Client(project=PROJECT)
    bq = bigquery.Client(project=PROJECT)
    fecha = datetime.now(timezone.utc).date()

    subidos = {}
    for fuente, (rel_path, formato, esquema) in fuentes.items():
        local_path = RAW_DIR / rel_path
        if not local_path.exists():
            print(f"[error] {fuente}: no existe {local_path} -- corre antes 'python ingesta/extraer.py'")
            continue
        uri = subir_archivo(gcs, local_path, fuente, fecha)
        crear_external_table(bq, fuente, formato, esquema)
        subidos[fuente] = uri

    print(f"\nListo. Dataset de destino: {PROJECT}.{DATASET_RAW}")
    return subidos


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--incluir-ny", action="store_true",
                         help="también sube ny_state_surplus (raw únicamente, sin modelo dbt aún)")
    args = parser.parse_args()
    secretos_gcp.asegurar_credenciales_gcp()
    subir_todo(incluir_ny=args.incluir_ny)


if __name__ == "__main__":
    main()
