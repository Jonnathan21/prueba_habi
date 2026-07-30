"""
Ingesta -> zona RAW.

Definición de RAW en esta solución (ver documentacion/CASO.md para el detalle completo):
    Copia lo más fiel posible a la fuente. Sin normalización de negocio (no se convierten
    monedas, no se corrigen fechas, no se deduplicá). Único agregado: metadata de
    proveniencia (_source, _source_uri, _ingested_at, _run_id) para trazabilidad.
    Tipos se guardan como string cuando la fuente es texto (CSV) para no perder
    información ni forzar una interpretación todavía -- eso es responsabilidad de staging.

Fuentes que esta prueba usa (justificación completa en documentacion/CASO.md):
    - co_transacciones_habi.csv   (CSV local)              -> incluida
    - usa_transactions_page_*.json (JSON paginado, "API")  -> incluida
    - macro_housing_index.xml     (XML)                    -> incluida
    - NY State Surplus Real Estate Sales (data.ny.gov)      -> API remota real (SODA)
    india_metro_housing.csv se EXCLUYE deliberadamente (no trae fecha, no aporta al
    negocio de Habi en CO). Ver justificación en documentacion/CASO.md.

Ejecución:
    python ingesta/extraer.py                 # corre todas las fuentes elegidas
    python ingesta/extraer.py --skip-remote    # omite la llamada a la API de NY
                                                # (útil si el entorno no tiene salida a internet)
"""
from __future__ import annotations
import argparse
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pandas as pd
import requests
from lxml import etree

from utils import RAW_DIR, ensure_dirs, log_manifest, provenance_fields, already_ingested

FUENTES_DIR = Path("fuentes")
CHUNK_SIZE = 5000  # filas por chunk al leer CSVs grandes (criterio de volumen)

NY_API_BASE = "https://data.ny.gov/resource/yv49-emnc.json"  # NY State Surplus Real Estate Sales
NY_PAGE_LIMIT = 1000


# ---------------------------------------------------------------------------
# 1. CSV local
# ---------------------------------------------------------------------------
def desde_csv_local(path: Path, source_name: str) -> int:
    """Lee un CSV en chunks (maneja volumen sin cargar todo a memoria de una vez),
    preserva los valores como string (raw = sin tipar todavía) y agrega metadata
    de proveniencia. Escribe un único parquet consolidado en data/raw/<source_name>/."""
    dest_dir = RAW_DIR / source_name
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_file = dest_dir / f"{source_name}.parquet"

    prov = provenance_fields(source_name, str(path))
    total = 0
    chunks_out = []
    for chunk in pd.read_csv(path, dtype=str, chunksize=CHUNK_SIZE):
        for k, v in prov.items():
            chunk[k] = v
        chunks_out.append(chunk)
        total += len(chunk)

    df = pd.concat(chunks_out, ignore_index=True)
    df.to_parquet(dest_file, index=False)
    log_manifest(source_name, str(path), total)
    print(f"[csv]   {source_name}: {total} filas -> {dest_file}")
    return total


# ---------------------------------------------------------------------------
# 2. JSON paginado (tratado como respuesta de API: se recorre meta.next)
# ---------------------------------------------------------------------------
def desde_json_paginado(first_page_path: Path, source_name: str) -> int:
    """Simula el consumo de una API paginada: parte de la página 1 y sigue
    meta.next hasta agotar las páginas. Idempotencia: cada página se registra en
    el manifest; si una corrida se interrumpe, se puede ver hasta qué página llegó.
    Preserva la estructura anidada del JSON (raw = sin flatten, eso es de staging)."""
    dest_dir = RAW_DIR / source_name
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_file = dest_dir / f"{source_name}.jsonl"

    current = first_page_path
    seen_pages = set()
    total = 0
    with open(dest_file, "w", encoding="utf-8") as out:
        while current is not None:
            if current.name in seen_pages:
                break  # evita loops si meta.next estuviera mal formado
            seen_pages.add(current.name)

            page = json.loads(current.read_text(encoding="utf-8"))
            prov = provenance_fields(source_name, str(current))
            for record in page["data"]:
                record = {**record, **prov}
                out.write(json.dumps(record, ensure_ascii=False) + "\n")
                total += 1

            log_manifest(
                source_name, str(current), len(page["data"]),
                extra={"page": page["meta"]["page"], "total_pages": page["meta"]["total_pages"]},
            )

            next_name = page["meta"].get("next")
            current = (current.parent / next_name) if next_name else None

    print(f"[json]  {source_name}: {total} registros ({len(seen_pages)} páginas) -> {dest_file}")
    return total


# ---------------------------------------------------------------------------
# 3. XML
# ---------------------------------------------------------------------------
def desde_xml(path: Path, source_name: str) -> int:
    """Parsea el XML de índices macro. El parseo estructural (recorrer <country>/
    <observation>) es inevitable para volverlo consultable, pero NO se tipa ni
    renombra semánticamente -- eso queda para staging."""
    dest_dir = RAW_DIR / source_name
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_file = dest_dir / f"{source_name}.parquet"

    tree = etree.parse(str(path))
    prov = provenance_fields(source_name, str(path))
    rows = []
    for country_node in tree.findall(".//country"):
        country = country_node.get("name")
        for obs in country_node.findall("observation"):
            row = {
                "country": country,
                "month": obs.findtext("month"),
                "price_index": obs.findtext("price_index"),
                **prov,
            }
            rows.append(row)

    df = pd.DataFrame(rows)
    df.to_parquet(dest_file, index=False)
    log_manifest(source_name, str(path), len(df))
    print(f"[xml]   {source_name}: {len(df)} filas -> {dest_file}")
    return len(df)


# ---------------------------------------------------------------------------
# 4. API remota real (NY Open Data / SODA)
# ---------------------------------------------------------------------------
def desde_api_remota(source_name: str = "ny_state_surplus", max_retries: int = 3) -> int:
    """Consume la API pública SODA de NY (data.ny.gov) con paginación real
    ($limit/$offset) e idempotencia: retoma desde el offset donde se quedó la
    última corrida exitosa (según el manifest), en vez de re-descargar todo.
    Reintentos con backoff simple ante fallas transitorias de red."""
    dest_dir = RAW_DIR / source_name
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_file = dest_dir / f"{source_name}.jsonl"

    last = already_ingested(source_name)
    offset = last.get("next_offset", 0) if last else 0
    mode = "a" if offset > 0 else "w"

    prov_base = {"_source": source_name, "_source_uri": NY_API_BASE}
    total = 0
    with open(dest_file, mode, encoding="utf-8") as out:
        while True:
            params = {"$limit": NY_PAGE_LIMIT, "$offset": offset}
            for attempt in range(1, max_retries + 1):
                try:
                    resp = requests.get(NY_API_BASE, params=params, timeout=30)
                    resp.raise_for_status()
                    break
                except requests.RequestException as e:
                    if attempt == max_retries:
                        log_manifest(source_name, NY_API_BASE, total, status="error",
                                     extra={"error": str(e), "next_offset": offset})
                        print(f"[api]   {source_name}: FALLÓ tras {max_retries} intentos ({e}). "
                              f"Ver documentacion/CASO.md para el plan de contingencia.")
                        return total
                    time.sleep(2 ** attempt)

            page = resp.json()
            if not page:
                break
            for record in page:
                out.write(json.dumps({**record, **prov_base, "_ingested_at": provenance_fields(source_name, NY_API_BASE)["_ingested_at"]}, ensure_ascii=False) + "\n")
                total += 1
            offset += len(page)
            if len(page) < NY_PAGE_LIMIT:
                break  # última página

    log_manifest(source_name, NY_API_BASE, total, extra={"next_offset": offset})
    print(f"[api]   {source_name}: {total} registros -> {dest_file}")
    return total


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-remote", action="store_true",
                         help="omite la llamada a la API de NY (útil sin salida a internet)")
    parser.add_argument("--max-workers", type=int, default=3,
                         help="hilos para las fuentes locales independientes (default: 3, una por fuente)")
    args = parser.parse_args()

    ensure_dirs()

    # Las 3 fuentes locales son independientes entre sí (no comparten estado ni
    # dependen una de otra) y cada una es I/O-bound (lectura de disco) -> se
    # paralelizan con threads sin problema (el GIL no es un cuello de botella
    # para I/O). El manifest usa un lock (ver utils.py) porque sí es un recurso
    # compartido entre los hilos.
    tareas_locales = {
        "co_transacciones_habi": lambda: desde_csv_local(FUENTES_DIR / "co_transacciones_habi.csv", "co_transacciones_habi"),
        "usa_transactions": lambda: desde_json_paginado(FUENTES_DIR / "usa_transactions_page_01.json", "usa_transactions"),
        "macro_housing_index": lambda: desde_xml(FUENTES_DIR / "macro_housing_index.xml", "macro_housing_index"),
    }
    with ThreadPoolExecutor(max_workers=args.max_workers) as pool:
        futuros = {pool.submit(fn): nombre for nombre, fn in tareas_locales.items()}
        for futuro in as_completed(futuros):
            nombre = futuros[futuro]
            try:
                futuro.result()
            except Exception as e:
                print(f"[error] {nombre} falló: {e}")

    # La API remota se deja FUERA del pool y corre después, sola: es un
    # endpoint público compartido con rate limit -- paralelizarla contra
    # las demás fuentes no ahorra tiempo real (el cuello de botella es la
    # latencia/red del servidor de NY, no nuestro CPU) y sí aumenta el
    # riesgo de 429 (Too Many Requests). Ver documentacion/CASO.md.
    # Se asegura que el archivo exista (vacío si hace falta) ANTES de intentar
    # la API real -- así stg_ny_state_surplus.sql (dbt) y staging_ny() (Python)
    # nunca fallan por archivo ausente, corra o no la fuente remota. touch()
    # no pisa contenido real si ya existe de una corrida anterior.
    ny_dir = RAW_DIR / "ny_state_surplus"
    ny_dir.mkdir(parents=True, exist_ok=True)
    (ny_dir / "ny_state_surplus.jsonl").touch(exist_ok=True)

    if not args.skip_remote:
        try:
            desde_api_remota()
        except Exception as e:  # defensivo: el pipeline no debe morir si no hay red
            print(f"[api]   No se pudo conectar a la API remota de NY ({e}). "
                  f"Corriendo con --skip-remote o revisar documentacion/CASO.md "
                  f"para el plan de contingencia (fuentes incluidas + cómo se automatizaría).")
    else:
        print("[api]   omitida (--skip-remote) -- data/raw/ny_state_surplus/ queda vacío "
              "para que dbt/staging_ny() no rompan por archivo ausente")

    print("\nIngesta completa. Ver data/raw/_manifest.jsonl para el detalle de la corrida.")


if __name__ == "__main__":
    sys.exit(main())
