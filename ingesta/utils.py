"""
Utilidades compartidas de la capa de ingesta.

Decisiones de diseño (documentadas también en documentacion/CASO.md):
- Cada registro raw se etiqueta con metadata de proveniencia (_source, _source_uri,
  _ingested_at, _run_id). Esto permite trazabilidad y auditoría sin tocar el dato original.
- El manifest (data/raw/_manifest.jsonl) es un log append-only de cada corrida de ingesta.
  Sirve para: (a) idempotencia -- saber qué ya se ingestó y no repetirlo innecesariamente,
  y (b) observabilidad -- cuántos registros trajo cada fuente y cuándo.
"""
from __future__ import annotations
import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path

RAW_DIR = Path("data/raw")
MANIFEST_PATH = RAW_DIR / "_manifest.jsonl"

RUN_ID = str(uuid.uuid4())[:8]
_manifest_lock = threading.Lock()  # el manifest se escribe desde varios hilos en paralelo (main.py)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_dirs() -> None:
    for d in ["data/raw", "data/staging", "data/consumo"]:
        Path(d).mkdir(parents=True, exist_ok=True)


def already_ingested(source_name: str) -> dict | None:
    """Revisa el manifest y devuelve la última entrada exitosa para una fuente,
    o None si nunca se ha ingerido. Usado para decidir si re-extraer o saltar."""
    if not MANIFEST_PATH.exists():
        return None
    last = None
    with open(MANIFEST_PATH, "r", encoding="utf-8") as f:
        for line in f:
            entry = json.loads(line)
            if entry.get("source") == source_name and entry.get("status") == "ok":
                last = entry
    return last


def log_manifest(source: str, source_uri: str, records: int, status: str = "ok", extra: dict | None = None) -> None:
    ensure_dirs()
    entry = {
        "run_id": RUN_ID,
        "source": source,
        "source_uri": source_uri,
        "records": records,
        "status": status,
        "ingested_at": utc_now_iso(),
    }
    if extra:
        entry.update(extra)
    with _manifest_lock:
        with open(MANIFEST_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def provenance_fields(source_name: str, source_uri: str) -> dict:
    """Campos de metadata que se agregan a CADA registro raw (no al esquema de negocio)."""
    return {
        "_source": source_name,
        "_source_uri": source_uri,
        "_ingested_at": utc_now_iso(),
        "_run_id": RUN_ID,
    }
