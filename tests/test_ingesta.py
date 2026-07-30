"""
Pruebas de la capa de ingesta. Corren sobre las fuentes reales incluidas en /fuentes
(no mocks) para validar que la extracción es fiel y completa.

Ejecutar desde la raíz del repo:  pytest tests/test_ingesta.py -v
"""
import json
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module", autouse=True)
def run_ingesta():
    """Corre la ingesta una vez para todos los tests del módulo."""
    subprocess.run(
        [sys.executable, "ingesta/extraer.py", "--skip-remote"],
        cwd=ROOT, check=True, capture_output=True,
    )


def test_co_csv_no_pierde_filas():
    raw = pd.read_parquet(ROOT / "data/raw/co_transacciones_habi/co_transacciones_habi.parquet")
    fuente = pd.read_csv(ROOT / "fuentes/co_transacciones_habi.csv")
    assert len(raw) == len(fuente), "el raw debe conservar todas las filas de la fuente (fidelidad)"


def test_co_csv_tiene_metadata_proveniencia():
    raw = pd.read_parquet(ROOT / "data/raw/co_transacciones_habi/co_transacciones_habi.parquet")
    for col in ["_source", "_source_uri", "_ingested_at", "_run_id"]:
        assert col in raw.columns


def test_usa_json_recorre_todas_las_paginas():
    lines = (ROOT / "data/raw/usa_transactions/usa_transactions.jsonl").read_text().splitlines()
    assert len(lines) == 6000, "6 páginas x 1000 registros esperados"


def test_usa_json_preserva_estructura_anidada():
    record = json.loads((ROOT / "data/raw/usa_transactions/usa_transactions.jsonl").read_text().splitlines()[0])
    assert isinstance(record["property"], dict), "raw no debe aplanar estructuras anidadas"
    assert "state" in record["property"]


def test_xml_extrae_los_tres_paises():
    df = pd.read_parquet(ROOT / "data/raw/macro_housing_index/macro_housing_index.parquet")
    assert set(df["country"].unique()) == {"Colombia", "India", "USA"}


def test_manifest_registra_cada_fuente():
    manifest_lines = (ROOT / "data/raw/_manifest.jsonl").read_text().strip().splitlines()
    sources = {json.loads(l)["source"] for l in manifest_lines}
    assert {"co_transacciones_habi", "usa_transactions", "macro_housing_index"} <= sources
