"""
Pruebas de transformación (staging + consumo). Corren sobre la ingesta real.
Ejecutar desde la raíz del repo: pytest tests/test_transformacion.py -v
"""
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module", autouse=True)
def run_pipeline():
    subprocess.run([sys.executable, "ingesta/extraer.py", "--skip-remote"], cwd=ROOT, check=True, capture_output=True)
    subprocess.run([sys.executable, "transformacion/python_alternativa/staging.py"], cwd=ROOT, check=True, capture_output=True)
    subprocess.run([sys.executable, "transformacion/python_alternativa/consumo.py"], cwd=ROOT, check=True, capture_output=True)


# --- staging: co ---
def test_co_sin_duplicados():
    df = pd.read_parquet(ROOT / "data/staging/co_transacciones.parquet")
    assert df.duplicated(subset=["id", "fecha", "estado", "precio_cop"]).sum() == 0


def test_co_sin_precio_nulo():
    df = pd.read_parquet(ROOT / "data/staging/co_transacciones.parquet")
    assert df["precio_cop"].isna().sum() == 0


def test_co_ciudades_normalizadas():
    df = pd.read_parquet(ROOT / "data/staging/co_transacciones.parquet")
    assert set(df["ciudad"].unique()) == {"BOGOTA", "MEDELLIN", "CALI", "BARRANQUILLA"}


def test_co_precios_positivos():
    df = pd.read_parquet(ROOT / "data/staging/co_transacciones.parquet")
    assert (df["precio_cop"] > 0).all()
    assert (df["area_m2"] > 0).all()


# --- staging: usa ---
def test_usa_fechas_sin_corrupcion():
    df = pd.read_parquet(ROOT / "data/staging/usa_transactions.parquet")
    assert (df["transaction_date"].dt.year >= 2020).all(), "no debe quedar ningún año '0024'"


def test_usa_fair_market_value_numerico():
    df = pd.read_parquet(ROOT / "data/staging/usa_transactions.parquet")
    assert pd.api.types.is_float_dtype(df["fair_market_value"])
    assert df["fair_market_value"].isna().sum() == 0


# --- staging: ny (solo corre si ya ingeriste la fuente remota real, sin --skip-remote) ---
def test_ny_fechas_sin_corrupcion():
    ny_path = ROOT / "data/staging/ny_state_surplus.parquet"
    if not ny_path.exists():
        pytest.skip("ny_state_surplus.parquet no existe -- corre 'python ingesta/extraer.py' sin --skip-remote primero")
    df = pd.read_parquet(ny_path)
    # la fuente real de NY trae subastas legítimas desde ~2015 en adelante, no
    # solo del año en curso -- lo que se valida es que no quede ningún año
    # imposible tipo '00XX' (< 1900), no un rango arbitrario como '>= 2020'.
    assert (df["auction_date"].dt.year >= 1900).all(), "no debe quedar ningún año '00XX' sin corregir"


def test_ny_montos_numericos():
    ny_path = ROOT / "data/staging/ny_state_surplus.parquet"
    if not ny_path.exists():
        pytest.skip("ny_state_surplus.parquet no existe -- corre 'python ingesta/extraer.py' sin --skip-remote primero")
    df = pd.read_parquet(ny_path)
    assert pd.api.types.is_float_dtype(df["minimum_bid"])
    assert pd.api.types.is_float_dtype(df["final_bid"])


# --- consumo ---
def test_fact_segmento_una_fila_por_ciudad_tipo():
    df = pd.read_parquet(ROOT / "data/consumo/fact_segmento_co.parquet")
    assert not df.duplicated(subset=["ciudad", "tipo"]).any()
    assert len(df) == 16  # 4 ciudades x 4 tipos


def test_fact_segmento_margen_calculado_correctamente():
    df = pd.read_parquet(ROOT / "data/consumo/fact_segmento_co.parquet")
    recalculado = (
        (df["precio_promedio_venta_cop"] - df["precio_promedio_compra_cop"])
        / df["precio_promedio_compra_cop"] * 100
    )
    assert (df["margen_implicito_pct"] - recalculado).abs().max() < 1e-6


def test_fact_segmento_tasa_conversion_en_rango():
    df = pd.read_parquet(ROOT / "data/consumo/fact_segmento_co.parquet")
    assert df["tasa_conversion_pct"].between(0, 100).all()
