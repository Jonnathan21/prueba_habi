"""
RAW -> STAGING.

Definición de STAGING en esta solución:
    Responsabilidad: tipar correctamente, limpiar (duplicados exactos, nulos en
    columnas críticas), normalizar formatos (fechas, texto) y dejar cada fuente
    lista para integrarse. NO se agregan métricas de negocio todavía (eso es
    consumo). Granularidad: se mantiene igual a la de la fuente (un registro
    por transacción/observación).

Cada función retorna un DataFrame y también lo persiste en data/staging/.
Toda decisión de limpieza queda registrada en el log de staging (staging_log.jsonl)
con el conteo de filas afectadas -- así una decisión como "se descartan N filas por
precio nulo" es auditable, no silenciosa.
"""
from __future__ import annotations
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

RAW_DIR = Path("data/raw")
STAGING_DIR = Path("data/staging")
LOG_PATH = STAGING_DIR / "_staging_log.jsonl"

# Normalización de ciudad: la fuente trae 11 variantes de texto para 4 ciudades
# reales (mayúsculas/minúsculas, tildes, abreviaturas, sufijo "D.C."). Se resuelve
# con un mapeo explícito en vez de una heurística genérica (p. ej. solo quitar
# tildes no habría resuelto "B/quilla" o "Santiago de Cali").
CIUDAD_MAP = {
    "BOGOTA": "BOGOTA", "BOGOTA D.C.": "BOGOTA", "BOGOTÁ": "BOGOTA", "BOGOTA D.C": "BOGOTA",
    "MEDELLIN": "MEDELLIN", "MEDELLÍN": "MEDELLIN",
    "CALI": "CALI", "SANTIAGO DE CALI": "CALI",
    "BARRANQUILLA": "BARRANQUILLA", "B/QUILLA": "BARRANQUILLA",
}


def _normalizar_ciudad(raw: str) -> str:
    key = raw.strip().upper()
    return CIUDAD_MAP.get(key, key)  # si aparece una ciudad nueva no mapeada, se deja
                                       # visible tal cual en vez de fallar silenciosamente


def _log(step: str, detail: dict) -> None:
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    entry = {"step": step, "at": datetime.now(timezone.utc).isoformat(), **detail}
    with open(LOG_PATH, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")


# ---------------------------------------------------------------------------
# CO — transacciones Habi
# ---------------------------------------------------------------------------
def staging_co() -> pd.DataFrame:
    df = pd.read_parquet(RAW_DIR / "co_transacciones_habi/co_transacciones_habi.parquet")
    n0 = len(df)

    # 1) duplicados exactos (mismas columnas de negocio, ignorando metadata de
    #    proveniencia que siempre difiere por _ingested_at/_run_id)
    business_cols = ["id", "ciudad", "tipo", "area_m2", "alcobas", "banos",
                      "precio_cop", "lat", "lon", "fecha", "estado"]
    before = len(df)
    df = df.drop_duplicates(subset=business_cols, keep="first")
    _log("co_dedup", {"filas_antes": before, "filas_despues": len(df), "eliminadas": before - len(df)})

    # 2) nulos en precio_cop: se descartan. Decisión: NO imputar precio -- es la
    #    variable central para cualquier análisis de margen; imputar (media/mediana)
    #    fabricaría un número financiero que no existió y distorsionaría el resultado.
    before = len(df)
    df = df.dropna(subset=["precio_cop"])
    _log("co_drop_precio_nulo", {"filas_antes": before, "filas_despues": len(df), "eliminadas": before - len(df)})

    # 3) tipado
    df["area_m2"] = df["area_m2"].astype(float)
    df["alcobas"] = df["alcobas"].astype(int)
    df["banos"] = df["banos"].astype(int)
    df["precio_cop"] = df["precio_cop"].astype(float)
    df["lat"] = df["lat"].astype(float)
    df["lon"] = df["lon"].astype(float)
    df["fecha"] = pd.to_datetime(df["fecha"])
    ciudades_antes = df["ciudad"].nunique()
    df["ciudad"] = df["ciudad"].apply(_normalizar_ciudad)
    _log("co_normaliza_ciudad", {"variantes_antes": ciudades_antes, "ciudades_despues": df["ciudad"].nunique()})
    df["tipo"] = df["tipo"].str.strip()
    df["estado"] = df["estado"].str.strip().str.lower()

    # 4) validación de rangos básicos -- filas imposibles se descartan y se cuentan
    before = len(df)
    df = df[(df["precio_cop"] > 0) & (df["area_m2"] > 0)]
    _log("co_drop_rangos_invalidos", {"filas_antes": before, "filas_despues": len(df), "eliminadas": before - len(df)})

    keep = business_cols + ["_source"]
    df = df[keep]
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    df.to_parquet(STAGING_DIR / "co_transacciones.parquet", index=False)
    print(f"[staging] co_transacciones: {n0} -> {len(df)} filas")
    return df


# ---------------------------------------------------------------------------
# USA — transacciones (API paginada)
# ---------------------------------------------------------------------------
def _fix_corrupted_year(date_str: str) -> str:
    """Corrige el patrón de corrupción observado: año con un dígito perdido
    (p. ej. '0024-06-18' en vez de '2024-06-18', o '0023-12-12T00:00:00.000').
    Regla: si los primeros 2 dígitos del año son '00', se asume que falta el
    '2' inicial y se reemplaza por '20'. Se documenta como asunción explícita,
    no como hecho verificado. Este mismo patrón apareció también en la API real
    de NY (auction_date) -- no es exclusivo de la fuente sintética de USA."""
    m = re.match(r"^00(\d{2})-(\d{2})-(\d{2})(.*)$", date_str)
    if m:
        return f"20{m.group(1)}-{m.group(2)}-{m.group(3)}{m.group(4)}"
    return date_str


def staging_usa() -> pd.DataFrame:
    records = []
    with open(RAW_DIR / "usa_transactions/usa_transactions.jsonl", encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            records.append({
                "transaction_id": r["transaction_id"],
                "authority_name": r["authority"]["name"],
                "state": r["property"]["state"],
                "property_type": r["property"]["type"],
                "fair_market_value": r["property"]["fair_market_value"],
                "transaction_type": r["transaction_type"],
                "transaction_date_raw": r["transaction_date"],
                "lease_rate": r.get("lease_rate"),
                "sale_price": r.get("sale_price"),
                "_source": r["_source"],
            })
    df = pd.DataFrame(records)
    n0 = len(df)

    corrupted = df["transaction_date_raw"].str.match(r"^00\d{2}-")
    _log("usa_year_fix", {"filas_corregidas": int(corrupted.sum()), "total": n0})
    df["transaction_date"] = pd.to_datetime(df["transaction_date_raw"].apply(_fix_corrupted_year))
    df = df.drop(columns=["transaction_date_raw"])

    # fair_market_value: ~30% de los registros vienen como string con separador
    # de miles (p. ej. "288,158") en vez de número. Se normaliza quitando comas
    # antes de castear -- ningún valor se descarta, solo se re-tipa.
    fmv_as_string = df["fair_market_value"].apply(lambda v: isinstance(v, str)).sum()
    _log("usa_fmv_formato_texto", {"filas_afectadas": int(fmv_as_string), "total": n0})
    df["fair_market_value"] = (
        df["fair_market_value"].astype(str).str.replace(",", "", regex=False).astype(float)
    )
    df["lease_rate"] = pd.to_numeric(df["lease_rate"], errors="coerce")
    df["sale_price"] = pd.to_numeric(df["sale_price"], errors="coerce")

    before = len(df)
    df = df.drop_duplicates(subset=["transaction_id"])
    _log("usa_dedup", {"filas_antes": before, "filas_despues": len(df), "eliminadas": before - len(df)})

    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    df.to_parquet(STAGING_DIR / "usa_transactions.parquet", index=False)
    print(f"[staging] usa_transactions: {n0} -> {len(df)} filas")
    return df


# ---------------------------------------------------------------------------
# Macro — índice de precios
# ---------------------------------------------------------------------------
def staging_macro() -> pd.DataFrame:
    df = pd.read_parquet(RAW_DIR / "macro_housing_index/macro_housing_index.parquet")
    n0 = len(df)
    df["month"] = pd.to_datetime(df["month"], format="%Y-%m")
    df["price_index"] = df["price_index"].astype(float)
    df = df[["country", "month", "price_index"]].drop_duplicates()

    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    df.to_parquet(STAGING_DIR / "macro_housing_index.parquet", index=False)
    print(f"[staging] macro_housing_index: {n0} -> {len(df)} filas")
    return df


# ---------------------------------------------------------------------------
# NY — State Surplus Real Estate Sales (API remota real)
# ---------------------------------------------------------------------------
def _a_numero(valor) -> float | None:
    """Convierte campos monetarios de texto a float, tolerando '$', comas y
    espacios (formato típico de datasets gubernamentales en texto libre)."""
    if valor is None:
        return None
    limpio = re.sub(r"[^\d.\-]", "", str(valor))
    return float(limpio) if limpio not in ("", "-", ".") else None


def staging_ny() -> pd.DataFrame:
    raw_path = RAW_DIR / "ny_state_surplus/ny_state_surplus.jsonl"
    if not raw_path.exists() or raw_path.stat().st_size == 0:
        print("[staging] ny_state_surplus: sin datos en raw (¿corriste sin --skip-remote?), se omite")
        return pd.DataFrame()

    records = [json.loads(line) for line in raw_path.read_text(encoding="utf-8").splitlines()]
    df = pd.DataFrame(records)
    n0 = len(df)

    corrupted = df["auction_date"].str.match(r"^00\d{2}-")
    _log("ny_year_fix", {"filas_corregidas": int(corrupted.sum()), "total": n0})
    df["auction_date"] = pd.to_datetime(df["auction_date"].apply(_fix_corrupted_year))

    df["minimum_bid"] = df["minimum_bid"].apply(_a_numero)
    df["final_bid"] = df["final_bid"].apply(_a_numero)
    df["status"] = df["status"].str.strip().str.title()
    df["property"] = df["property"].str.strip()

    before = len(df)
    df = df.drop_duplicates(subset=["property", "auction_date"])
    _log("ny_dedup", {"filas_antes": before, "filas_despues": len(df), "eliminadas": before - len(df)})

    df = df[["property", "auction_date", "minimum_bid", "final_bid", "status", "_source"]]

    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    df.to_parquet(STAGING_DIR / "ny_state_surplus.parquet", index=False)
    print(f"[staging] ny_state_surplus: {n0} -> {len(df)} filas")
    return df


def staging() -> None:
    staging_co()
    staging_usa()
    staging_macro()
    staging_ny()


if __name__ == "__main__":
    staging()
