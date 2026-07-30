"""
STAGING -> CONSUMO.

Definición de CONSUMO en esta solución:
    Tabla(s) ya agregadas y modeladas para responder directamente la pregunta de
    negocio, sin necesidad de que el usuario de negocio escriba SQL adicional.
    Acá sí se aplican reglas de negocio (definición de "margen implícito",
    "tasa de conversión") -- son decisiones de producto de datos, documentadas
    abajo y en documentacion/CASO.md.

Pregunta de negocio: ¿en qué combinación ciudad x tipo de propiedad el margen
implícito es mayor y qué tan bien convierte el inventario comprado en venta?
-> dónde priorizar la próxima ola de adquisiciones.

Supuesto de negocio (documentado, no verificado con el negocio real):
    'publicada'    = oportunidad de mercado, aún no es inventario de Habi
    'comprada'     = Habi adquirió la propiedad (entra al pipeline propio)
    'remodelacion' = en proceso de remodelación (pipeline propio)
    'vendida'      = ciclo completo, ya vendida (pipeline propio)
    Métricas de pipeline (tasa_conversion) se calculan SOLO sobre
    comprada + remodelacion + vendida, porque 'publicada' no es inventario de Habi.
"""
from __future__ import annotations
from pathlib import Path

import pandas as pd

STAGING_DIR = Path("data/staging")
CONSUMO_DIR = Path("data/consumo")

PIPELINE_STATES = {"comprada", "remodelacion", "vendida"}


def build_fact_segmento_co() -> pd.DataFrame:
    df = pd.read_parquet(STAGING_DIR / "co_transacciones.parquet")

    # precio promedio por segmento y estado
    pivot = (
        df.groupby(["ciudad", "tipo", "estado"])["precio_cop"]
        .agg(precio_promedio="mean", n="count")
        .reset_index()
    )
    precio_wide = pivot.pivot_table(index=["ciudad", "tipo"], columns="estado",
                                     values="precio_promedio").reset_index()
    n_wide = pivot.pivot_table(index=["ciudad", "tipo"], columns="estado",
                                values="n", fill_value=0).reset_index()
    n_wide.columns = [f"n_{c}" if c not in ("ciudad", "tipo") else c for c in n_wide.columns]

    fact = precio_wide.merge(n_wide, on=["ciudad", "tipo"])

    # margen implícito: solo se puede calcular donde hay AMBOS precios (comprada y vendida)
    for col in ["comprada", "vendida", "publicada", "remodelacion"]:
        if col not in fact.columns:
            fact[col] = pd.NA

    fact["margen_implicito_cop"] = fact["vendida"] - fact["comprada"]
    fact["margen_implicito_pct"] = (fact["margen_implicito_cop"] / fact["comprada"]) * 100

    n_pipeline_cols = [c for c in ["n_comprada", "n_remodelacion", "n_vendida"] if c in fact.columns]
    fact["n_pipeline_total"] = fact[n_pipeline_cols].sum(axis=1)
    fact["tasa_conversion_pct"] = (fact.get("n_vendida", 0) / fact["n_pipeline_total"].replace(0, pd.NA)) * 100

    fact = fact.rename(columns={
        "comprada": "precio_promedio_compra_cop",
        "vendida": "precio_promedio_venta_cop",
        "publicada": "precio_promedio_publicada_cop",
        "remodelacion": "precio_promedio_remodelacion_cop",
    })

    fact = fact.sort_values("margen_implicito_pct", ascending=False)

    CONSUMO_DIR.mkdir(parents=True, exist_ok=True)
    fact.to_parquet(CONSUMO_DIR / "fact_segmento_co.parquet", index=False)
    fact.to_csv(CONSUMO_DIR / "fact_segmento_co.csv", index=False)  # para revisión humana fácil
    print(f"[consumo] fact_segmento_co: {len(fact)} segmentos (ciudad x tipo)")
    return fact


def consumo() -> None:
    build_fact_segmento_co()


if __name__ == "__main__":
    consumo()
