"""
Genera los gráficos de analisis/img/ a partir de la capa de consumo.
Requiere haber corrido antes: ingesta/extraer.py y transformacion/python_alternativa/run.py

    python analisis/generar_graficos.py
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

IMG_DIR = Path("analisis/img")


def grafico_margen_por_segmento() -> None:
    fact = pd.read_parquet("data/consumo/fact_segmento_co.parquet").sort_values(
        "margen_implicito_pct", ascending=True
    )
    fact["segmento"] = fact["ciudad"].str.title() + " · " + fact["tipo"]

    fig, ax = plt.subplots(figsize=(9, 6))
    colors = ["#c0392b" if v < 0 else "#1e8449" for v in fact["margen_implicito_pct"]]
    ax.barh(fact["segmento"], fact["margen_implicito_pct"], color=colors)
    ax.axvline(0, color="black", linewidth=0.8)
    ax.set_xlabel("Margen implícito (%)")
    ax.set_title("Margen implícito por segmento (ciudad × tipo de propiedad) — Habi Colombia 2024")
    plt.tight_layout()
    IMG_DIR.mkdir(parents=True, exist_ok=True)
    plt.savefig(IMG_DIR / "margen_por_segmento.png", dpi=150)
    plt.close(fig)


def grafico_indice_macro_co() -> None:
    macro = pd.read_parquet("data/staging/macro_housing_index.parquet")
    co = macro[macro["country"] == "Colombia"].sort_values("month")

    fig, ax = plt.subplots(figsize=(9, 4))
    ax.plot(co["month"], co["price_index"], marker="o", color="#1f77b4")
    ax.set_title("Índice de precios de vivienda — Colombia, 2024 (base 100 = ene 2024)")
    ax.set_ylabel("Índice")
    plt.xticks(rotation=45)
    plt.tight_layout()
    IMG_DIR.mkdir(parents=True, exist_ok=True)
    plt.savefig(IMG_DIR / "indice_macro_co_2024.png", dpi=150)
    plt.close(fig)


if __name__ == "__main__":
    grafico_margen_por_segmento()
    grafico_indice_macro_co()
    print(f"Gráficos generados en {IMG_DIR}/")
