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


# Orden fijo por etapa del funnel (no es un ranking de color, solo evita que
# el mismo estado cambie de color entre corridas/gráficos).
_COLOR_ESTADO = {
    "publicada": "#2a78d6",     # azul
    "comprada": "#eb6834",      # naranja
    "remodelacion": "#1baf7a",  # aqua
    "vendida": "#eda100",       # amarillo
}
_ORDEN_ESTADO = ["publicada", "comprada", "remodelacion", "vendida"]


def _serie_mensual_co() -> pd.DataFrame:
    """co_transacciones ya tiene fecha por transacción (se pierde al agregar
    a fact_segmento_co, que colapsa a un solo número por ciudad x tipo para
    todo 2024). Esta serie recupera la evolución mes a mes por estado."""
    df = pd.read_parquet("data/staging/co_transacciones.parquet")
    df["mes"] = df["fecha"].values.astype("datetime64[M]")
    return (
        df.groupby(["mes", "estado"])["precio_cop"]
        .agg(precio_promedio_cop="mean", n_transacciones="count")
        .reset_index()
    )


def grafico_evolucion_mensual_volumen() -> None:
    serie = _serie_mensual_co()
    fig, ax = plt.subplots(figsize=(9, 5))
    for estado in _ORDEN_ESTADO:
        s = serie[serie["estado"] == estado].sort_values("mes")
        ax.plot(s["mes"], s["n_transacciones"], marker="o", markersize=5,
                linewidth=2, color=_COLOR_ESTADO[estado], label=estado)
    ax.set_title("Transacciones por mes y estado — Habi Colombia 2024")
    ax.set_ylabel("Transacciones")
    ax.grid(axis="y", color="#e1e0d9", linewidth=0.8, zorder=0)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False)
    plt.xticks(rotation=45)
    plt.tight_layout()
    IMG_DIR.mkdir(parents=True, exist_ok=True)
    plt.savefig(IMG_DIR / "evolucion_mensual_volumen.png", dpi=150)
    plt.close(fig)


def grafico_evolucion_mensual_precio() -> None:
    serie = _serie_mensual_co()
    fig, ax = plt.subplots(figsize=(9, 5))
    for estado in _ORDEN_ESTADO:
        s = serie[serie["estado"] == estado].sort_values("mes")
        ax.plot(s["mes"], s["precio_promedio_cop"] / 1e6, marker="o", markersize=5,
                linewidth=2, color=_COLOR_ESTADO[estado], label=estado)
    ax.set_title("Precio promedio por mes y estado — Habi Colombia 2024")
    ax.set_ylabel("Precio promedio (millones COP)")
    ax.grid(axis="y", color="#e1e0d9", linewidth=0.8, zorder=0)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False)
    plt.xticks(rotation=45)
    plt.tight_layout()
    IMG_DIR.mkdir(parents=True, exist_ok=True)
    plt.savefig(IMG_DIR / "evolucion_mensual_precio.png", dpi=150)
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
    grafico_evolucion_mensual_volumen()
    grafico_evolucion_mensual_precio()
    print(f"Gráficos generados en {IMG_DIR}/")
