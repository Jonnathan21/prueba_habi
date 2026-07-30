"""
Valida data/consumo/fact_segmento_co.parquet contra contratos/contrato_ejemplo.yml.
Rompe (raise AssertionError) si el contrato se incumple -- así el pipeline falla
de forma ruidosa en vez de dejar pasar datos que no cumplen lo prometido.
"""
from pathlib import Path

import pandas as pd
import yaml

CONTRATO_PATH = Path("contratos/contrato_ejemplo.yml")
DATASET_PATH = Path("data/consumo/fact_segmento_co.parquet")


def validar() -> None:
    contrato = yaml.safe_load(CONTRATO_PATH.read_text())
    df = pd.read_parquet(DATASET_PATH)

    errores = []
    columnas_esperadas = {c["name"] for c in contrato["schema"]}
    faltantes = columnas_esperadas - set(df.columns)
    if faltantes:
        errores.append(f"columnas faltantes: {faltantes}")

    for col_spec in contrato["schema"]:
        name = col_spec["name"]
        if name not in df.columns:
            continue
        constraints = col_spec.get("constraints", [])
        if "not_null" in constraints and df[name].isna().any():
            errores.append(f"{name}: tiene nulos y el contrato exige not_null")
        for c in constraints:
            if c == ">= 0" and (df[name] < 0).any():
                errores.append(f"{name}: hay valores negativos, contrato exige >= 0")
            if c == "<= 100" and (df[name] > 100).any():
                errores.append(f"{name}: hay valores > 100, contrato exige <= 100")
        if "valid_values" in col_spec:
            invalidos = set(df[name].unique()) - set(col_spec["valid_values"])
            if invalidos:
                errores.append(f"{name}: valores fuera del catálogo permitido: {invalidos}")

    grain_cols = ["ciudad", "tipo"]  # derivado de contrato["grain"]
    if df.duplicated(subset=grain_cols).any():
        errores.append(f"grain violado: hay filas duplicadas en {grain_cols}")

    if errores:
        raise AssertionError("Contrato de datos incumplido:\n- " + "\n- ".join(errores))

    print(f"[contrato] {contrato['dataset']} v{contrato['version']}: OK "
          f"({len(df)} filas, {len(columnas_esperadas)} columnas validadas)")


if __name__ == "__main__":
    validar()
