"""
Orquestador de transformación. Corre staging -> consumo -> validación de contrato.

    python transformacion/python_alternativa/run.py
"""
from __future__ import annotations
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from staging import staging
from consumo import consumo


def validar_contrato() -> None:
    """Valida el contrato de datos definido en contratos/contrato_ejemplo.yml
    sobre la tabla de consumo. Rompe (raise) si se incumple -- ver
    transformacion/python_alternativa/validar_contrato.py para el detalle."""
    from validar_contrato import validar
    validar()


if __name__ == "__main__":
    staging()
    consumo()
    validar_contrato()
    print("\nPipeline completo: raw -> staging -> consumo -> contrato validado.")
