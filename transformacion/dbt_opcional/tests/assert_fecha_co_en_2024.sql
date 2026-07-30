{{ config(severity = 'warn') }}

-- Guarda de regresión: co_transacciones no debería traer el mismo patrón de
-- año corrupto que ya se encontró en USA y NY (ver documentacion/CASO.md).
-- Si esto empieza a fallar, revisar primero si cambió el año de negocio del
-- dataset (deja de ser 2024) antes de asumir que es el bug.
select *
from {{ ref('stg_co_transacciones') }}
where fecha < date '2024-01-01' or fecha > date '2024-12-31'
