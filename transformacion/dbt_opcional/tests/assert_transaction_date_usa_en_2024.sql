{{ config(severity = 'warn') }}

-- Guarda de regresión sobre _fix_corrupted_year: si la corrección de año se
-- rompe, transaction_date vuelve a caer fuera de 2024 (año 24, o 0024 sin
-- corregir). Ver documentacion/CASO.md sección 4.
select *
from {{ ref('stg_usa_transactions') }}
where cast(transaction_date as date) < date '2024-01-01'
   or cast(transaction_date as date) > date '2024-12-31'
