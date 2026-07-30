{{ config(severity = 'warn') }}

-- 2024 tiene 12 meses; co_transacciones y el índice macro de Colombia cubren
-- el año completo. Si esto deja de dar 12, algo cambió en el rango de fechas
-- de alguna de las dos fuentes.
select count(*) as filas
from {{ ref('fct_co_macro_mensual') }}
having count(*) != 12
