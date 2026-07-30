{{ config(severity = 'warn') }}

-- Grain esperado: una fila por (country, month). Más de una rompe cualquier
-- serie de tiempo que se construya sobre esta tabla.
select country, month, count(*) as filas
from {{ ref('stg_macro_housing_index') }}
group by 1, 2
having count(*) > 1
