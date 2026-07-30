{{ config(severity = 'warn') }}

-- price_index es base 100 -- un valor negativo o extremo indica un error de
-- captura/casting, no una tendencia real de mercado.
select *
from {{ ref('stg_macro_housing_index') }}
where price_index <= 0 or price_index > 300
