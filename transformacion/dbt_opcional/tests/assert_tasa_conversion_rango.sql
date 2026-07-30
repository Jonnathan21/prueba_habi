{{ config(severity = 'warn') }}

-- Una tasa de conversión es, por definición, un porcentaje: no puede ser
-- negativa ni mayor a 100.
select *
from {{ ref('fct_segmento_co') }}
where tasa_conversion_pct < 0 or tasa_conversion_pct > 100
