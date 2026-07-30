{{ config(severity = 'warn') }}

-- Rango observado con los datos actuales: -4.9% a +5.4%. Un margen fuera de
-- +-50% casi seguro es un error de cálculo o de join, no una señal de
-- negocio real a nivel de segmento agregado.
select *
from {{ ref('fct_segmento_co') }}
where margen_implicito_pct < -50 or margen_implicito_pct > 50
