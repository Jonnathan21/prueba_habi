{{ config(severity = 'warn') }}

-- El margen implícito es la métrica central de todo el análisis de negocio
-- (ver analisis/README.md). Este test recalcula la fórmula documentada en
-- consumo.py / fct_segmento_co.sql de forma independiente y la compara
-- contra la columna ya calculada. Tolerancia de 0.01 por redondeo.
select
    ciudad,
    tipo,
    margen_implicito_pct,
    (precio_promedio_venta_cop - precio_promedio_compra_cop) / precio_promedio_compra_cop * 100 as margen_recalculado
from {{ ref('fct_segmento_co') }}
where abs(margen_implicito_pct - (precio_promedio_venta_cop - precio_promedio_compra_cop) / precio_promedio_compra_cop * 100) > 0.01
