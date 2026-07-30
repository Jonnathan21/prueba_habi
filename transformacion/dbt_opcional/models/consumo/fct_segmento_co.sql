-- Tabla de consumo: margen implícito y tasa de conversión por ciudad x tipo.
-- Misma lógica de negocio que transformacion/python_alternativa/consumo.py.
-- +schema=consumo solo tiene efecto en target=bigquery (dataset 'consumo'
-- separado de 'staging'), ver macros/generate_schema_name.sql. En duckdb sigue
-- cayendo en 'main', igual que siempre.
{{ config(schema='consumo') }}

with base as (
    select * from {{ ref('stg_co_transacciones') }}
),

por_estado as (
    select
        ciudad,
        tipo,
        estado,
        avg(precio_cop) as precio_promedio,
        count(*) as n
    from base
    group by 1, 2, 3
),

pivot_precio as (
    select
        ciudad,
        tipo,
        max(case when estado = 'comprada' then precio_promedio end) as precio_promedio_compra_cop,
        max(case when estado = 'vendida' then precio_promedio end) as precio_promedio_venta_cop,
        max(case when estado = 'publicada' then precio_promedio end) as precio_promedio_publicada_cop,
        max(case when estado = 'remodelacion' then precio_promedio end) as precio_promedio_remodelacion_cop,
        sum(case when estado in ('comprada', 'remodelacion', 'vendida') then n else 0 end) as n_pipeline_total,
        max(case when estado = 'vendida' then n else 0 end) as n_vendida
    from por_estado
    group by 1, 2
)

select
    ciudad,
    tipo,
    precio_promedio_compra_cop,
    precio_promedio_venta_cop,
    precio_promedio_publicada_cop,
    precio_promedio_remodelacion_cop,
    n_pipeline_total,
    (precio_promedio_venta_cop - precio_promedio_compra_cop) as margen_implicito_cop,
    (precio_promedio_venta_cop - precio_promedio_compra_cop) / precio_promedio_compra_cop * 100 as margen_implicito_pct,
    n_vendida * 100.0 / nullif(n_pipeline_total, 0) as tasa_conversion_pct
from pivot_precio
order by margen_implicito_pct desc
