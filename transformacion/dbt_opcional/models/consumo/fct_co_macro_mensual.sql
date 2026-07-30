-- Tabla de consumo: evolución mensual del margen implícito de Habi CO
-- comparada contra el índice macro de precios de Colombia -- operacionaliza
-- como tabla la comparación narrativa de analisis/README.md (mercado +6% vs.
-- portafolio -0.28% en 2024), a grano mensual en vez de un solo número anual.
--
-- Nota de alcance (igual que fct_segmento_co, ver documentacion/CASO.md):
-- el margen mensual compara precio promedio de venta vs. de compra DENTRO
-- del mismo mes, es decir, propiedades distintas (no la misma unidad
-- comprada y vendida ese mes) -- es una señal direccional mes a mes, más
-- ruidosa que el agregado anual porque cada mes tiene menos transacciones.
--
-- Es la única fuente, además de fct_segmento_co, que une dos staging
-- distintos (stg_co_transacciones + stg_macro_housing_index) -- posible acá
-- porque ambas comparten grano temporal (mes) y país (Colombia). USA/NY no
-- se incorporan: no comparten ni el país del índice macro ni la lógica de
-- pipeline propio de Habi (ver documentacion/CASO.md sección 1).
{{ config(schema='consumo') }}

with co_mensual as (
    select
        {% if target.type == 'bigquery' -%}
        date_trunc(fecha, month) as mes,
        {%- else -%}
        date_trunc('month', fecha) as mes,
        {%- endif %}
        estado,
        avg(precio_cop) as precio_promedio,
        count(*) as n
    from {{ ref('stg_co_transacciones') }}
    group by 1, 2
),

co_pivot as (
    select
        mes,
        max(case when estado = 'comprada' then precio_promedio end) as precio_promedio_compra_cop,
        max(case when estado = 'vendida' then precio_promedio end) as precio_promedio_venta_cop,
        max(case when estado = 'publicada' then n end) as n_publicada,
        max(case when estado = 'comprada' then n end) as n_comprada,
        max(case when estado = 'remodelacion' then n end) as n_remodelacion,
        max(case when estado = 'vendida' then n end) as n_vendida
    from co_mensual
    group by 1
),

macro_co as (
    select month as mes, price_index
    from {{ ref('stg_macro_housing_index') }}
    where country = 'Colombia'
)

select
    p.mes,
    p.precio_promedio_compra_cop,
    p.precio_promedio_venta_cop,
    (p.precio_promedio_venta_cop - p.precio_promedio_compra_cop) as margen_implicito_cop,
    (p.precio_promedio_venta_cop - p.precio_promedio_compra_cop) / p.precio_promedio_compra_cop * 100 as margen_implicito_pct,
    p.n_publicada,
    p.n_comprada,
    p.n_remodelacion,
    p.n_vendida,
    (p.n_comprada + p.n_remodelacion + p.n_vendida) as n_pipeline_total,
    m.price_index,
    (m.price_index / first_value(m.price_index) over (order by p.mes) - 1) * 100 as indice_variacion_pct_desde_enero
from co_pivot p
left join macro_co m on p.mes = m.mes
order by p.mes
