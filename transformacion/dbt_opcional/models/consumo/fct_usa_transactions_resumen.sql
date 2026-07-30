-- Tabla de consumo: resumen de transacciones USA (subastas/ventas de
-- gobierno) por estado x tipo de propiedad x tipo de transacción. No
-- responde la pregunta de negocio de Habi (ver documentacion/CASO.md
-- sección 5.1) -- es un caso de negocio distinto (¿el gobierno vendió a un
-- precio razonable frente al valor de mercado tasado?), incluido para dejar
-- esta fuente igual de completa que la de CO, no solo en staging.
--
-- pct_vs_fair_market_value: (sale_price - fair_market_value) / fair_market_value.
-- Solo tiene sentido para Sale/Purchase (Lease no trae sale_price) -- queda
-- NULL ahí, no es un error.
{{ config(schema='consumo') }}

select
    state,
    property_type,
    transaction_type,
    count(*) as n_transacciones,
    avg(fair_market_value) as fair_market_value_promedio_usd,
    avg(sale_price) as sale_price_promedio_usd,
    avg(lease_rate) as lease_rate_promedio_usd,
    avg((sale_price - fair_market_value) / fair_market_value * 100) as pct_vs_fair_market_value
from {{ ref('stg_usa_transactions') }}
group by 1, 2, 3
order by state, property_type, transaction_type
