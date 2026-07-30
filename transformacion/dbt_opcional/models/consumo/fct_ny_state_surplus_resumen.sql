-- Tabla de consumo: resumen anual de subastas NY State Surplus. Grano por
-- año (no por mes): los 41 registros reales cubren 2015-2023, muy dispersos
-- para agrupar por mes con sentido. status siempre es 'Sold' en esta fuente
-- (no hay otra dimensión categórica útil, ver documentacion/CASO.md 5.1).
--
-- premium_pct: cuánto por encima (o por debajo) de la puja mínima cerró la
-- subasta -- una métrica de eficiencia de la subasta, análoga en espíritu al
-- margen de Habi pero para un negocio distinto (gobierno vendiendo, no
-- comprando para remodelar y revender).
--
-- Si stg_ny_state_surplus está vacío (se corrió con --skip-remote, ver ese
-- modelo), esta tabla simplemente queda con 0 filas -- no rompe el build.
{{ config(schema='consumo') }}

select
    extract(year from auction_date) as anio,
    count(*) as n_subastas,
    avg(minimum_bid) as minimum_bid_promedio,
    avg(final_bid) as final_bid_promedio,
    avg((final_bid - minimum_bid) / minimum_bid * 100) as premium_pct_promedio,
    min((final_bid - minimum_bid) / minimum_bid * 100) as premium_pct_min,
    max((final_bid - minimum_bid) / minimum_bid * 100) as premium_pct_max
from {{ ref('stg_ny_state_surplus') }}
group by 1
order by 1
