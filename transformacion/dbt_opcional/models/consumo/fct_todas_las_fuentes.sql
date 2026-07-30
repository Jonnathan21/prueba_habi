-- Demostración técnica de que SÍ se puede unir CO + USA + NY en una tabla
-- larga con columnas genéricas (UNION ALL) -- pero ver
-- documentacion/CASO.md sección 5.1 para por qué esto NO reemplaza
-- fct_segmento_co ni responde ninguna pregunta de negocio nueva:
--
-- 1) `moneda` queda explícita a propósito: precio_cop es COP, sale_price/
--    lease_rate/final_bid son USD, sin conversión -- sumar valor_principal
--    entre fuentes sin filtrar por moneda da un número sin sentido.
-- 2) `categoria` mezcla conceptos distintos: estado es el pipeline propio
--    de Habi (compra->remodela->vende), transaction_type/status son
--    clasificaciones de subastas de gobierno -- no son el mismo eje aunque
--    compartan la columna.
-- 3) macro_housing_index NO está acá: es una serie de índice (grano
--    país-mes), no transacciones -- se incorpora correctamente vía join en
--    fct_co_macro_mensual, no forzada en esta unión.
--
-- Útil para: contar/explorar volumen global de las 3 fuentes transaccionales
-- en una sola query. NO útil para: comparar montos entre fuentes, ni para
-- ningún análisis de margen (eso sigue siendo fct_segmento_co).
{{ config(schema='consumo') }}

with co as (
    select
        'habi_co' as fuente,
        'Colombia' as pais,
        'COP' as moneda,
        fecha,
        estado as categoria,
        precio_cop as valor_principal,
        id as referencia
    from {{ ref('stg_co_transacciones') }}
),

usa as (
    select
        'usa_surplus' as fuente,
        'USA' as pais,
        'USD' as moneda,
        cast(transaction_date as date) as fecha,
        transaction_type as categoria,
        coalesce(sale_price, lease_rate) as valor_principal,
        transaction_id as referencia
    from {{ ref('stg_usa_transactions') }}
),

ny as (
    select
        'ny_surplus' as fuente,
        'USA' as pais,
        'USD' as moneda,
        cast(auction_date as date) as fecha,
        status as categoria,
        final_bid as valor_principal,
        property as referencia
    from {{ ref('stg_ny_state_surplus') }}
)

select * from co
union all
select * from usa
union all
select * from ny
