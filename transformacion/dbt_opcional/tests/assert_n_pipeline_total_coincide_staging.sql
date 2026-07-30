{{ config(severity = 'warn') }}

-- Recalcula n_pipeline_total de forma independiente desde
-- stg_co_transacciones y lo compara contra fct_segmento_co -- valida que la
-- agregación completa (no solo la fórmula del margen) sea consistente con
-- su fuente.
with recalculado as (
    select
        ciudad,
        tipo,
        count(*) as n_pipeline_total_recalculado
    from {{ ref('stg_co_transacciones') }}
    where estado in ('comprada', 'remodelacion', 'vendida')
    group by 1, 2
)
select
    f.ciudad,
    f.tipo,
    f.n_pipeline_total,
    r.n_pipeline_total_recalculado
from {{ ref('fct_segmento_co') }} f
join recalculado r on f.ciudad = r.ciudad and f.tipo = r.tipo
where f.n_pipeline_total != r.n_pipeline_total_recalculado
