{{ config(severity = 'warn') }}

-- sale_price en Sale/Purchase no está 100% completo en la fuente (~9-10%
-- nulo, confirmado real, no es un bug de staging). Este test no exige 0
-- nulos -- exige que la proporción no se dispare muy por encima de lo ya
-- observado, como aviso temprano de que algo cambió en el origen.
select
    transaction_type,
    count(*) as total,
    sum(case when sale_price is null then 1 else 0 end) * 100.0 / count(*) as pct_nulos
from {{ ref('stg_usa_transactions') }}
where transaction_type in ('Sale', 'Purchase')
group by 1
having sum(case when sale_price is null then 1 else 0 end) * 100.0 / count(*) > 20
