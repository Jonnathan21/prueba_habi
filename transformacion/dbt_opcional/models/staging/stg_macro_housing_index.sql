-- Staging de macro_housing_index: misma lógica que
-- transformacion/python_alternativa/staging.py::staging_macro(), expresada en SQL.

{% if target.type == 'bigquery' %}

with fuente as (
    select * from {{ source('raw', 'macro_housing_index') }}
)

select distinct
    country,
    parse_date('%Y-%m', month) as month,
    safe_cast(price_index as float64) as price_index
from fuente

{% else %}

with fuente as (
    select *
    from read_parquet('../../data/raw/macro_housing_index/macro_housing_index.parquet')
)

select distinct
    country,
    strptime(month, '%Y-%m')::date as month,
    try_cast(price_index as double) as price_index
from fuente

{% endif %}
