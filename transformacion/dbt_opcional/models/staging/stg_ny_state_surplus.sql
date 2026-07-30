-- Staging de ny_state_surplus: misma lógica que
-- transformacion/python_alternativa/staging.py::staging_ny(), expresada en SQL.
-- No existía como modelo dbt (ver documentacion/CASO.md sección 7) -- se
-- agrega acá siguiendo el mismo patrón dual bigquery/duckdb del resto.
--
-- A diferencia de las otras 3 fuentes, esta puede tener 0 filas: si se corrió
-- `ingesta/extraer.py --skip-remote` (el camino por defecto documentado en el
-- README, para sandboxes sin red), `extraer.py` deja
-- data/raw/ny_state_surplus/ny_state_surplus.jsonl vacío (no ausente) a
-- propósito -- read_ndjson_objects sobre un archivo vacío devuelve 0 filas
-- sin error, así que no hace falta rama especial acá, igual que
-- staging_ny() en Python.

{% if target.type == 'bigquery' %}

with fuente as (
    select * from {{ source('raw', 'ny_state_surplus') }}
),

tipado as (
    select
        trim(property) as property,
        safe_cast(regexp_replace(auction_date, r'^00(\d{2})-', r'20\1-') as timestamp) as auction_date,
        safe_cast(regexp_replace(minimum_bid, r'[^0-9.\-]', '') as float64) as minimum_bid,
        safe_cast(regexp_replace(final_bid, r'[^0-9.\-]', '') as float64) as final_bid,
        initcap(trim(status)) as status,
        _source
    from fuente
),

dedup as (
    select *,
        row_number() over (partition by property, auction_date order by property) as rn
    from tipado
    qualify rn = 1
)

select property, auction_date, minimum_bid, final_bid, status, _source
from dedup

{% else %}

with fuente as (
    select
        json_extract_string(json, '$.property') as property,
        json_extract_string(json, '$.auction_date') as auction_date_raw,
        json_extract_string(json, '$.minimum_bid') as minimum_bid_raw,
        json_extract_string(json, '$.final_bid') as final_bid_raw,
        json_extract_string(json, '$.status') as status,
        json_extract_string(json, '$._source') as _source
    from read_ndjson_objects('../../data/raw/ny_state_surplus/ny_state_surplus.jsonl')
),

tipado as (
    select
        trim(property) as property,
        try_cast(regexp_replace(auction_date_raw, '^00(\d{2})-', '20\1-') as timestamp) as auction_date,
        try_cast(regexp_replace(minimum_bid_raw, '[^0-9.\-]', '', 'g') as double) as minimum_bid,
        try_cast(regexp_replace(final_bid_raw, '[^0-9.\-]', '', 'g') as double) as final_bid,
        -- DuckDB no tiene initcap() -- title case manual (status es una sola
        -- palabra, p. ej. "sold"/"SOLD" -> "Sold").
        upper(substr(trim(status), 1, 1)) || lower(substr(trim(status), 2)) as status,
        _source
    from fuente
),

dedup as (
    select *,
        row_number() over (partition by property, auction_date order by property) as rn
    from tipado
    qualify rn = 1
)

select property, auction_date, minimum_bid, final_bid, status, _source
from dedup

{% endif %}
