-- Staging de usa_transactions: misma lógica que
-- transformacion/python_alternativa/staging.py::staging_usa(), expresada en SQL.
--
-- En bigquery lee la external table (ver ingesta/subir_a_gcp.py): se creó con
-- esquema explícito forzando todo a STRING -- si se dejaba autodetectar,
-- BigQuery infiere transaction_date como DATE y "corrige" el año corrupto de
-- forma incorrecta ('0024-06-18' -> año 24, no 2024), igual que el mismo
-- problema documentado abajo para el target duckdb con read_json_auto.
--
-- En duckdb se lee con read_ndjson_objects (columna 'json' cruda) en vez de
-- read_json_auto por la misma razón: la inferencia automática de tipos de
-- DuckDB tiene la misma trampa.

{% if target.type == 'bigquery' %}

with fuente as (
    select
        transaction_id,
        authority.name as authority_name,
        property.state as state,
        property.type as property_type,
        property.fair_market_value as fair_market_value_raw,
        transaction_type,
        transaction_date as transaction_date_raw,
        lease_rate as lease_rate_raw,
        sale_price as sale_price_raw,
        _source
    from {{ source('raw', 'usa_transactions') }}
),

tipado as (
    select
        transaction_id,
        authority_name,
        state,
        property_type,
        -- ~30% de los registros traen fair_market_value como texto con separador
        -- de miles ("288,158"); se quita la coma antes de castear, sin descartar filas.
        safe_cast(replace(fair_market_value_raw, ',', '') as float64) as fair_market_value,
        transaction_type,
        -- año corrupto (falta el '2' inicial, p. ej. '0024-01-01'): misma regla
        -- explícita que en duckdb y en Python (_fix_corrupted_year).
        safe_cast(regexp_replace(transaction_date_raw, r'^00(\d{2})-', r'20\1-') as timestamp) as transaction_date,
        safe_cast(lease_rate_raw as float64) as lease_rate,
        safe_cast(sale_price_raw as float64) as sale_price,
        _source
    from fuente
),

dedup as (
    select *,
        row_number() over (partition by transaction_id order by transaction_id) as rn
    from tipado
    qualify rn = 1
)

select
    transaction_id, authority_name, state, property_type, fair_market_value,
    transaction_type, transaction_date, lease_rate, sale_price, _source
from dedup

{% else %}

with fuente as (
    select
        json_extract_string(json, '$.transaction_id') as transaction_id,
        json_extract_string(json, '$.authority.name') as authority_name,
        json_extract_string(json, '$.property.state') as state,
        json_extract_string(json, '$.property.type') as property_type,
        json_extract_string(json, '$.property.fair_market_value') as fair_market_value_raw,
        json_extract_string(json, '$.transaction_type') as transaction_type,
        json_extract_string(json, '$.transaction_date') as transaction_date_raw,
        json_extract_string(json, '$.lease_rate') as lease_rate_raw,
        json_extract_string(json, '$.sale_price') as sale_price_raw,
        json_extract_string(json, '$._source') as _source
    from read_ndjson_objects('../../data/raw/usa_transactions/usa_transactions.jsonl')
),

tipado as (
    select
        transaction_id,
        authority_name,
        state,
        property_type,
        try_cast(replace(fair_market_value_raw, ',', '') as double) as fair_market_value,
        transaction_type,
        try_cast(regexp_replace(transaction_date_raw, '^00(\d{2})-', '20\1-') as timestamp) as transaction_date,
        try_cast(lease_rate_raw as double) as lease_rate,
        try_cast(sale_price_raw as double) as sale_price,
        _source
    from fuente
),

dedup as (
    select *,
        row_number() over (partition by transaction_id order by transaction_id) as rn
    from tipado
    qualify rn = 1
)

select
    transaction_id, authority_name, state, property_type, fair_market_value,
    transaction_type, transaction_date, lease_rate, sale_price, _source
from dedup

{% endif %}
