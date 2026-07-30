-- Staging de co_transacciones_habi: misma lógica que
-- transformacion/python_alternativa/staging.py::staging_co(), expresada en SQL.
--
-- Dos ramas por target: en duckdb (local) lee directo el parquet de
-- data/raw/; en bigquery lee la external table sobre GCS (ver
-- ingesta/subir_a_gcp.py y models/staging/sources.yml). La lógica de negocio
-- (normalización de ciudad, filtros, dedup) es idéntica en ambas ramas -- solo
-- cambian el FROM y las funciones de cast propias de cada dialecto
-- (try_cast/double en duckdb vs safe_cast/float64 en BigQuery).

{% if target.type == 'bigquery' %}

with fuente as (
    select * from {{ source('raw', 'co_transacciones_habi') }}
),

dedup as (
    select *,
        row_number() over (
            partition by id, ciudad, tipo, area_m2, alcobas, banos, precio_cop, lat, lon, fecha, estado
            order by _ingested_at
        ) as rn
    from fuente
    qualify rn = 1
),

tipado as (
    select
        id,
        case upper(trim(ciudad))
            when 'BOGOTA' then 'BOGOTA'
            when 'BOGOTA D.C.' then 'BOGOTA'
            when 'BOGOTÁ' then 'BOGOTA'
            when 'MEDELLIN' then 'MEDELLIN'
            when 'MEDELLÍN' then 'MEDELLIN'
            when 'CALI' then 'CALI'
            when 'SANTIAGO DE CALI' then 'CALI'
            when 'BARRANQUILLA' then 'BARRANQUILLA'
            when 'B/QUILLA' then 'BARRANQUILLA'
            else upper(trim(ciudad))
        end as ciudad,
        trim(tipo) as tipo,
        safe_cast(area_m2 as float64) as area_m2,
        safe_cast(alcobas as int64) as alcobas,
        safe_cast(banos as int64) as banos,
        safe_cast(precio_cop as float64) as precio_cop,
        safe_cast(lat as float64) as lat,
        safe_cast(lon as float64) as lon,
        safe_cast(fecha as date) as fecha,
        lower(trim(estado)) as estado,
        _source
    from dedup
)

select *
from tipado
where precio_cop is not null
  and precio_cop > 0
  and area_m2 > 0

{% else %}

with fuente as (
    select *
    from read_parquet('../../data/raw/co_transacciones_habi/co_transacciones_habi.parquet')
),

-- 1) duplicados exactos: se queda con 1 fila por combinación de negocio
dedup as (
    select *,
        row_number() over (
            partition by id, ciudad, tipo, area_m2, alcobas, banos, precio_cop, lat, lon, fecha, estado
            order by _ingested_at
        ) as rn
    from fuente
    qualify rn = 1
),

tipado as (
    select
        id,
        -- normalización de ciudad: 11 variantes de texto -> 4 ciudades reales
        case upper(trim(ciudad))
            when 'BOGOTA' then 'BOGOTA'
            when 'BOGOTA D.C.' then 'BOGOTA'
            when 'BOGOTÁ' then 'BOGOTA'
            when 'MEDELLIN' then 'MEDELLIN'
            when 'MEDELLÍN' then 'MEDELLIN'
            when 'CALI' then 'CALI'
            when 'SANTIAGO DE CALI' then 'CALI'
            when 'BARRANQUILLA' then 'BARRANQUILLA'
            when 'B/QUILLA' then 'BARRANQUILLA'
            else upper(trim(ciudad))
        end as ciudad,
        trim(tipo) as tipo,
        try_cast(area_m2 as double) as area_m2,
        try_cast(alcobas as integer) as alcobas,
        try_cast(banos as integer) as banos,
        try_cast(precio_cop as double) as precio_cop,
        try_cast(lat as double) as lat,
        try_cast(lon as double) as lon,
        try_cast(fecha as date) as fecha,
        lower(trim(estado)) as estado,
        _source
    from dedup
)

select *
from tipado
where precio_cop is not null      -- 2) nulos en precio: se descartan (no se imputa)
  and precio_cop > 0               -- 3) rangos válidos
  and area_m2 > 0

{% endif %}
