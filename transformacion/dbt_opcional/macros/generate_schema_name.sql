{#
    Solo para el target bigquery: si un modelo define un schema custom (p. ej.
    fct_segmento_co con +schema: consumo), se usa tal cual como nombre de
    dataset -- así queda 'consumo' en vez del comportamiento default de dbt de
    prefijar ('staging_consumo'). Para cualquier otro target (dev/duckdb) se
    ignora el schema custom y se usa target.schema sin modificar -- así el
    target duckdb ya validado (main.stg_*, main.fct_segmento_co) no cambia.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.type == 'bigquery' and custom_schema_name is not none -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.schema }}
    {%- endif -%}
{%- endmacro %}
