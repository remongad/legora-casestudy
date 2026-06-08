{#
  Use the custom schema name verbatim (staging, marts) instead of dbt's default
  of prefixing it with the target schema (main_staging, main_marts). Keeps the
  warehouse layout clean and readable for analysts and the AI catalog layer.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
