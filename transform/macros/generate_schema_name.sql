{#- 기본 동작은 main_staging 처럼 앞에 프로필 스키마를 붙인다. 지정한 이름만 쓴다. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ target.schema if custom_schema_name is none else custom_schema_name | trim }}
{%- endmacro %}
