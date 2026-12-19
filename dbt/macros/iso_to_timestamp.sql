{% macro iso_to_timestamp(expr) %}
    cast(replace(replace({{ expr }}::varchar, 'T', ' '), 'Z', '') as timestamp)
{% endmacro %}