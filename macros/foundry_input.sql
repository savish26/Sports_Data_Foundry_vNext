{% macro foundry_input(table) %}
    {% set mode = var('input_mode', 'bronze') %}
    {% if mode == 'bronze' %}
        {{ return(source('bronze', table)) }}
    {% elif mode == 'fixture' %}
        {{ return(ref(table)) }}
    {% else %}
        {{ exceptions.raise_compiler_error("input_mode must be bronze or fixture") }}
    {% endif %}
{% endmacro %}
