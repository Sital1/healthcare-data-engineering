{% macro dlt_load_timestamp(column_name="_dlt_load_id") %}
    CAST(SPLIT_PART({{ column_name }}, '.', 1) AS TIMESTAMP)
{% endmacro %}
