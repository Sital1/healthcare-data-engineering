{% macro dlt_load_timestamp(column_name="_dlt_load_id") %}
    {#- The epoch-seconds prefix of the dlt load id is a UTC instant. TO_TIMESTAMP_LTZ
        keeps it as an absolute point in time (offset +00:00), so it renders in the
        session / account time zone instead of a naive UTC wall clock. -#}
    TO_TIMESTAMP_LTZ(SPLIT_PART({{ column_name }}, '.', 1)::number)
{% endmacro %}
