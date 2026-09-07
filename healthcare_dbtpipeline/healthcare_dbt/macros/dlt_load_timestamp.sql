{% macro dlt_load_timestamp(column_name="_dlt_load_id") %}
    {#- The epoch-seconds prefix of the dlt load id is a UTC instant.
        to_timestamp() returns timestamptz, so the value stays an absolute
        point in time and renders in the session time zone (pinned to
        America/Chicago on the database -- see warehouse/init/01_schemas.sql)
        rather than as a naive UTC wall clock.

        Postgres equivalent of the old TO_TIMESTAMP_LTZ(...::number). Note
        to_timestamp takes a double, not a numeric. -#}
    to_timestamp(split_part({{ column_name }}, '.', 1)::double precision)
{% endmacro %}
