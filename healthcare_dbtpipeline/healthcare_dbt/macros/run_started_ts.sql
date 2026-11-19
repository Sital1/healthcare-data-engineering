{#-
    run_started_ts() -- this invocation's start time as a TIMESTAMPTZ literal.

    One timestamp for the whole run: every row a model touches carries it, and
    the hooks and the model body must agree on it (rows_processed counts rows
    WHERE dbt_updated_at = this value).

    Hooks must call this inside {% raw %}...{% endraw %} so it is rendered when
    the hook runs. A hook built with {% set %} is rendered at PARSE time, and
    partial parsing (target/partial_parse.msgpack) reuses that rendering on
    every later run until the model file changes -- the hook then stamps the
    same stale timestamp forever (seen 2026-11-17: system_valid_to stuck at the
    first Postgres build, earlier than the row's own system_valid_from).

    Postgres parses the ISO 8601 'T'/'Z' form directly, so the literal needs
    no conversion function around it.
-#}
{% macro run_started_ts() -%}
TIMESTAMPTZ '{{ run_started_at.strftime("%Y-%m-%dT%H:%M:%SZ") }}'
{%- endmacro %}
