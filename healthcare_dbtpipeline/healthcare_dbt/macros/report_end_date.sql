{#-
    report_end_date() -- the last day the reporting marts cover, as a DATE.

    The marts report COMPLETE months only, through the end of the previous
    month. The monthly DAG (healthcare_marts_monthly) passes the boundary
    explicitly, from its schedule, to both `dbt run` and `dbt test`:

        --vars '{"report_end": "2026-11-30"}'

    so a re-run or a backfill of a past month reproduces exactly that month's
    report. Without the var (a by-hand run) it falls back to the last day of
    the month before today.

    Shared by the mart models and assert_marts_reconcile_to_facts, so the
    models and the test can never use different boundaries.
-#}
{% macro report_end_date() -%}
{%- set v = var('report_end', none) -%}
{%- if v -%}
DATE '{{ v }}'
{%- else -%}
(date_trunc('month', CURRENT_DATE::timestamp) - interval '1 day')::date
{%- endif -%}
{%- endmacro %}
