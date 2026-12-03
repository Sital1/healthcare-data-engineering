{#- Bookmark in etl_control ('dq_duplicate_log'): the newest completed load
    already SCANNED, whether or not it had conflicts, so clean loads are never
    re-read. Safe to take MAX(load_id) after the scan because the
    healthcare_warehouse pool never runs ingest and dbt at the same time. -#}

{#- post-hook A: create this model's etl_control row on its first run -#}
{%- set hook_register -%}
INSERT INTO {{ target.schema }}.etl_control (model_name, last_load_id, last_run_at, rows_processed)
VALUES ('dq_duplicate_log', '0', NULL, NULL)
ON CONFLICT (model_name) DO NOTHING
{%- endset -%}

{#- post-hook B: advance to the newest completed load. run_started_ts() and
    source() are wrapped in raw so they render when the hook runs, not at
    parse time. -#}
{%- set hook_watermark -%}
UPDATE {{ target.schema }}.etl_control
SET
    last_load_id = GREATEST(
        COALESCE(last_load_id, '0'),
        COALESCE((SELECT MAX(load_id) FROM {% raw %}{{ source('healthcare_raw', '_dlt_loads') }}{% endraw %} WHERE status = 0), '0')
    ),
    last_run_at    = {% raw %}{{ run_started_ts() }}{% endraw %},
    rows_processed = (
        SELECT COUNT(*) FROM {{ this }} WHERE logged_at = {% raw %}{{ run_started_ts() }}{% endraw %}
    )
WHERE model_name = 'dq_duplicate_log'
{%- endset -%}

{{ config(
    materialized = 'incremental',
    post_hook    = [hook_register, hook_watermark]
) }}

{% set tables = [
    ('enrollment','enrollment_id'),
    ('plans','plan_id'),
    ('groups','group_id'),
    ('premium_billing','billing_id'),
    ('pcp_assignment','assignment_id'),
    ('pcp_reference','pcp_id')
] %}

{#- Every run: only loads dlt finished writing (status = 0), so a load still
    being written is never half-logged and then skipped. Incremental runs:
    only loads after the etl_control bookmark. A --full-refresh ignores the
    bookmark and rescans everything, so the rebuilt log is complete. -#}
{%- set load_filter -%}
    _dlt_load_id IN (
        SELECT load_id
        FROM {{ source('healthcare_raw', '_dlt_loads') }}
        WHERE status = 0
    )
    {% if is_incremental() %}
    AND _dlt_load_id > COALESCE(
        (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'dq_duplicate_log'),
        '0'
    )
    {% endif %}
{%- endset -%}

{%for tbl,key in tables %}
    SELECT
    '{{tbl}}' AS table_name,
    {{ key }}::text AS key_value,
    _dlt_load_id,
    COUNT(DISTINCT to_jsonb(r) - '_dlt_id') AS distinct_versions,
    {{ run_started_ts() }} AS logged_at
        FROM {{ source('healthcare_raw', tbl) }}  AS r
        WHERE {{ load_filter }}
    GROUP BY _dlt_load_id, {{ key }}
    HAVING COUNT(DISTINCT to_jsonb(r) - '_dlt_id') > 1
    {% if not loop.last %} union all {% endif %}
{% endfor %}

union all

select
    'members' AS table_name,
    (member_id || '|' || updated_at)::text AS key_value,
    _dlt_load_id,
    COUNT(DISTINCT to_jsonb(r) - '_dlt_id') AS distinct_versions,
    {{ run_started_ts() }} AS logged_at
FROM {{ source('healthcare_raw', 'members') }}  AS r
WHERE {{ load_filter }}
GROUP BY _dlt_load_id, member_id,updated_at
HAVING COUNT(DISTINCT to_jsonb(r) - '_dlt_id') > 1
