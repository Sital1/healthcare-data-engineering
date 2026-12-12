{{ config(severity = 'warn') }}
SELECT
    table_name,
    key_value,
    _dlt_load_id,
    distinct_versions,
    logged_at                                
FROM {{ ref('dq_duplicate_log') }}
WHERE logged_at = (
    SELECT last_run_at
    FROM {{ target.schema }}.etl_control
    WHERE model_name = 'dq_duplicate_log'
)