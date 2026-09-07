{#-
    fact_enrollment — incremental fact, no SCD2 / no bitemporal

    Unlike every dim built so far, this is a plain upsert: materialized
    incremental, unique_key = enrollment_id, incremental_strategy = merge.
    No pre_hooks -- there's no expire/insert dance here, because a fact row
    represents one transaction, not a slowly-changing entity's history.
    dbt's native merge (update on key match, insert if new) is already the
    correct semantic.

    member_key/plan_key/group_key are resolved via point-in-time LEFT JOINs
    against each dimension's valid interval, keyed on effective_date. LEFT,
    not INNER: an unresolved join must surface as a visible problem, not a
    silently dropped row -- reconciliation integrity (this fact table's row
    count should match the source system's transaction count) matters more
    than only ever showing "clean" joins. stg_enrollment deliberately lets
    orphan_member_id rows flow through rather than excluding them at staging,
    specifically so this join -- and the member_key IS NOT NULL test on this
    model -- are what catch the problem, not a silent staging filter.

    Deliberately NOT stored here: is_active, enrollment_duration_days,
    has_enrollment_gap, days_gap. All four are Month 1 columns computed at
    load time and frozen into the row. is_active and enrollment_duration_days
    drift from reality the moment the calendar moves without the row being
    reprocessed -- the same bug dropped from dim_group's is_active.
    has_enrollment_gap/days_gap are worse: they're computed via LAG() over a
    member's OTHER enrollment rows, so a retroactive correction to one
    enrollment can silently invalidate a stored gap flag on a DIFFERENT,
    untouched row that a plain upsert has no way to detect or fix. All four
    belong in a downstream mart, computed fresh against fact_enrollment's
    current state, not stored here.
-#}

{%- set run_ts = "TO_TIMESTAMP_LTZ('" ~ run_started_at.strftime('%Y-%m-%dT%H:%M:%SZ') ~ "')" -%}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'fact_enrollment'),
    '0'
)
{%- endset -%}


{#- ---------- post-hook A: self-register in etl_control ---------- -#}
{%- set hook_register -%}
MERGE INTO {{ target.schema }}.etl_control AS ctl
USING (SELECT 'fact_enrollment' AS model_name) AS s
   ON ctl.model_name = s.model_name
WHEN NOT MATCHED THEN INSERT (model_name, last_load_id, last_run_at, rows_processed)
     VALUES ('fact_enrollment', '0', NULL, NULL)
{%- endset -%}


{#- ---------- post-hook B: advance the load-id bookmark ---------- -#}
{%- set hook_watermark -%}
UPDATE {{ target.schema }}.etl_control
SET
    last_load_id = GREATEST(
        COALESCE(last_load_id, '0'),
        COALESCE((SELECT MAX(src_load_id) FROM {{ this }}), '0')
    ),
    last_run_at    = {{ run_ts }},
    rows_processed = (
        SELECT COUNT(*) FROM {{ this }} WHERE dbt_updated_at = {{ run_ts }}
    )
WHERE model_name = 'fact_enrollment'
{%- endset -%}


{{
    config(
        materialized     = 'incremental',
        unique_key       = 'enrollment_id',
        incremental_strategy = 'merge',
        on_schema_change = 'fail',
        post_hook = [hook_register, hook_watermark]
    )
}}

WITH src AS (

    SELECT *
    FROM {{ ref('stg_enrollment') }}
    WHERE is_valid = TRUE
      AND src_load_id > {{ watermark }}

)

SELECT
    src.enrollment_id,

    dm.member_key,
    dp.plan_key,
    dg.group_key,

    -- Degenerate dimensions -- no dim table, kept as plain attributes on
    -- the fact.
    src.coverage_type,
    src.subscriber_relationship,
    src.relationship_description,
    src.enrollment_source,
    src.segment_id,

    src.effective_date,
    src.termination_date,
    src.transaction_date,

    src.is_retro_enrollment,
    src.is_cobra,
    src.cobra_start_date,
    src.cobra_end_date,
    src.dual_eligible,
    src.aging_out_term_date,

    src.src_load_id,
    {{ run_ts }} AS dbt_updated_at

FROM src

-- member: point-in-time match on the dimension's business-time interval
LEFT JOIN {{ ref('dim_member') }} dm
       ON dm.member_id = src.member_id
      AND src.effective_date BETWEEN dm.valid_from AND COALESCE(dm.valid_to, '9999-12-31')

-- plan: same point-in-time pattern, single-timeline interval
LEFT JOIN {{ ref('dim_plan') }} dp
       ON dp.plan_id = src.plan_id
      AND src.effective_date BETWEEN dp.scd_valid_from AND COALESCE(dp.scd_valid_to, '9999-12-31')

-- group: same point-in-time pattern
LEFT JOIN {{ ref('dim_group') }} dg
       ON dg.group_id = src.group_id
      AND src.effective_date BETWEEN dg.scd_valid_from AND COALESCE(dg.scd_valid_to, '9999-12-31')
