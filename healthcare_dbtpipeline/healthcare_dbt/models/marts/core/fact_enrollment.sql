{#-
    fact_enrollment — incremental fact, no SCD2 / no bitemporal

    Unlike every dim built so far, this is a plain upsert: materialized
    incremental, unique_key = enrollment_id, delete+insert.
    No expire/insert dance here, because a fact row represents one
    transaction, not a slowly-changing entity's history. dbt's own upsert
    (replace the row for a key that comes back, insert it if it is new) is
    already the correct semantic. The one pre-hook only re-points member_key
    when dim_member has rebuilt a member's timeline (hook_repoint_member);
    member_id is stored on the row so that lookup can be repeated.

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

{#- Postgres parses the ISO 8601 'T'/'Z' form directly, so the literal
    needs no conversion function wrapped around it. -#}
{%- set run_ts = run_started_ts() -%}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'fact_enrollment'),
    '0'
)
{%- endset -%}


{#- ---------- pre-hook: re-point member_key at the right dim_member version ----------
    dim_member rebuilds a member's whole timeline whenever anything about them
    changes. A late, backdated change can shorten an existing version (it now
    ends earlier) or replace one, so a row loaded here earlier can point at a
    version that no longer covers its effective_date. This looks every row's key up
    again on its own date and fixes only the rows that disagree; correct rows
    are not touched. Checks the whole table, so it also heals rows left wrong
    by an earlier run that failed between dim_member and this model.
    A row on the Unknown member ('-1') whose member now exists is moved to
    the real key the same way; a true orphan has no match and stays on '-1'.
    Runs before the batch upsert below, which resolves new rows in its join. -#}
{%- set hook_repoint_member -%}
{% raw %}{% if is_incremental() %}{% endraw %}
UPDATE {{ this }} AS f
SET
    member_key     = dm.member_key,
    dbt_updated_at = {% raw %}{{ run_started_ts() }}{% endraw %}
FROM {% raw %}{{ ref('dim_member') }}{% endraw %} AS dm
WHERE dm.member_id = f.member_id
  AND f.effective_date BETWEEN dm.valid_from AND COALESCE(dm.valid_to, DATE '9999-12-31')
  AND f.member_key IS DISTINCT FROM dm.member_key
{% raw %}{% endif %}{% endraw %}
{%- endset -%}


{#- ---------- pre-hook: no NULL dimension keys ----------
    Rows that still have no matching dimension row (after the member re-point
    above) point at that dimension's Unknown row ('-1') instead of NULL.
    New rows already get '-1' from the COALESCEs in the main query; this
    covers rows loaded before the Unknown rows existed, so no full refresh is
    needed to switch over. Only member_key has a re-point hook: the facts do
    not store plan_id / group_id / pcp_id, so a row on '-1' for those keys
    stays there (fine while plans, groups and providers are reference data
    that load before the facts). -#}
{%- set hook_unknown_member -%}
{% raw %}{% if is_incremental() %}{% endraw %}
UPDATE {{ this }}
SET
    member_key     = COALESCE(member_key, '-1'),
    plan_key       = COALESCE(plan_key, '-1'),
    group_key      = COALESCE(group_key, '-1'),
    dbt_updated_at = {% raw %}{{ run_started_ts() }}{% endraw %}
WHERE member_key IS NULL
   OR plan_key IS NULL
   OR group_key IS NULL
{% raw %}{% endif %}{% endraw %}
{%- endset -%}


{#- ---------- post-hook A: self-register in etl_control ----------
    ON CONFLICT rather than MERGE ... WHEN NOT MATCHED: etl_control.model_name
    is the primary key, so the constraint already states the rule. -#}
{%- set hook_register -%}
INSERT INTO {{ target.schema }}.etl_control (model_name, last_load_id, last_run_at, rows_processed)
VALUES ('fact_enrollment', '0', NULL, NULL)
ON CONFLICT (model_name) DO NOTHING
{%- endset -%}


{#- ---------- post-hook B: advance the load-id bookmark ---------- -#}
{%- set hook_watermark -%}
UPDATE {{ target.schema }}.etl_control
SET
    last_load_id = GREATEST(
        COALESCE(last_load_id, '0'),
        COALESCE((SELECT MAX(src_load_id) FROM {{ this }}), '0')
    ),
    last_run_at    = {% raw %}{{ run_started_ts() }}{% endraw %},
    rows_processed = (
        SELECT COUNT(*) FROM {{ this }} WHERE dbt_updated_at = {% raw %}{{ run_started_ts() }}{% endraw %}
    )
WHERE model_name = 'fact_enrollment'
{%- endset -%}


{#- incremental_strategy: delete+insert, not merge. dbt-postgres implements
    it as "DELETE the incoming keys, then INSERT" in one transaction, which is
    exactly the upsert-on-business-key semantic this fact wants, and works on
    every Postgres version (MERGE needs 15+). A corrected transaction replaces
    its own row in place, no fan-out. -#}
{{
    config(
        materialized     = 'incremental',
        unique_key       = 'enrollment_id',
        incremental_strategy = 'delete+insert',
        on_schema_change = 'fail',
        pre_hook  = [hook_repoint_member, hook_unknown_member],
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

    src.member_id,
    COALESCE(dm.member_key, '-1')  AS member_key,   -- '-1' = dim_member's Unknown row
    COALESCE(dp.plan_key, '-1')    AS plan_key,     -- '-1' = dim_plan's Unknown row
    COALESCE(dg.group_key, '-1')   AS group_key,    -- '-1' = dim_group's Unknown row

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
      AND src.effective_date BETWEEN dm.valid_from AND COALESCE(dm.valid_to, DATE '9999-12-31')

-- plan: same point-in-time pattern, single-timeline interval
LEFT JOIN {{ ref('dim_plan') }} dp
       ON dp.plan_id = src.plan_id
      AND src.effective_date BETWEEN dp.scd_valid_from AND COALESCE(dp.scd_valid_to, TIMESTAMPTZ '9999-12-31')

-- group: same point-in-time pattern
LEFT JOIN {{ ref('dim_group') }} dg
       ON dg.group_id = src.group_id
      AND src.effective_date BETWEEN dg.scd_valid_from AND COALESCE(dg.scd_valid_to, TIMESTAMPTZ '9999-12-31')
