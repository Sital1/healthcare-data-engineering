{#-
    fact_pcp_assignment — incremental fact, no SCD2 / no bitemporal

    Same shape as fact_enrollment, for the same reasons: plain upsert
    (materialized incremental, unique_key = assignment_id, merge), no
    pre_hooks -- an assignment is a transaction, not a slowly-changing
    entity, so dbt's native merge is already correct.

    member_key/provider_key resolved via point-in-time LEFT JOIN against
    each dimension's valid interval on effective_date. LEFT, not INNER, for
    the same reconciliation-integrity reason as fact_enrollment:
    stg_pcp_assignment deliberately lets orphan_pcp_id rows flow through
    rather than excluding them at staging, specifically so this join -- and
    the provider_key IS NOT NULL test on this model -- are what catch the
    problem, not a silent staging filter.

    enrollment_id is a degenerate dimension -- carried as a plain attribute,
    not resolved via a join to fact_enrollment. Fact-to-fact joins are
    avoided by design (same reasoning as fact_enrollment's segment_id /
    enrollment_source).
-#}

{%- set run_ts = "TO_TIMESTAMP_LTZ('" ~ run_started_at.strftime('%Y-%m-%dT%H:%M:%SZ') ~ "')" -%}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'fact_pcp_assignment'),
    '0'
)
{%- endset -%}


{#- ---------- post-hook A: self-register in etl_control ---------- -#}
{%- set hook_register -%}
MERGE INTO {{ target.schema }}.etl_control AS ctl
USING (SELECT 'fact_pcp_assignment' AS model_name) AS s
   ON ctl.model_name = s.model_name
WHEN NOT MATCHED THEN INSERT (model_name, last_load_id, last_run_at, rows_processed)
     VALUES ('fact_pcp_assignment', '0', NULL, NULL)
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
WHERE model_name = 'fact_pcp_assignment'
{%- endset -%}


{{
    config(
        materialized     = 'incremental',
        unique_key       = 'assignment_id',
        incremental_strategy = 'merge',
        on_schema_change = 'fail',
        post_hook = [hook_register, hook_watermark]
    )
}}

WITH src AS (

    SELECT *
    FROM {{ ref('stg_pcp_assignment') }}
    WHERE is_valid = TRUE
      AND src_load_id > {{ watermark }}

)

SELECT
    src.assignment_id,

    dm.member_key,
    dp.provider_key,

    -- Degenerate dimension -- carried reference, not a resolved join.
    src.enrollment_id,

    src.assignment_source,
    src.is_active,

    src.effective_date,
    src.termination_date,

    src.src_load_id,
    {{ run_ts }} AS dbt_updated_at

FROM src

-- member: point-in-time match on dim_member's business-time interval
LEFT JOIN {{ ref('dim_member') }} dm
       ON dm.member_id = src.member_id
      AND src.effective_date BETWEEN dm.valid_from AND COALESCE(dm.valid_to, '9999-12-31')

-- provider: point-in-time match, single-timeline interval
LEFT JOIN {{ ref('dim_provider') }} dp
       ON dp.pcp_id = src.pcp_id
      AND src.effective_date BETWEEN dp.scd_valid_from AND COALESCE(dp.scd_valid_to, '9999-12-31')
