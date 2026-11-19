{#-
    fact_pcp_assignment — incremental fact, no SCD2 / no bitemporal

    Same shape as fact_enrollment, for the same reasons: plain upsert
    (materialized incremental, unique_key = assignment_id, delete+insert), no
    pre_hooks -- an assignment is a transaction, not a slowly-changing
    entity, so dbt's own upsert is already correct.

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

{#- Postgres parses the ISO 8601 'T'/'Z' form directly, so the literal
    needs no conversion function wrapped around it. -#}
{%- set run_ts = run_started_ts() -%}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'fact_pcp_assignment'),
    '0'
)
{%- endset -%}


{#- ---------- post-hook A: self-register in etl_control ----------
    ON CONFLICT rather than MERGE ... WHEN NOT MATCHED: etl_control.model_name
    is the primary key, so the constraint already states the rule. -#}
{%- set hook_register -%}
INSERT INTO {{ target.schema }}.etl_control (model_name, last_load_id, last_run_at, rows_processed)
VALUES ('fact_pcp_assignment', '0', NULL, NULL)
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
WHERE model_name = 'fact_pcp_assignment'
{%- endset -%}


{#- incremental_strategy: delete+insert, not merge. dbt-postgres implements
    it as "DELETE the incoming keys, then INSERT" in one transaction, which is
    exactly the upsert-on-business-key semantic this fact wants, and works on
    every Postgres version (MERGE needs 15+). A corrected transaction replaces
    its own row in place, no fan-out. -#}
{{
    config(
        materialized     = 'incremental',
        unique_key       = 'assignment_id',
        incremental_strategy = 'delete+insert',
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
      AND src.effective_date BETWEEN dm.valid_from AND COALESCE(dm.valid_to, TIMESTAMPTZ '9999-12-31')

-- provider: point-in-time match, single-timeline interval
LEFT JOIN {{ ref('dim_provider') }} dp
       ON dp.pcp_id = src.pcp_id
      AND src.effective_date BETWEEN dp.scd_valid_from AND COALESCE(dp.scd_valid_to, TIMESTAMPTZ '9999-12-31')
