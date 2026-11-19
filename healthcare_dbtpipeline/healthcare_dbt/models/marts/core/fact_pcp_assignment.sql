{#-
    fact_pcp_assignment — incremental fact, no SCD2 / no bitemporal

    Same shape as fact_enrollment, for the same reasons: plain upsert
    (materialized incremental, unique_key = assignment_id, delete+insert). An
    assignment is a transaction, not a slowly-changing entity, so dbt's own
    upsert is already correct; the one pre-hook only re-points member_key
    when dim_member has rebuilt a member's timeline (see fact_enrollment).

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
    provider_key   = COALESCE(provider_key, '-1'),
    dbt_updated_at = {% raw %}{{ run_started_ts() }}{% endraw %}
WHERE member_key IS NULL
   OR provider_key IS NULL
{% raw %}{% endif %}{% endraw %}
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
        pre_hook  = [hook_repoint_member, hook_unknown_member],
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

    src.member_id,
    COALESCE(dm.member_key, '-1')  AS member_key,   -- '-1' = dim_member's Unknown row
    COALESCE(dp.provider_key, '-1') AS provider_key, -- '-1' = dim_provider's Unknown row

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
      AND src.effective_date BETWEEN dm.valid_from AND COALESCE(dm.valid_to, DATE '9999-12-31')

-- provider: point-in-time match, single-timeline interval
LEFT JOIN {{ ref('dim_provider') }} dp
       ON dp.pcp_id = src.pcp_id
      AND src.effective_date BETWEEN dp.scd_valid_from AND COALESCE(dp.scd_valid_to, TIMESTAMPTZ '9999-12-31')
