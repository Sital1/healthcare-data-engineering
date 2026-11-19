{#-
    dim_plan — single-time-pair SCD2 plan dimension

    Not bitemporal, unlike dim_member: PLANS has no created_at or updated_at
    at all, so there is no ongoing business-time signal to split from load
    time. One interval (scd_valid_from/scd_valid_to) instead of two, with
    valid_from_source recording where that interval's start actually came
    from -- 'effective_date' on a plan's first version (a real business
    date), 'load_time' on every version after (no better signal exists once
    a plan already has history). Same shape as dim_group, for the same
    reason: PLANS has effective_date even though it has no updated_at.

    scd_valid_from on a first version is LEAST(effective_date, loaded_at), not
    effective_date alone. A future-dated effective_date is a legitimate record
    (a plan filed today, effective next quarter) -- stg_plans deliberately
    does not fail it out via is_valid. But seeding scd_valid_from with a
    future date means any correction arriving before that date closes v1 with
    scd_valid_to < scd_valid_from, an interval that ends before it begins. The
    clamp caps the seed at "no later than when we actually learned about it."

    Accepted edge case, not fixed: LEAST(effective_date, loaded_at) compares a
    date against a timestamptz, so effective_date promotes to midnight in the
    session time zone (America/Chicago -- pinned on the database, see
    warehouse/init/01_schemas.sql). Midnight is earlier than same-day load
    time, so it wins the clamp on any effective_date that is today or in the
    past -- v1's scd_valid_from lands at midnight rather than the load's
    actual time of day. An explicit CAST does not change this: casting a date
    to timestamptz still promotes to midnight, so it computes the identical
    value. The only real residual risk is a correction landing at exactly
    00:00:00.000000 and producing a zero-width interval, which requires a dbt
    run starting at the literal stroke of midnight -- treated as negligible,
    not defended against.

    "First version" is NOT the same test as "no open row": a plan whose SCD2
    attributes just changed also has no open row (pre-hook A closed it), but
    it has history -- its next version must seed from load time, not
    effective_date. ever_seen (any row ever, open or closed) vs current_dim
    (open row only) is what tells them apart.

    plan_key hashes in src_load_id alongside plan_id/scd_valid_from. Every
    v2+ row in a run shares one run_ts, so scd_valid_from alone isn't
    row-distinct -- two versions for the same plan inserted in a single run
    (a queued replay path would do exactly this) would otherwise collide on
    the same key and one would silently overwrite the other on upsert.

    ORDER OF OPERATIONS on an incremental run:
      1. pre-hook A : close SCD2-changed rows (sets scd_valid_to)
      2. pre-hook B : overwrite SCD1 columns on rows still open
      3. model SQL  : insert new versions for plans with no open row
      4. post-hooks : self-register, advance last_load_id
-#}

{%- set scd2_cols = [
    'plan_name', 'metal_tier', 'network_id', 'formulary_id',
    'individual_deductible', 'family_deductible',
    'individual_oop_max', 'family_oop_max',
    'pcp_copay', 'specialist_copay',
    'effective_date', 'termination_date',
    'rx_bin', 'rx_pcn'
] -%}

{%- set scd1_cols = [
    'plan_type', 'hios_plan_id'
] -%}

{#- Postgres parses the ISO 8601 'T'/'Z' form directly, so the literal
    needs no conversion function wrapped around it. -#}
{%- set run_ts = run_started_ts() -%}

{#- Hashes keep NULL distinct from '' -- a plain concat with a placeholder
    string would collide the two. See macros/json_hash.sql. Unqualified here
    because the final SELECT reads from a single CTE. -#}
{%- set scd2_hash_src = json_hash(scd2_cols) -%}
{%- set scd1_hash_src = json_hash(scd1_cols) -%}


{#- ---------- pre-hook A: close SCD2-changed rows ---------- -#}
{#- {% raw %} around the guard: dbt must evaluate is_incremental() at
    hook-exec time, not during {% set %} at parse (always False there, which
    captured the hook empty so it never ran on a real incremental). -#}
{%- set hook_close_scd2 -%}
{% raw %}{% if is_incremental() %}{% endraw %}
UPDATE {{ this }} AS dm
SET
    scd_valid_to   = {% raw %}{{ run_started_ts() }}{% endraw %},
    dbt_updated_at = {% raw %}{{ run_started_ts() }}{% endraw %}
FROM {% raw %}{{ ref('stg_plans') }}{% endraw %} AS src
WHERE dm.plan_id = src.plan_id
  AND dm.scd_valid_to IS NULL
  AND src.is_valid = TRUE
  AND dm.attr_hash IS DISTINCT FROM {{ json_hash(scd2_cols, 'src') }}
{% raw %}{% endif %}{% endraw %}
{%- endset -%}


{#- ---------- pre-hook B: SCD1 overwrite in place ---------- -#}
{%- set hook_update_scd1 -%}
{% raw %}{% if is_incremental() %}{% endraw %}
UPDATE {{ this }} AS dm
SET
{%- for c in scd1_cols %}
    {{ c }} = src.{{ c }},
{%- endfor %}
    scd1_hash      = {{ json_hash(scd1_cols, 'src') }},
    src_load_id    = src.src_load_id,
    dbt_updated_at = {% raw %}{{ run_started_ts() }}{% endraw %}
FROM {% raw %}{{ ref('stg_plans') }}{% endraw %} AS src
WHERE dm.plan_id = src.plan_id
  AND dm.scd_valid_to IS NULL
  AND src.is_valid = TRUE
  AND dm.scd1_hash IS DISTINCT FROM {{ json_hash(scd1_cols, 'src') }}
{% raw %}{% endif %}{% endraw %}
{%- endset -%}


{#- ---------- post-hook A: self-register in etl_control ----------
    ON CONFLICT rather than MERGE ... WHEN NOT MATCHED: etl_control.model_name
    is the primary key, so the constraint already states the rule. -#}
{%- set hook_register -%}
INSERT INTO {{ target.schema }}.etl_control (model_name, last_load_id, last_run_at, rows_processed)
VALUES ('dim_plan', '0', NULL, NULL)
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
WHERE model_name = 'dim_plan'
{%- endset -%}


{#- incremental_strategy: delete+insert, not merge. dbt-postgres implements
    it as "DELETE the incoming keys, then INSERT" in one transaction -- the
    same upsert semantic, and supported on every Postgres version (MERGE
    needs 15+). Every row this model emits is a NEW version with a freshly
    generated surrogate key, so the delete leg normally matches nothing; it
    only earns its keep on a re-run of the same batch, where it is what makes
    the run idempotent. -#}
{{
    config(
        materialized     = 'incremental',
        unique_key       = 'plan_key',
        incremental_strategy = 'delete+insert',
        on_schema_change = 'fail',
        pre_hook  = [hook_close_scd2, hook_update_scd1],
        post_hook = [hook_register, hook_watermark]
    )
}}


{% if is_incremental() %}

WITH src AS (

    -- No watermark filter: the view is already scoped to unprocessed loads.
    SELECT * FROM {{ ref('stg_plans') }} WHERE is_valid = TRUE

),

-- Rows with an open version right now. A plan in here is NOT new -- either
-- unchanged (won't reach this query at all) or SCD1-only (pre-hook B already
-- handled it).
current_dim AS (

    SELECT plan_id
    FROM {{ this }}
    WHERE scd_valid_to IS NULL

),

-- Every plan_id this dimension has EVER produced a row for, open or closed.
-- The distinguishing test for "first version" -- current_dim alone can't
-- tell a brand-new plan from one just closed by pre-hook A.
ever_seen AS (

    SELECT DISTINCT plan_id
    FROM {{ this }}

),

candidates AS (

    SELECT
        src.*,
        (es.plan_id IS NULL) AS is_first_version
    FROM src
    LEFT JOIN current_dim dm ON dm.plan_id = src.plan_id
    LEFT JOIN ever_seen   es ON es.plan_id = src.plan_id
    -- Sole live condition, same shape as dim_group: plans whose SCD2
    -- attributes changed were closed by pre-hook A and have no open row,
    -- landing here alongside genuinely new plans.
    WHERE dm.plan_id IS NULL

),

resolved AS (

    SELECT
        *,
        CASE
            WHEN is_first_version THEN LEAST(effective_date, loaded_at)
            ELSE {{ run_ts }}
        END AS scd_valid_from,
        CASE
            WHEN is_first_version THEN 'effective_date'
            ELSE 'load_time'
        END AS valid_from_source
    FROM candidates

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['plan_id', 'scd_valid_from', 'src_load_id']) }} AS plan_key,
    plan_id,

    {%- for c in scd2_cols %}
    {{ c }},
    {%- endfor %}
    {%- for c in scd1_cols %}
    {{ c }},
    {%- endfor %}

    {{ scd2_hash_src }}         AS attr_hash,
    {{ scd1_hash_src }}         AS scd1_hash,

    scd_valid_from,
    CAST(NULL AS TIMESTAMPTZ) AS scd_valid_to,
    valid_from_source,
    src_load_id,
    {{ run_ts }}                AS dbt_updated_at

FROM resolved

{% else %}

SELECT
    {{ dbt_utils.generate_surrogate_key(['src.plan_id', 'LEAST(src.effective_date, src.loaded_at)', 'src.src_load_id']) }} AS plan_key,
    src.plan_id,

    {%- for c in scd2_cols %}
    src.{{ c }},
    {%- endfor %}
    {%- for c in scd1_cols %}
    src.{{ c }},
    {%- endfor %}

    {{ scd2_hash_src }}            AS attr_hash,
    {{ scd1_hash_src }}            AS scd1_hash,

    LEAST(src.effective_date, src.loaded_at) AS scd_valid_from,
    CAST(NULL AS TIMESTAMPTZ)    AS scd_valid_to,
    'effective_date'               AS valid_from_source,
    src.src_load_id                AS src_load_id,
    {{ run_ts }}                   AS dbt_updated_at

FROM {{ ref('stg_plans') }} AS src
WHERE src.is_valid = TRUE

{% endif %}

-- The Unknown row (plan_key '-1'). Fact rows whose plan_id has no version here
-- point at it instead of carrying a NULL key, so an INNER JOIN never silently
-- drops them and totals still reconcile. Part of the model's own output, so a
-- full refresh writes it. Incremental runs use delete+insert on plan_key,
-- which would insert it again every run, so there it is emitted only if it is
-- not in the table yet. Exclude it when counting: WHERE plan_key <> '-1'.
UNION ALL

SELECT
    '-1'      AS plan_key,
    'UNKNOWN' AS plan_id,

    'Unknown' AS plan_name,
    'Unknown' AS metal_tier,
    NULL      AS network_id,
    NULL      AS formulary_id,
    NULL      AS individual_deductible,
    NULL      AS family_deductible,
    NULL      AS individual_oop_max,
    NULL      AS family_oop_max,
    NULL      AS pcp_copay,
    NULL      AS specialist_copay,
    NULL      AS effective_date,
    NULL      AS termination_date,
    NULL      AS rx_bin,
    NULL      AS rx_pcn,
    'Unknown' AS plan_type,
    NULL      AS hios_plan_id,

    NULL      AS attr_hash,
    NULL      AS scd1_hash,

    TIMESTAMPTZ '1900-01-01T00:00:00Z' AS scd_valid_from,
    NULL                               AS scd_valid_to,
    'unknown'                          AS valid_from_source,
    '0'                                AS src_load_id,
    {{ run_ts }}                         AS dbt_updated_at

{% if is_incremental() %}
WHERE NOT EXISTS (SELECT 1 FROM {{ this }} WHERE plan_key = '-1')
{% endif %}
