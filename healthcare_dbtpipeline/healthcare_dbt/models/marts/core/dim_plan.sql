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
    DATE against a TIMESTAMP, so effective_date promotes to midnight. Midnight
    is earlier than same-day load time, so it wins the clamp on any effective_
    date that is today or in the past -- v1's scd_valid_from lands at midnight
    rather than the load's actual time of day. An explicit CAST does not
    change this: casting a DATE to TIMESTAMP_NTZ still promotes to midnight,
    so it computes the identical value. The only real residual risk is a
    correction landing at exactly 00:00:00.000000 and producing a zero-width
    interval, which requires a dbt run starting at the literal stroke of
    midnight -- treated as negligible, not defended against.

    "First version" is NOT the same test as "no open row": a plan whose SCD2
    attributes just changed also has no open row (pre-hook A closed it), but
    it has history -- its next version must seed from load time, not
    effective_date. ever_seen (any row ever, open or closed) vs current_dim
    (open row only) is what tells them apart.

    plan_key hashes in src_load_id alongside plan_id/scd_valid_from. Every
    v2+ row in a run shares one run_ts, so scd_valid_from alone isn't
    row-distinct -- two versions for the same plan inserted in a single run
    (a queued replay path would do exactly this) would otherwise collide on
    the same key and one would silently overwrite the other via merge.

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

{%- set run_ts = "TO_TIMESTAMP_LTZ('" ~ run_started_at.strftime('%Y-%m-%dT%H:%M:%SZ') ~ "')" -%}

{%- set scd2_hash_src -%}
MD5(TO_JSON(ARRAY_CONSTRUCT({% for c in scd2_cols %}{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})))
{%- endset -%}

{%- set scd1_hash_src -%}
MD5(TO_JSON(ARRAY_CONSTRUCT({% for c in scd1_cols %}{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})))
{%- endset -%}


{#- ---------- pre-hook A: close SCD2-changed rows ---------- -#}
{#- {% raw %} around the guard: dbt must evaluate is_incremental() at
    hook-exec time, not during {% set %} at parse (always False there, which
    captured the hook empty so it never ran on a real incremental). -#}
{%- set hook_close_scd2 -%}
{% raw %}{% if is_incremental() %}{% endraw %}
UPDATE {{ this }} AS dm
SET
    scd_valid_to   = {{ run_ts }},
    dbt_updated_at = {{ run_ts }}
FROM {% raw %}{{ ref('stg_plans') }}{% endraw %} AS src
WHERE dm.plan_id = src.plan_id
  AND dm.scd_valid_to IS NULL
  AND src.is_valid = TRUE
  AND dm.attr_hash IS DISTINCT FROM MD5(TO_JSON(ARRAY_CONSTRUCT(
        {% for c in scd2_cols %}src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
      )))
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
    scd1_hash      = MD5(TO_JSON(ARRAY_CONSTRUCT(
        {% for c in scd1_cols %}src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
      ))),
    src_load_id    = src.src_load_id,
    dbt_updated_at = {{ run_ts }}
FROM {% raw %}{{ ref('stg_plans') }}{% endraw %} AS src
WHERE dm.plan_id = src.plan_id
  AND dm.scd_valid_to IS NULL
  AND src.is_valid = TRUE
  AND dm.scd1_hash IS DISTINCT FROM MD5(TO_JSON(ARRAY_CONSTRUCT(
        {% for c in scd1_cols %}src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
      )))
{% raw %}{% endif %}{% endraw %}
{%- endset -%}


{#- ---------- post-hook A: self-register in etl_control ---------- -#}
{%- set hook_register -%}
MERGE INTO {{ target.schema }}.etl_control AS ctl
USING (SELECT 'dim_plan' AS model_name) AS s
   ON ctl.model_name = s.model_name
WHEN NOT MATCHED THEN INSERT (model_name, last_load_id, last_run_at, rows_processed)
     VALUES ('dim_plan', '0', NULL, NULL)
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
WHERE model_name = 'dim_plan'
{%- endset -%}


{{
    config(
        materialized     = 'incremental',
        unique_key       = 'plan_key',
        incremental_strategy = 'merge',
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
    CAST(NULL AS TIMESTAMP_LTZ) AS scd_valid_to,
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
    CAST(NULL AS TIMESTAMP_LTZ)    AS scd_valid_to,
    'effective_date'               AS valid_from_source,
    src.src_load_id                AS src_load_id,
    {{ run_ts }}                   AS dbt_updated_at

FROM {{ ref('stg_plans') }} AS src
WHERE src.is_valid = TRUE

{% endif %}
