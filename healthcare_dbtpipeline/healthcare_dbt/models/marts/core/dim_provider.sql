{#-
    dim_provider — single-time-pair SCD2 provider dimension

    Not bitemporal, same family as dim_group/dim_plan. Simpler than both:
    PCP_REFERENCE has no timestamp field of any kind, not even effective_date,
    so there is no business date to seed a first version with at all. v1 uses
    the plain '1900-01-01' sentinel (same as dim_member) instead of a LEAST
    clamp -- there's nothing to clamp against. Needed for the same reason it
    was needed there: a future fact_pcp_assignment point-in-time join against
    historical assignment dates would NULL out if v1 were seeded at load time
    instead.

    valid_from_source is 'sentinel' | 'load_time' here, not 'effective_date' |
    'load_time' -- kept for interface consistency with dim_group/dim_plan
    (same column, same meaning: was this row's start date a real signal or a
    fallback), even though 'sentinel' and is_first_version always coincide.

    "First version" is NOT the same test as "no open row": a provider whose
    SCD2 attributes just changed also has no open row (pre-hook A closed it),
    but it has history -- its next version must seed from load time, not the
    sentinel. ever_seen (any row ever, open or closed) vs current_dim (open
    row only) is what tells them apart.

    provider_key hashes in src_load_id alongside pcp_id/scd_valid_from --
    every v2+ row in a run shares one run_ts, so scd_valid_from alone isn't
    row-distinct. Same collision risk dim_group/dim_plan guard against.

    ORDER OF OPERATIONS on an incremental run:
      1. pre-hook A : close SCD2-changed rows (sets scd_valid_to)
      2. pre-hook B : overwrite SCD1 columns on rows still open
      3. model SQL  : insert new versions for providers with no open row
      4. post-hooks : self-register, advance last_load_id
-#}

{%- set scd2_cols = [
    'npi', 'first_name', 'last_name', 'specialty', 'group_practice',
    'address', 'state', 'panel_capacity'
] -%}

{%- set scd1_cols = [
    'accepting_new_patients'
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
FROM {% raw %}{{ ref('stg_providers') }}{% endraw %} AS src
WHERE dm.pcp_id = src.pcp_id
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
FROM {% raw %}{{ ref('stg_providers') }}{% endraw %} AS src
WHERE dm.pcp_id = src.pcp_id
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
VALUES ('dim_provider', '0', NULL, NULL)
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
WHERE model_name = 'dim_provider'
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
        unique_key       = 'provider_key',
        incremental_strategy = 'delete+insert',
        on_schema_change = 'fail',
        pre_hook  = [hook_close_scd2, hook_update_scd1],
        post_hook = [hook_register, hook_watermark]
    )
}}


{% if is_incremental() %}

WITH src AS (

    -- No watermark filter: the view is already scoped to unprocessed loads.
    SELECT * FROM {{ ref('stg_providers') }} WHERE is_valid = TRUE

),

current_dim AS (

    SELECT pcp_id
    FROM {{ this }}
    WHERE scd_valid_to IS NULL

),

ever_seen AS (

    SELECT DISTINCT pcp_id
    FROM {{ this }}

),

candidates AS (

    SELECT
        src.*,
        (es.pcp_id IS NULL) AS is_first_version
    FROM src
    LEFT JOIN current_dim dm ON dm.pcp_id = src.pcp_id
    LEFT JOIN ever_seen   es ON es.pcp_id = src.pcp_id
    WHERE dm.pcp_id IS NULL

),

resolved AS (

    SELECT
        *,
        CASE
            WHEN is_first_version THEN TIMESTAMPTZ '1900-01-01T00:00:00Z'
            ELSE {{ run_ts }}
        END AS scd_valid_from,
        CASE
            WHEN is_first_version THEN 'sentinel'
            ELSE 'load_time'
        END AS valid_from_source
    FROM candidates

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['pcp_id', 'scd_valid_from', 'src_load_id']) }} AS provider_key,
    pcp_id,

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
    {{ dbt_utils.generate_surrogate_key(['src.pcp_id', "TIMESTAMPTZ '1900-01-01T00:00:00Z'", 'src.src_load_id']) }} AS provider_key,
    src.pcp_id,

    {%- for c in scd2_cols %}
    src.{{ c }},
    {%- endfor %}
    {%- for c in scd1_cols %}
    src.{{ c }},
    {%- endfor %}

    {{ scd2_hash_src }}            AS attr_hash,
    {{ scd1_hash_src }}            AS scd1_hash,

    TIMESTAMPTZ '1900-01-01T00:00:00Z' AS scd_valid_from,
    CAST(NULL AS TIMESTAMPTZ)    AS scd_valid_to,
    'sentinel'                     AS valid_from_source,
    src.src_load_id                AS src_load_id,
    {{ run_ts }}                   AS dbt_updated_at

FROM {{ ref('stg_providers') }} AS src
WHERE src.is_valid = TRUE

{% endif %}

-- The Unknown row (provider_key '-1'). Fact rows whose pcp_id has no version here
-- point at it instead of carrying a NULL key, so an INNER JOIN never silently
-- drops them and totals still reconcile. Part of the model's own output, so a
-- full refresh writes it. Incremental runs use delete+insert on provider_key,
-- which would insert it again every run, so there it is emitted only if it is
-- not in the table yet. Exclude it when counting: WHERE provider_key <> '-1'.
UNION ALL

SELECT
    '-1'      AS provider_key,
    'UNKNOWN' AS pcp_id,

    NULL      AS npi,
    'Unknown' AS first_name,
    'Unknown' AS last_name,
    'Unknown' AS specialty,
    'Unknown' AS group_practice,
    NULL      AS address,
    NULL      AS state,
    NULL      AS panel_capacity,
    NULL      AS accepting_new_patients,

    NULL      AS attr_hash,
    NULL      AS scd1_hash,

    TIMESTAMPTZ '1900-01-01T00:00:00Z' AS scd_valid_from,
    NULL                               AS scd_valid_to,
    'unknown'                          AS valid_from_source,
    '0'                                AS src_load_id,
    {{ run_ts }}                         AS dbt_updated_at

{% if is_incremental() %}
WHERE NOT EXISTS (SELECT 1 FROM {{ this }} WHERE provider_key = '-1')
{% endif %}
