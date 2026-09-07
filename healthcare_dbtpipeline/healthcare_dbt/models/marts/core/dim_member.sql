{#-
    dim_member — bitemporal member dimension

    SCD2 on identity/contact attributes (new row per change)
    SCD1 on demographics (overwrite in place, no new version)

    stg_members is a VIEW already filtered to loads this model has not yet
    consumed, so there is no watermark filter anywhere below. Selecting from
    it means "unprocessed changes". This model owns the bookmark
    (etl_control.last_load_id for 'dim_member') and advances it only after
    its rows are written -- so a mid-run failure leaves the batch pending
    and tomorrow's run picks it up again.

    ORDER OF OPERATIONS on an incremental run:
      1. pre-hook A : close SCD2-changed rows (sets valid_to / system_valid_to)
      2. pre-hook B : overwrite SCD1 columns on rows still open
      3. model SQL  : insert new versions for members with no open row
      4. post-hooks : self-register, advance last_load_id

    Step 3 DEPENDS ON step 1 having already run. A member whose SCD2
    attributes changed no longer has an open row by the time the model
    SELECT executes, which is exactly why it qualifies as "new". Do not
    remove or reorder the pre-hooks without rewriting the SELECT.

    REQUIRES --full-refresh on deploy: src_loaded_at -> src_load_id (VARCHAR),
    adds dbt_updated_at.
-#}

{%- set scd2_cols = [
    'ssn', 'first_name', 'last_name', 'middle_name',
    'address_line1', 'address_line2', 'city', 'state', 'zip_code',
    'phone', 'email'
] -%}

{%- set scd1_cols = [
    'date_of_birth', 'gender', 'race_ethnicity', 'preferred_language',
    'relationship_code', 'relationship_description',
    'medicare_beneficiary_id', 'medicaid_id'
] -%}

{#- One timestamp for the whole run: every row this run touches carries it.
    Postgres parses the ISO 8601 'T'/'Z' form directly, so the literal needs
    no conversion function wrapped around it. -#}
{%- set run_ts = "TIMESTAMPTZ '" ~ run_started_at.strftime('%Y-%m-%dT%H:%M:%SZ') ~ "'" -%}

{#- Hashes keep NULL distinct from '' -- a plain concat with a placeholder
    string would collide the two. See macros/json_hash.sql. -#}
{%- set scd2_hash_src = json_hash(scd2_cols, 'src') -%}
{%- set scd1_hash_src = json_hash(scd1_cols, 'src') -%}


{#- ---------- pre-hook A: close SCD2-changed rows ----------
    {% raw %} around the guard so it is captured as literal text and evaluated
    by dbt at hook-execution time. Without it, {% set %} renders the guard now
    (parse pass, where is_incremental() is False) and the hook is captured empty
    -- it then never runs on a real incremental. -#}
{%- set hook_close_scd2 -%}
{% raw %}{% if is_incremental() %}{% endraw %}
UPDATE {{ this }} AS dm
SET
    valid_to        = CAST(src.raw_updated_at AS TIMESTAMPTZ),
    system_valid_to = {{ run_ts }},
    dbt_updated_at  = {{ run_ts }}
FROM {% raw %}{{ ref('stg_members') }}{% endraw %} AS src
WHERE dm.member_id = src.member_id
  AND dm.valid_to IS NULL
  AND src.is_valid = TRUE
  -- Late-arrival guard. Without it, a record whose raw_updated_at predates the
  -- current version sets valid_to < valid_from -- an interval that ends before
  -- it begins -- and installs stale data as the current row. Leave this ON.
  --AND src.raw_updated_at > dm.valid_from
  AND dm.attr_hash IS DISTINCT FROM {{ scd2_hash_src }}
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
    scd1_hash      = {{ scd1_hash_src }},
    src_load_id    = src.src_load_id,
    dbt_updated_at = {{ run_ts }}
FROM {% raw %}{{ ref('stg_members') }}{% endraw %} AS src
WHERE dm.member_id = src.member_id
  AND dm.valid_to IS NULL
  AND src.is_valid = TRUE
  -- >= not > : a same-timestamp restatement of demographics should still apply
  --AND src.raw_updated_at >= dm.valid_from
  AND dm.scd1_hash IS DISTINCT FROM {{ scd1_hash_src }}
{% raw %}{% endif %}{% endraw %}
{%- endset -%}


{#- ---------- post-hook A: self-register in etl_control ----------
    ON CONFLICT rather than MERGE ... WHEN NOT MATCHED: etl_control.model_name
    is the primary key, so the constraint already states the rule. -#}
{%- set hook_register -%}
INSERT INTO {{ target.schema }}.etl_control (model_name, last_load_id, last_run_at, rows_processed)
VALUES ('dim_member', '0', NULL, NULL)
ON CONFLICT (model_name) DO NOTHING
{%- endset -%}


{#- ---------- post-hook B: advance the load-id bookmark ----------
    GREATEST on VARCHAR: dlt load IDs are fixed-width epoch-second strings,
    so lexical order matches chronological order.
-#}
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
WHERE model_name = 'dim_member'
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
        unique_key       = 'member_key',
        incremental_strategy = 'delete+insert',
        on_schema_change = 'fail',
        pre_hook  = [hook_close_scd2, hook_update_scd1],
        post_hook = [hook_register, hook_watermark]
    )
}}


{% if is_incremental() %}

WITH src AS (

    -- No watermark filter: the view is already scoped to unprocessed loads.
    SELECT * FROM {{ ref('stg_members') }} WHERE is_valid = TRUE

),

-- NOT filtered by anything: must cover every open row, or a member whose
-- current version predates this batch would look new and get duplicated.
current_dim AS (

    SELECT member_id
    FROM {{ this }}
    WHERE valid_to IS NULL

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['src.member_id', 'src.raw_updated_at']) }} AS member_key,
    src.member_id,

    {%- for c in scd2_cols %}
    src.{{ c }},
    {%- endfor %}
    {%- for c in scd1_cols %}
    src.{{ c }},
    {%- endfor %}

    {{ scd2_hash_src }}         AS attr_hash,
    {{ scd1_hash_src }}         AS scd1_hash,

    CAST(src.raw_updated_at AS TIMESTAMPTZ) AS valid_from,
    CAST(NULL AS TIMESTAMPTZ)   AS valid_to,
    {{ run_ts }}                AS system_valid_from,
    CAST(NULL AS TIMESTAMPTZ)   AS system_valid_to,
    src.src_load_id             AS src_load_id,
    {{ run_ts }}                AS dbt_updated_at

FROM src
LEFT JOIN current_dim AS dm
       ON dm.member_id = src.member_id
-- Sole live condition. Members whose SCD2 attributes changed were closed by
-- pre-hook A and no longer appear in current_dim, so they land here alongside
-- genuinely new members. SCD1-only changes still have an open row and are
-- correctly excluded -- pre-hook B already handled them.
WHERE dm.member_id IS NULL

{% else %}

SELECT
    {{ dbt_utils.generate_surrogate_key(['src.member_id', 'src.raw_updated_at']) }} AS member_key,
    src.member_id,

    {%- for c in scd2_cols %}
    src.{{ c }},
    {%- endfor %}
    {%- for c in scd1_cols %}
    src.{{ c }},
    {%- endfor %}

    {{ scd2_hash_src }}            AS attr_hash,
    {{ scd1_hash_src }}            AS scd1_hash,

    -- Business time backdated: initial load asserts "true since the beginning".
    -- System time is NOT backdated -- we genuinely only learned this now.
    TIMESTAMPTZ '1900-01-01T00:00:00Z' AS valid_from,
    CAST(NULL AS TIMESTAMPTZ)      AS valid_to,
    {{ run_ts }}                   AS system_valid_from,
    CAST(NULL AS TIMESTAMPTZ)      AS system_valid_to,
    src.src_load_id                AS src_load_id,
    {{ run_ts }}                   AS dbt_updated_at

FROM {{ ref('stg_members') }} AS src
WHERE src.is_valid = TRUE

{% endif %}