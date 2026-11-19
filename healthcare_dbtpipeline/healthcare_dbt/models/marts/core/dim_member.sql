{#-
    dim_member — member dimension
    SCD2 on identity/contact (new version per change), SCD1 on demographics
    (latest value on every version).

    HOW A RUN WORKS
    stg_members returns the FULL history (every version) of each member who
    has an unprocessed change. For those members this model rebuilds the whole
    timeline from scratch, ordered by BUSINESS date (updated_at), not by
    arrival, and replaces their rows (delete+insert on member_id). A late,
    backdated change simply sorts into its place; there is no special case for
    it, and the same raw data always produces the same timeline.

    VERSIONS ARE DATE-GRAIN, valid_to INCLUSIVE
      valid_from = first day the version was true ('1900-01-01' for a
                   member's first version: facts reach back further than the
                   first recorded change)
      valid_to   = last day it was true = next version's valid_from - 1
                   NULL = current version
    Point-in-time lookups use BETWEEN valid_from AND COALESCE(valid_to, '9999-12-31').
    Several changes on one day collapse to the last one of that day (a
    one-day version is the smallest inclusive dates can express).

    SCD1 columns carry the member's LATEST values (by updated_at) on every
    version, so history never shows a stale birth date or language.

    One extra row, member_key '-1' / member_id 'UNKNOWN', is the Unknown
    member that unresolved fact rows point at (see the end of the file).

    REQUIRES --full-refresh with the bookmark at '0' on deploy (types and key
    changed; see stg_members for why the bookmark matters on a rebuild).
-#}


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
    so lexical order matches chronological order. run_started_ts() sits inside
    {% raw %} so it is filled in when the hook runs, not when dbt parses the
    project (see macros/run_started_ts.sql). -#}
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
WHERE model_name = 'dim_member'
{%- endset -%}


{#- delete+insert on member_id = "replace these members": dbt deletes every
    existing row for the member_ids in this result, then inserts the result.
    The first build and every later run use the same SQL below. -#}
{{
    config(
        materialized         = 'incremental',
        incremental_strategy = 'delete+insert',
        unique_key           = 'member_id',
        on_schema_change     = 'fail',
        post_hook            = [hook_register, hook_watermark]
    )
}}


-- 1. Valid history rows of the batch's members, plus a fingerprint of the 11
--    SCD2 columns (same fingerprint = no SCD2 change). jsonb keeps NULL
--    distinct from '' (see macros/json_hash.sql).
WITH hist AS (

    SELECT
        s.*,
        MD5(jsonb_build_array(
            s.ssn, s.first_name, s.last_name, s.middle_name,
            s.address_line1, s.address_line2, s.city, s.state, s.zip_code,
            s.phone, s.email
        )::text) AS attr_hash
    FROM {{ ref('stg_members') }} AS s
    WHERE s.is_valid = TRUE

),

-- 2. One row per member per DAY; the last change of the day wins.
daily AS (

    SELECT DISTINCT ON (member_id, raw_updated_date) *
    FROM hist
    ORDER BY member_id, raw_updated_date, raw_updated_at DESC, src_load_id DESC

),

-- 3. 1 = this day's row starts a new version (SCD2 values differ from the
--    previous day-row, or there is no previous row), 0 = same version.
flagged AS (

    SELECT
        *,
        CASE WHEN attr_hash IS DISTINCT FROM
                  LAG(attr_hash) OVER (PARTITION BY member_id ORDER BY raw_updated_date)
             THEN 1 ELSE 0 END AS starts_version
    FROM daily

),

-- 4. Running total of the 1s = version number.
numbered AS (

    SELECT
        *,
        SUM(starts_version) OVER (PARTITION BY member_id ORDER BY raw_updated_date
                                  ROWS UNBOUNDED PRECEDING) AS version_no
    FROM flagged

),

-- 5. Newest load that contributed to each version. The bookmark post-hook
--    takes MAX(src_load_id), so even a no-change re-send moves it forward.
loaded AS (

    SELECT
        *,
        MAX(src_load_id) OVER (PARTITION BY member_id, version_no) AS version_load_id
    FROM numbered

),

-- 6. One row per version: its first day.
versions AS (

    SELECT DISTINCT ON (member_id, version_no) *
    FROM loaded
    ORDER BY member_id, version_no, raw_updated_date

),

-- 7. First version reaches back to the 1900 sentinel.
dated AS (

    SELECT
        *,
        CASE WHEN version_no = 1 THEN DATE '1900-01-01'
             ELSE raw_updated_date END AS valid_from
    FROM versions

),

-- 8. Inclusive end: the day before the next version starts. NULL = current.
bounded AS (

    SELECT
        *,
        LEAD(valid_from) OVER (PARTITION BY member_id ORDER BY version_no) - 1 AS valid_to
    FROM dated

),

-- 9. SCD1: the member's newest row by business date, applied to every version.
latest_scd1 AS (

    SELECT DISTINCT ON (member_id)
        member_id,
        date_of_birth, gender, race_ethnicity, preferred_language,
        relationship_code, relationship_description,
        medicare_beneficiary_id, medicaid_id
    FROM hist
    ORDER BY member_id, raw_updated_at DESC, src_load_id DESC

)

SELECT
    -- valid_from is a DATE, so its text form is always YYYY-MM-DD: the key is
    -- stable, and a version that did not move keeps its key across rebuilds.
    MD5(b.member_id || '|' || b.valid_from::text)  AS member_key,
    b.member_id,

    -- SCD2: this version's values
    b.ssn, b.first_name, b.last_name, b.middle_name,
    b.address_line1, b.address_line2, b.city, b.state, b.zip_code,
    b.phone, b.email,

    -- SCD1: the member's latest values, the same on every version
    s1.date_of_birth, s1.gender, s1.race_ethnicity, s1.preferred_language,
    s1.relationship_code, s1.relationship_description,
    s1.medicare_beneficiary_id, s1.medicaid_id,

    b.attr_hash,
    b.valid_from,
    b.valid_to,
    b.version_load_id                              AS src_load_id,
    {{ run_started_ts() }}                         AS dbt_updated_at

FROM bounded AS b
JOIN latest_scd1 AS s1 USING (member_id)

-- The Unknown member (member_key '-1'). Facts whose member_id has no version
-- in this dimension point here instead of carrying a NULL key, so an INNER
-- JOIN to dim_member never silently drops them and totals still reconcile.
-- When the real member arrives, each fact's re-point pre-hook moves its rows
-- to the real key; a true orphan stays on '-1'.
--
-- Part of the model's own output, so every build (full refresh or
-- incremental) writes it. delete+insert on member_id replaces it each run,
-- so it never duplicates. Exclude it when counting members:
--     WHERE member_key <> '-1'
UNION ALL

SELECT
    '-1'                                           AS member_key,
    'UNKNOWN'                                      AS member_id,

    NULL      AS ssn,
    'Unknown' AS first_name,
    'Unknown' AS last_name,
    NULL      AS middle_name,
    'Unknown' AS address_line1,
    NULL      AS address_line2,
    'Unknown' AS city,
    NULL      AS state,
    NULL      AS zip_code,
    NULL      AS phone,
    NULL      AS email,

    NULL      AS date_of_birth,
    'Unknown' AS gender,
    NULL      AS race_ethnicity,
    NULL      AS preferred_language,
    NULL      AS relationship_code,
    'Unknown' AS relationship_description,
    NULL      AS medicare_beneficiary_id,
    NULL      AS medicaid_id,

    NULL                                           AS attr_hash,
    DATE '1900-01-01'                              AS valid_from,
    NULL                                           AS valid_to,
    '0'                                            AS src_load_id,
    {{ run_started_ts() }}                         AS dbt_updated_at
