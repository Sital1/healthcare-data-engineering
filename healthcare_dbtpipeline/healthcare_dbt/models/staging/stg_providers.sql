{#-
    stg_providers — cleansing + dedupe view over healthcare_raw.pcp_reference

    Same mechanism as stg_groups/stg_plans: a VIEW filtered to loads
    dim_provider has NOT yet consumed. No post-hook here -- dim_provider owns
    the bookmark (etl_control.last_load_id for 'dim_provider') and advances it
    only after its rows are safely written.

    PCP_REFERENCE has no timestamp field of any kind -- no created_at,
    updated_at, or effective_date. Unlike GROUPS/PLANS, there is no business
    date to seed a first version with, so dim_provider's v1 falls back to the
    plain '1900-01-01' sentinel (same as dim_member), not a LEAST clamp.
-#}

{{ config(materialized='view') }}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'dim_provider'),
    '0'
)
{%- endset -%}


WITH unprocessed AS (

    SELECT
        *,
        COUNT(*) OVER (PARTITION BY pcp_id, _dlt_load_id) AS dup_count_in_load
    FROM {{ source('healthcare_raw', 'pcp_reference') }}
    WHERE pcp_id IS NOT NULL

      AND _dlt_load_id > {{ watermark }}

      AND _dlt_load_id IN (
            SELECT load_id
            FROM {{ source('healthcare_raw', '_dlt_loads') }}
            WHERE status = 0
      )

),

ranked AS (

    SELECT
        *,
        -- No created_at/updated_at at all -- _dlt_id is the only
        -- deterministic tiebreak available. Postgres has no QUALIFY, hence
        -- the extra CTE.
        ROW_NUMBER() OVER (
            PARTITION BY pcp_id
            ORDER BY _dlt_load_id DESC, _dlt_id DESC
        ) AS row_num
    FROM unprocessed

),

deduped AS (

    SELECT * FROM ranked WHERE row_num = 1

),

cleansed AS (

    SELECT
        pcp_id,
        TRIM(npi)                                                         AS npi,
        TRIM(first_name)                                                  AS first_name,
        TRIM(last_name)                                                   AS last_name,
        TRIM(specialty)                                                   AS specialty,
        TRIM(group_practice)                                              AS group_practice,
        TRIM(address)                                                     AS address,
        UPPER(TRIM(state))                                                AS state,
        accepting_new_patients,

        -- panel_capacity arrives already numeric (dlt infers it from
        -- Parquet's native int64), so there is no bad-string case to guard
        -- against. Pass through as-is.
        panel_capacity,

        _dlt_load_id                                                      AS src_load_id,
        {{ dlt_load_timestamp() }}                                        AS loaded_at,

        dup_count_in_load

    FROM deduped

)

-- Explicit column list so dup_count_in_load stays internal (Postgres has no
-- `SELECT * EXCLUDE`). See stg_groups for why this is not a join back to
-- `deduped`.
SELECT
    c.pcp_id,
    c.npi,
    c.first_name,
    c.last_name,
    c.specialty,
    c.group_practice,
    c.address,
    c.state,
    c.accepting_new_patients,
    c.panel_capacity,
    c.src_load_id,
    c.loaded_at,

    NULLIF(
        array_to_string(
            ARRAY[
                CASE WHEN c.npi IS NULL                            THEN 'missing_npi' END,
                CASE WHEN c.npi IS NOT NULL
                      AND LENGTH(c.npi) <> 10                      THEN 'invalid_npi_length' END,
                CASE WHEN c.npi IS NOT NULL
                      AND c.npi !~ '^[0-9]+$'                      THEN 'non_numeric_npi' END,
                CASE WHEN c.first_name IS NULL                     THEN 'missing_first_name' END,
                CASE WHEN c.last_name IS NULL                      THEN 'missing_last_name' END,
                CASE WHEN c.panel_capacity IS NULL
                      OR c.panel_capacity <= 0                     THEN 'invalid_panel_capacity' END,
                CASE WHEN c.dup_count_in_load > 1                  THEN 'duplicate_pcp_id_in_load' END
            ]::text[],
            ', '
        ),
        ''
    )                                                                     AS dq_issues,

    -- STRUCTURAL validity only. dim_provider filters on this, so anything
    -- FALSE here is excluded from the dimension entirely.
    --
    -- A missing NPI is a completeness problem -- reported in dq_issues, still
    -- flows through. An NPI that's PRESENT but the wrong length or non-numeric
    -- is structurally corrupt -- it can never be a real NPI, the same
    -- "present but impossible" bar that makes future/implausible DOB
    -- structural on stg_members. Missing name / invalid panel_capacity are
    -- completeness problems, not corruption.
    CASE
        WHEN c.npi IS NOT NULL AND LENGTH(c.npi) <> 10   THEN FALSE
        WHEN c.npi IS NOT NULL AND c.npi !~ '^[0-9]+$'   THEN FALSE
        ELSE TRUE
    END                                                                   AS is_valid

FROM cleansed c
