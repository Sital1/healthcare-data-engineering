{#-
    stg_providers — cleansing + dedupe view over healthcare_raw.PCP_REFERENCE

    Same mechanism as stg_groups/stg_plans: a VIEW filtered to loads
    dim_provider has NOT yet consumed. No post-hook here -- dim_provider owns
    the bookmark (etl_control.last_load_id for 'dim_provider') and advances
    it only after its rows are safely written.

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
    FROM {{ source('healthcare_raw', 'PCP_REFERENCE') }}
    WHERE pcp_id IS NOT NULL

      AND _dlt_load_id > {{ watermark }}

      AND _dlt_load_id IN (
            SELECT load_id
            FROM {{ source('healthcare_raw', '_dlt_loads') }}
            WHERE status = 0
      )

),

deduped AS (

    SELECT *
    FROM unprocessed
    -- No created_at/updated_at at all -- _dlt_id is the only deterministic
    -- tiebreak available.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY pcp_id
        ORDER BY _dlt_load_id DESC, _dlt_id DESC
    ) = 1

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
        -- Parquet's native int64) -- TRY_TO_NUMBER was guarding against a
        -- bad string value that can't actually occur here, and Snowflake's
        -- TRY_CAST can't reliably narrow an already-numeric type to
        -- TRY_TO_NUMBER's default NUMBER(38,0) anyway. Pass through as-is.
        panel_capacity,

        dup_count_in_load,
        _dlt_load_id                                                      AS src_load_id,
        {{ dlt_load_timestamp() }}                                        AS loaded_at

    FROM deduped

)

SELECT
    c.* EXCLUDE (dup_count_in_load),

    NULLIF(
        ARRAY_TO_STRING(
            ARRAY_CONSTRUCT_COMPACT(
                CASE WHEN c.npi IS NULL                            THEN 'missing_npi' END,
                CASE WHEN c.npi IS NOT NULL
                      AND LENGTH(c.npi) <> 10                      THEN 'invalid_npi_length' END,
                CASE WHEN c.npi IS NOT NULL
                      AND NOT REGEXP_LIKE(c.npi, '^[0-9]+$')       THEN 'non_numeric_npi' END,
                CASE WHEN c.first_name IS NULL                     THEN 'missing_first_name' END,
                CASE WHEN c.last_name IS NULL                      THEN 'missing_last_name' END,
                CASE WHEN c.panel_capacity IS NULL
                      OR c.panel_capacity <= 0                     THEN 'invalid_panel_capacity' END,
                CASE WHEN c.dup_count_in_load > 1                  THEN 'duplicate_pcp_id_in_load' END
            ),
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
        WHEN c.npi IS NOT NULL AND LENGTH(c.npi) <> 10               THEN FALSE
        WHEN c.npi IS NOT NULL AND NOT REGEXP_LIKE(c.npi, '^[0-9]+$') THEN FALSE
        ELSE TRUE
    END                                                                   AS is_valid

FROM cleansed c
