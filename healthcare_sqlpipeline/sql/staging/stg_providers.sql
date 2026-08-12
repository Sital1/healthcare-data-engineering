-- =============================================================================
-- staging.providers
-- Deduplicates raw.pcp_reference, cleans fields, flags DQ issues.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.providers (
    pcp_id                  VARCHAR(20),
    npi                     CHAR(10),
    first_name              VARCHAR(100),
    last_name               VARCHAR(100),
    specialty               VARCHAR(100),
    group_practice          VARCHAR(200),
    address                 VARCHAR(200),
    state                   CHAR(2),
    accepting_new_patients  BOOLEAN,
    panel_capacity          INT,
    staging_loaded_at       TIMESTAMP,
    dq_issues               TEXT,
    is_valid                BOOLEAN
);

CREATE OR REPLACE PROCEDURE staging.load_providers()
LANGUAGE plpgsql
AS $$
BEGIN

    TRUNCATE TABLE staging.providers;

    INSERT INTO staging.providers
    SELECT
        TRIM(pcp_id)                                                        AS pcp_id,
        TRIM(npi)                                                           AS npi,
        TRIM(first_name)                                                    AS first_name,
        TRIM(last_name)                                                     AS last_name,
        TRIM(specialty)                                                     AS specialty,
        TRIM(group_practice)                                                AS group_practice,
        TRIM(address)                                                       AS address,
        UPPER(TRIM(state))                                                  AS state,
        accepting_new_patients,
        panel_capacity,
        NOW()                                                               AS staging_loaded_at,

        NULLIF(TRIM(BOTH ', ' FROM CONCAT(
            CASE WHEN pcp_id IS NULL                                        THEN 'missing_pcp_id, '         ELSE '' END,
            CASE WHEN npi IS NULL                                           THEN 'missing_npi, '             ELSE '' END,
            CASE WHEN LENGTH(TRIM(npi)) <> 10                              THEN 'invalid_npi_length, '      ELSE '' END,
            CASE WHEN TRIM(npi) !~ '^\d+$'                                 THEN 'non_numeric_npi, '         ELSE '' END,
            CASE WHEN first_name IS NULL                                    THEN 'missing_first_name, '      ELSE '' END,
            CASE WHEN last_name IS NULL                                     THEN 'missing_last_name, '       ELSE '' END,
            CASE WHEN panel_capacity IS NULL OR panel_capacity <= 0        THEN 'invalid_panel_capacity, '  ELSE '' END
        )), '')                                                             AS dq_issues,

        CASE
            WHEN pcp_id IS NULL                                             THEN FALSE
            WHEN npi IS NULL                                                THEN FALSE
            WHEN LENGTH(TRIM(npi)) <> 10                                   THEN FALSE
            WHEN TRIM(npi) !~ '^\d+$'                                      THEN FALSE
            WHEN first_name IS NULL                                         THEN FALSE
            WHEN last_name IS NULL                                          THEN FALSE
            WHEN panel_capacity IS NULL OR panel_capacity <= 0             THEN FALSE
            ELSE TRUE
        END                                                                 AS is_valid

    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY pcp_id
                ORDER BY pcp_id ASC
            ) AS row_num
        FROM raw.pcp_reference
        WHERE pcp_id IS NOT NULL
    ) ranked
    WHERE row_num = 1;

    RAISE NOTICE 'staging.providers loaded: % rows', (SELECT COUNT(*) FROM staging.providers);
    RAISE NOTICE 'invalid rows: %',                  (SELECT COUNT(*) FROM staging.providers WHERE is_valid = FALSE);
    RAISE NOTICE 'valid rows: %',                    (SELECT COUNT(*) FROM staging.providers WHERE is_valid = TRUE);

END;
$$;
