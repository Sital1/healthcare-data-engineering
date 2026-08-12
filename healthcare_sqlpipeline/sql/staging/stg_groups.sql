-- =============================================================================
-- staging.groups
-- Deduplicates raw.groups, cleans fields, flags DQ issues.
-- Run after raw tables are loaded.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

-- -----------------------------------------------------------------------------
-- Staging table definition
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.groups (
    group_id            VARCHAR(20),
    group_name          VARCHAR(200),
    group_type          VARCHAR(50),
    sic_code            VARCHAR(10),
    state               CHAR(2),
    effective_date      DATE,
    termination_date    DATE,
    total_employees     INT,
    broker_id           VARCHAR(20),
    raw_created_at      TIMESTAMP,
    staging_loaded_at   TIMESTAMP,
    dq_issues           TEXT,
    is_valid            BOOLEAN
);

-- -----------------------------------------------------------------------------
-- Stored procedure
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE staging.load_groups()
LANGUAGE plpgsql
AS $$
BEGIN

    TRUNCATE TABLE staging.groups;

    INSERT INTO staging.groups
    SELECT
        group_id,
        TRIM(group_name)                                                    AS group_name,
        TRIM(group_type)                                                    AS group_type,
        TRIM(sic_code)                                                      AS sic_code,
        UPPER(TRIM(state))                                                  AS state,
        DATE(effective_date)                                                AS effective_date,
        DATE(termination_date)                                              AS termination_date,
        total_employees,
        TRIM(broker_id)                                                     AS broker_id,
        created_at                                                          AS raw_created_at,
        NOW()                                                               AS staging_loaded_at,

        -- dq_issues
        NULLIF(TRIM(BOTH ', ' FROM CONCAT(
            CASE WHEN group_name IS NULL                                    THEN 'missing_group_name, '  ELSE '' END,
            CASE WHEN group_type IS NULL                                    THEN 'missing_group_type, '  ELSE '' END,
            CASE WHEN sic_code IS NULL                                      THEN 'missing_sic_code, '    ELSE '' END,
            CASE WHEN state IS NULL                                         THEN 'missing_state, '        ELSE '' END,
            CASE WHEN state IS NOT NULL AND UPPER(TRIM(state)) NOT IN (
                'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
                'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
                'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
                'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
                'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY',
                'DC','PR','GU','VI','AS','MP'
            )                                                               THEN 'invalid_state, '        ELSE '' END
        )), '')                                                             AS dq_issues,

        -- is_valid
        CASE
            WHEN group_name IS NULL                                         THEN FALSE
            WHEN group_type IS NULL                                         THEN FALSE
            WHEN sic_code IS NULL                                           THEN FALSE
            WHEN state IS NULL                                              THEN FALSE
            WHEN UPPER(TRIM(state)) NOT IN (
                'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
                'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
                'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
                'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
                'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY',
                'DC','PR','GU','VI','AS','MP'
            )                                                               THEN FALSE
            ELSE TRUE
        END                                                                 AS is_valid

    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY group_id
                ORDER BY
                    created_at DESC,
                    CASE WHEN group_name = 'DUPLICATE GROUP - DQ' THEN 1 ELSE 0 END ASC,
                    LENGTH(group_name) ASC
            ) AS row_num
        FROM raw.groups
        WHERE group_id IS NOT NULL
    ) ranked
    WHERE row_num = 1;

    RAISE NOTICE 'staging.groups loaded: % rows', (SELECT COUNT(*) FROM staging.groups);
    RAISE NOTICE 'invalid rows: %',               (SELECT COUNT(*) FROM staging.groups WHERE is_valid = FALSE);
    RAISE NOTICE 'valid rows: %',                 (SELECT COUNT(*) FROM staging.groups WHERE is_valid = TRUE);

END;
$$;
