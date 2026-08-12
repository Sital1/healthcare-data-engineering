-- =============================================================================
-- staging.enrollment
-- Deduplicates raw.enrollment, cleans fields, flags DQ issues.
-- Run after raw tables are loaded.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

-- -----------------------------------------------------------------------------
-- Staging table definition
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.enrollment (
    enrollment_id            VARCHAR(20),
    member_id                VARCHAR(20),
    plan_id                  VARCHAR(20),
    group_id                 VARCHAR(20),
    coverage_type            VARCHAR(50),
    effective_date           DATE,
    termination_date         DATE,
    transaction_date         DATE,
    is_retro_enrollment      BOOLEAN,
    is_cobra                 BOOLEAN,
    cobra_start_date         DATE,
    cobra_end_date           DATE,
    dual_eligible            BOOLEAN,
    aging_out_term_date      DATE,
    subscriber_relationship  VARCHAR(5),
    relationship_description VARCHAR(50),
    enrollment_source        VARCHAR(50),
    segment_id               VARCHAR(10),
    raw_created_at           TIMESTAMP,
    raw_updated_at           TIMESTAMP,
    staging_loaded_at        TIMESTAMP,
    dq_issues                TEXT,
    is_valid                 BOOLEAN
);

-- -----------------------------------------------------------------------------
-- Stored procedure
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE staging.load_enrollment()
LANGUAGE plpgsql
AS $$
BEGIN

    TRUNCATE TABLE staging.enrollment;

    INSERT INTO staging.enrollment
    SELECT
        enrollment_id,
        member_id,
        plan_id,
        TRIM(group_id)                                                          AS group_id,
        TRIM(coverage_type)                                                     AS coverage_type,
        DATE(effective_date)                                                    AS effective_date,
        DATE(termination_date)                                                  AS termination_date,
        DATE(transaction_date)                                                  AS transaction_date,
        is_retro_enrollment,
        is_cobra,
        DATE(cobra_start_date)                                                  AS cobra_start_date,
        DATE(cobra_end_date)                                                    AS cobra_end_date,
        dual_eligible,
        DATE(aging_out_term_date)                                               AS aging_out_term_date,
        TRIM(subscriber_relationship)                                           AS subscriber_relationship,
        CASE TRIM(subscriber_relationship)
            WHEN '18' THEN 'Self'
            WHEN '01' THEN 'Spouse'
            WHEN '19' THEN 'Child'
            WHEN '53' THEN 'Life Partner'
            WHEN 'G8' THEN 'Other'
            ELSE 'Unknown'
        END                                                                     AS relationship_description,
        TRIM(enrollment_source)                                                 AS enrollment_source,
        TRIM(segment_id)                                                        AS segment_id,
        created_at                                                              AS raw_created_at,
        updated_at                                                              AS raw_updated_at,
        NOW()                                                                   AS staging_loaded_at,

        -- dq_issues
        NULLIF(TRIM(BOTH ', ' FROM CONCAT(
            CASE WHEN enrollment_id IS NULL                                     THEN 'missing_enrollment_id, '  ELSE '' END,
            CASE WHEN member_id IS NULL                                         THEN 'missing_member_id, '      ELSE '' END,
            CASE WHEN plan_id IS NULL                                           THEN 'missing_plan_id, '        ELSE '' END,
            CASE WHEN group_id IS NULL                                          THEN 'missing_group_id, '       ELSE '' END,
            CASE WHEN coverage_type IS NULL                                     THEN 'missing_coverage_type, '  ELSE '' END,
            CASE WHEN effective_date IS NULL                                    THEN 'missing_effective_date, ' ELSE '' END,
            CASE WHEN member_id LIKE 'MBR_ORPHAN%'                             THEN 'orphan_member_id, '       ELSE '' END
        )), '')                                                                 AS dq_issues,

        -- is_valid
        CASE
            WHEN enrollment_id IS NULL                                          THEN FALSE
            WHEN member_id IS NULL                                              THEN FALSE
            WHEN plan_id IS NULL                                                THEN FALSE
            WHEN group_id IS NULL                                               THEN FALSE
            WHEN coverage_type IS NULL                                          THEN FALSE
            WHEN effective_date IS NULL                                         THEN FALSE
            WHEN member_id LIKE 'MBR_ORPHAN%'                                  THEN FALSE
            ELSE TRUE
        END                                                                     AS is_valid

    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY enrollment_id
                ORDER BY created_at DESC
            ) AS row_num
        FROM raw.enrollment
        WHERE enrollment_id IS NOT NULL
    ) ranked
    WHERE row_num = 1;

    RAISE NOTICE 'staging.enrollment loaded: % rows', (SELECT COUNT(*) FROM staging.enrollment);
    RAISE NOTICE 'invalid rows: %',                   (SELECT COUNT(*) FROM staging.enrollment WHERE is_valid = FALSE);
    RAISE NOTICE 'valid rows: %',                     (SELECT COUNT(*) FROM staging.enrollment WHERE is_valid = TRUE);

END;
$$;
