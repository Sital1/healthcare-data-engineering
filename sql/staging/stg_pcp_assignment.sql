-- =============================================================================
-- staging.pcp_assignment
-- Deduplicates raw.pcp_assignment, cleans fields, flags DQ issues.
-- Uses LEFT JOIN to staging.providers to catch orphan PCP IDs.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.pcp_assignment (
    assignment_id       VARCHAR(20),
    member_id           VARCHAR(20),
    enrollment_id       VARCHAR(20),
    pcp_id              VARCHAR(20),
    effective_date      DATE,
    termination_date    DATE,
    assignment_source   VARCHAR(50),
    is_active           BOOLEAN,
    raw_created_at      TIMESTAMP,
    staging_loaded_at   TIMESTAMP,
    dq_issues           TEXT,
    is_valid            BOOLEAN
);

CREATE OR REPLACE PROCEDURE staging.load_pcp_assignment()
LANGUAGE plpgsql
AS $$
BEGIN

    TRUNCATE TABLE staging.pcp_assignment;

    INSERT INTO staging.pcp_assignment
    SELECT
        a.assignment_id,
        TRIM(a.member_id)                                                   AS member_id,
        TRIM(a.enrollment_id)                                               AS enrollment_id,
        TRIM(a.pcp_id)                                                      AS pcp_id,
        DATE(a.effective_date)                                              AS effective_date,
        DATE(a.termination_date)                                            AS termination_date,
        TRIM(a.assignment_source)                                           AS assignment_source,
        a.is_active,
        a.created_at                                                        AS raw_created_at,
        NOW()                                                               AS staging_loaded_at,

        -- LEFT JOIN to staging.providers catches orphan pcp_ids properly
        NULLIF(TRIM(BOTH ', ' FROM CONCAT(
            CASE WHEN a.assignment_id IS NULL                               THEN 'missing_assignment_id, '  ELSE '' END,
            CASE WHEN a.member_id IS NULL                                   THEN 'missing_member_id, '      ELSE '' END,
            CASE WHEN a.enrollment_id IS NULL                               THEN 'missing_enrollment_id, '  ELSE '' END,
            CASE WHEN a.pcp_id IS NULL                                      THEN 'missing_pcp_id, '         ELSE '' END,
            CASE WHEN a.effective_date IS NULL                              THEN 'missing_effective_date, ' ELSE '' END,
            CASE WHEN p.pcp_id IS NULL                                      THEN 'orphan_pcp_id, '          ELSE '' END
        )), '')                                                             AS dq_issues,

        CASE
            WHEN a.assignment_id IS NULL                                    THEN FALSE
            WHEN a.member_id IS NULL                                        THEN FALSE
            WHEN a.enrollment_id IS NULL                                    THEN FALSE
            WHEN a.pcp_id IS NULL                                           THEN FALSE
            WHEN a.effective_date IS NULL                                   THEN FALSE
            WHEN p.pcp_id IS NULL                                           THEN FALSE
            ELSE TRUE
        END                                                                 AS is_valid

    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY assignment_id
                ORDER BY created_at DESC
            ) AS row_num
        FROM raw.pcp_assignment
        WHERE assignment_id IS NOT NULL
    ) a
    LEFT JOIN staging.providers p ON TRIM(a.pcp_id) = p.pcp_id
    WHERE a.row_num = 1;

    RAISE NOTICE 'staging.pcp_assignment loaded: % rows', (SELECT COUNT(*) FROM staging.pcp_assignment);
    RAISE NOTICE 'invalid rows: %',                       (SELECT COUNT(*) FROM staging.pcp_assignment WHERE is_valid = FALSE);
    RAISE NOTICE 'valid rows: %',                         (SELECT COUNT(*) FROM staging.pcp_assignment WHERE is_valid = TRUE);

END;
$$;
