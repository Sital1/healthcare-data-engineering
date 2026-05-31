-- =============================================================================
-- staging.billing
-- Deduplicates raw.premium_billing, cleans fields, flags DQ issues.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.billing (
    billing_id              VARCHAR(20),
    enrollment_id           VARCHAR(20),
    member_id               VARCHAR(20),
    billing_period_start    DATE,
    billing_period_end      DATE,
    premium_amount          NUMERIC(10,2),
    employer_contribution   NUMERIC(10,2),
    employee_contribution   NUMERIC(10,2),
    payment_status          VARCHAR(20),
    payment_date            DATE,
    invoice_number          VARCHAR(20),
    raw_created_at          TIMESTAMP,
    staging_loaded_at       TIMESTAMP,
    dq_issues               TEXT,
    is_valid                BOOLEAN
);

CREATE OR REPLACE PROCEDURE staging.load_billing()
LANGUAGE plpgsql
AS $$
BEGIN

    TRUNCATE TABLE staging.billing;

    INSERT INTO staging.billing
    SELECT
        billing_id,
        TRIM(enrollment_id)                                                 AS enrollment_id,
        TRIM(member_id)                                                     AS member_id,
        DATE(billing_period_start)                                          AS billing_period_start,
        DATE(billing_period_end)                                            AS billing_period_end,
        premium_amount,
        employer_contribution,
        employee_contribution,
        TRIM(payment_status)                                                AS payment_status,
        DATE(payment_date)                                                  AS payment_date,
        TRIM(invoice_number)                                                AS invoice_number,
        created_at                                                          AS raw_created_at,
        NOW()                                                               AS staging_loaded_at,

        NULLIF(TRIM(BOTH ', ' FROM CONCAT(
            CASE WHEN billing_id IS NULL                                    THEN 'missing_billing_id, '       ELSE '' END,
            CASE WHEN enrollment_id IS NULL                                 THEN 'missing_enrollment_id, '    ELSE '' END,
            CASE WHEN member_id IS NULL                                     THEN 'missing_member_id, '        ELSE '' END,
            CASE WHEN billing_period_start IS NULL                          THEN 'missing_period_start, '     ELSE '' END,
            CASE WHEN premium_amount IS NULL OR premium_amount < 0         THEN 'invalid_premium_amount, '   ELSE '' END,
            CASE WHEN employer_contribution + employee_contribution
                      <> premium_amount                                     THEN 'contribution_mismatch, '    ELSE '' END,
            CASE WHEN payment_status = 'Paid'
                 AND payment_date IS NULL                                   THEN 'paid_missing_date, '        ELSE '' END,
            CASE WHEN billing_period_end < billing_period_start            THEN 'invalid_billing_period, '   ELSE '' END
        )), '')                                                             AS dq_issues,

        CASE
            WHEN billing_id IS NULL                                         THEN FALSE
            WHEN enrollment_id IS NULL                                      THEN FALSE
            WHEN member_id IS NULL                                          THEN FALSE
            WHEN billing_period_start IS NULL                               THEN FALSE
            WHEN premium_amount IS NULL OR premium_amount < 0              THEN FALSE
            WHEN payment_status = 'Paid' AND payment_date IS NULL          THEN FALSE
            WHEN billing_period_end < billing_period_start                 THEN FALSE
            ELSE TRUE
        END                                                                 AS is_valid

    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY billing_id
                ORDER BY created_at DESC
            ) AS row_num
        FROM raw.premium_billing
        WHERE billing_id IS NOT NULL
    ) ranked
    WHERE row_num = 1;

    RAISE NOTICE 'staging.billing loaded: % rows', (SELECT COUNT(*) FROM staging.billing);
    RAISE NOTICE 'invalid rows: %',               (SELECT COUNT(*) FROM staging.billing WHERE is_valid = FALSE);
    RAISE NOTICE 'valid rows: %',                 (SELECT COUNT(*) FROM staging.billing WHERE is_valid = TRUE);

END;
$$;
