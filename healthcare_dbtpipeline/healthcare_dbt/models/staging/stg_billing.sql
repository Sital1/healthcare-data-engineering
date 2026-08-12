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
    {{ dlt_load_timestamp() }}                                                 AS loaded_at,

    NULLIF(TRIM(CONCAT(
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
    ), ', '), '')                                                       AS dq_issues,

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
            ORDER BY {{ dlt_load_timestamp() }} DESC, created_at DESC
        ) AS row_num
    FROM {{ source('healthcare_raw', 'PREMIUM_BILLING') }}
    WHERE billing_id IS NOT NULL
) ranked
WHERE row_num = 1