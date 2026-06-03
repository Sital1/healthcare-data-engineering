CREATE SCHEMA IF NOT EXISTS facts;

CREATE TABLE IF NOT EXISTS facts.billing (

    billing_key                 BIGSERIAL       PRIMARY KEY,
    billing_id                  VARCHAR(20)     NOT NULL UNIQUE,    -- natural key for upsert

    -- dimension surrogate keys
    enrollment_key              BIGINT,                             -- FK to facts.enrollment
    member_key                  BIGINT,                             -- FK to dimensions.member
    billing_period_start_key    INT,                                -- FK to dimensions.date (YYYYMMDD)
    billing_period_end_key      INT,                                -- FK to dimensions.date (YYYYMMDD)

    -- degenerate dimensions
    payment_status              VARCHAR(20),
    invoice_number              VARCHAR(20),

    -- dates kept as-is for convenience
    billing_period_start        DATE,
    billing_period_end          DATE,
    payment_date                DATE,

    -- measures
    premium_amount              NUMERIC(10,2),
    employer_contribution       NUMERIC(10,2),
    employee_contribution       NUMERIC(10,2),

    -- derived measures
    billing_period_days         INT,                                -- end - start + 1
    is_paid                     BOOLEAN,                            -- payment_status = 'Paid'
    days_to_payment             INT,                                -- payment_date - billing_period_end (NULL if unpaid)

    fact_loaded_at              TIMESTAMP       DEFAULT NOW()
);

CREATE OR REPLACE PROCEDURE facts.load_billing()
LANGUAGE plpgsql
AS $$
DECLARE
    v_upserted_count INT;
BEGIN

    -- cte: resolve surrogate keys for each valid billing row
    WITH source AS (
        SELECT
            sb.billing_id,

            -- enrollment_key: link billing back to the enrollment fact
            fe.enrollment_key,

            -- member_key: SCD2 point-in-time join on billing_period_start
            dm.member_key,

            -- date keys
            dd_start.date_key                                           AS billing_period_start_key,
            dd_end.date_key                                             AS billing_period_end_key,

            -- degenerate dims
            sb.payment_status,
            sb.invoice_number,

            -- dates
            sb.billing_period_start,
            sb.billing_period_end,
            sb.payment_date,

            -- measures
            sb.premium_amount,
            sb.employer_contribution,
            sb.employee_contribution,

            -- derived: billing period length
            (sb.billing_period_end - sb.billing_period_start + 1)       AS billing_period_days,

            -- derived: is_paid flag
            (sb.payment_status = 'Paid')                                AS is_paid,

            -- derived: days between period end and actual payment (latency metric)
            CASE
                WHEN sb.payment_date IS NOT NULL
                THEN (sb.payment_date - sb.billing_period_end)
                ELSE NULL
            END                                                         AS days_to_payment

        FROM staging.billing sb

        -- enrollment_key: join to fact table on natural key
        LEFT JOIN facts.enrollment fe
            ON  fe.enrollment_id = sb.enrollment_id

        -- member_key: SCD2 point-in-time on billing_period_start
        LEFT JOIN dimensions.member dm
            ON  dm.member_id      = sb.member_id
            AND sb.billing_period_start BETWEEN dm.scd_valid_from AND COALESCE(dm.scd_valid_to, '9999-12-31')

        -- date dim: billing_period_start
        LEFT JOIN dimensions.date dd_start
            ON  dd_start.full_date = sb.billing_period_start

        -- date dim: billing_period_end
        LEFT JOIN dimensions.date dd_end
            ON  dd_end.full_date = sb.billing_period_end

        WHERE sb.is_valid = TRUE
    )

    -- upsert: insert new rows, update existing on re-run
    INSERT INTO facts.billing (
        billing_id,
        enrollment_key, member_key,
        billing_period_start_key, billing_period_end_key,
        payment_status, invoice_number,
        billing_period_start, billing_period_end, payment_date,
        premium_amount, employer_contribution, employee_contribution,
        billing_period_days, is_paid, days_to_payment,
        fact_loaded_at
    )
    SELECT
        billing_id,
        enrollment_key, member_key,
        billing_period_start_key, billing_period_end_key,
        payment_status, invoice_number,
        billing_period_start, billing_period_end, payment_date,
        premium_amount, employer_contribution, employee_contribution,
        billing_period_days, is_paid, days_to_payment,
        NOW()
    FROM source

    ON CONFLICT (billing_id) DO UPDATE SET
        enrollment_key              = EXCLUDED.enrollment_key,
        member_key                  = EXCLUDED.member_key,
        billing_period_start_key    = EXCLUDED.billing_period_start_key,
        billing_period_end_key      = EXCLUDED.billing_period_end_key,
        payment_status              = EXCLUDED.payment_status,
        invoice_number              = EXCLUDED.invoice_number,
        billing_period_start        = EXCLUDED.billing_period_start,
        billing_period_end          = EXCLUDED.billing_period_end,
        payment_date                = EXCLUDED.payment_date,
        premium_amount              = EXCLUDED.premium_amount,
        employer_contribution       = EXCLUDED.employer_contribution,
        employee_contribution       = EXCLUDED.employee_contribution,
        billing_period_days         = EXCLUDED.billing_period_days,
        is_paid                     = EXCLUDED.is_paid,
        days_to_payment             = EXCLUDED.days_to_payment,
        fact_loaded_at              = NOW();

    GET DIAGNOSTICS v_upserted_count = ROW_COUNT;
    RAISE NOTICE 'facts.billing load complete — % rows upserted', v_upserted_count;
    RAISE NOTICE 'unresolved enrollment_key: %', (SELECT COUNT(*) FROM facts.billing WHERE enrollment_key IS NULL);
    RAISE NOTICE 'unresolved member_key:     %', (SELECT COUNT(*) FROM facts.billing WHERE member_key     IS NULL);
    RAISE NOTICE 'unpaid bills:              %', (SELECT COUNT(*) FROM facts.billing WHERE is_paid = FALSE);

END;
$$;
