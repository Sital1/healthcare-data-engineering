{#-
    stg_billing — cleansing + dedupe view over healthcare_raw.premium_billing

    Same mechanism as the other staging views: a VIEW filtered to loads
    fact_billing has NOT yet consumed. No post-hook here -- fact_billing owns
    the bookmark (etl_control.last_load_id for 'fact_billing') and advances
    it only after its rows are safely written.

    No orphan-reference test case here (member_id always traces back to a
    valid enrollment record in the generator) -- the intentional DQ case is
    ~100 exact duplicate billing_id rows, which dup_count_in_load and the
    row_num dedupe already handle generically, same as every other staging
    view.
-#}

{{ config(materialized='view') }}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'fact_billing'),
    '0'
)
{%- endset -%}


WITH unprocessed AS (

    SELECT
        *,
        COUNT(*) OVER (PARTITION BY billing_id, _dlt_load_id) AS dup_count_in_load
    FROM {{ source('healthcare_raw', 'premium_billing') }}
    WHERE billing_id IS NOT NULL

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
        -- No updated_at here either -- created_at (the billing period month)
        -- is the best tiebreak available. Postgres has no QUALIFY, hence the
        -- extra CTE.
        ROW_NUMBER() OVER (
            PARTITION BY billing_id
            ORDER BY _dlt_load_id DESC, created_at DESC, _dlt_id DESC
        ) AS row_num
    FROM unprocessed

),

deduped AS (

    SELECT * FROM ranked WHERE row_num = 1

),

cleansed AS (

    SELECT
        billing_id,
        TRIM(enrollment_id)                                                AS enrollment_id,
        TRIM(member_id)                                                    AS member_id,
        billing_period_start::date                                         AS billing_period_start,
        billing_period_end::date                                           AS billing_period_end,

        -- All three arrive already numeric (dlt infers them from Parquet's
        -- native float64), so there is no bad-string case to guard against.
        -- Pass through as-is.
        premium_amount,
        employer_contribution,
        employee_contribution,

        TRIM(payment_status)                                               AS payment_status,

        -- PREMIUM_BILLING's date columns arrive as genuine timestamps
        -- (correctly inferred by dlt) -- a plain ::date cast is correct here,
        -- same as stg_enrollment.
        payment_date::date                                                 AS payment_date,
        TRIM(invoice_number)                                               AS invoice_number,

        _dlt_load_id                                                       AS src_load_id,
        {{ dlt_load_timestamp() }}                                         AS loaded_at,

        dup_count_in_load

    FROM deduped

)

-- Explicit column list so dup_count_in_load stays internal (Postgres has no
-- `SELECT * EXCLUDE`). See stg_groups for why this is not a join back to
-- `deduped`.
SELECT
    c.billing_id,
    c.enrollment_id,
    c.member_id,
    c.billing_period_start,
    c.billing_period_end,
    c.premium_amount,
    c.employer_contribution,
    c.employee_contribution,
    c.payment_status,
    c.payment_date,
    c.invoice_number,
    c.src_load_id,
    c.loaded_at,

    NULLIF(
        array_to_string(
            ARRAY[
                CASE WHEN c.enrollment_id IS NULL                    THEN 'missing_enrollment_id' END,
                CASE WHEN c.member_id IS NULL                        THEN 'missing_member_id' END,
                CASE WHEN c.billing_period_start IS NULL             THEN 'missing_period_start' END,
                CASE WHEN c.premium_amount IS NULL
                      OR c.premium_amount < 0                        THEN 'invalid_premium_amount' END,
                CASE WHEN c.employer_contribution IS NOT NULL
                      AND c.employee_contribution IS NOT NULL
                      AND c.premium_amount IS NOT NULL
                      AND c.employer_contribution + c.employee_contribution
                          <> c.premium_amount                        THEN 'contribution_mismatch' END,
                CASE WHEN c.payment_status = 'Paid'
                      AND c.payment_date IS NULL                     THEN 'paid_missing_date' END,
                CASE WHEN c.billing_period_end IS NOT NULL
                      AND c.billing_period_start IS NOT NULL
                      AND c.billing_period_end < c.billing_period_start
                                                                      THEN 'invalid_billing_period' END,
                CASE WHEN c.dup_count_in_load > 1                    THEN 'duplicate_billing_id_in_load' END
            ]::text[],
            ', '
        ),
        ''
    )                                                                     AS dq_issues,

    -- STRUCTURAL validity only. fact_billing filters on this.
    --
    -- member_id/billing_period_start are structural: without them the row
    -- can't attempt the point-in-time join against dim_member that resolves
    -- member_key. An end-before-start billing period is a logical
    -- impossibility. enrollment_id is a degenerate dimension here (a carried
    -- reference, not a join key fact_billing resolves -- no fact-to-fact
    -- join to fact_enrollment, same choice made on fact_pcp_assignment), so
    -- missing it is a completeness problem. Negative/missing premium,
    -- contribution mismatches, and a Paid status with no payment_date are
    -- business-rule problems -- reported in dq_issues, still flow through.
    CASE
        WHEN c.member_id IS NULL                                     THEN FALSE
        WHEN c.billing_period_start IS NULL                          THEN FALSE
        WHEN c.billing_period_end IS NOT NULL
             AND c.billing_period_start IS NOT NULL
             AND c.billing_period_end < c.billing_period_start        THEN FALSE
        ELSE TRUE
    END                                                                   AS is_valid

FROM cleansed c
