CREATE SCHEMA IF NOT EXISTS marts;

CREATE OR REPLACE VIEW marts.billing_summary AS

WITH monthly AS (

    SELECT
        TO_CHAR(fb.billing_period_start, 'YYYY-MM')                AS year_month,
        fb.billing_period_start,

        -- plan + group labels via enrollment (billing has no plan_key directly)
        dp.plan_name,
        dp.metal_tier,
        dg.group_name,
        dg.state,

        -- volume
        COUNT(*)                                                   AS total_bills,
        COUNT(*) FILTER (WHERE fb.is_paid = TRUE)                  AS paid_bills,
        COUNT(*) FILTER (WHERE fb.is_paid = FALSE)                 AS unpaid_bills,

        -- paid rate
        ROUND(
            COUNT(*) FILTER (WHERE fb.is_paid = TRUE) * 100.0
            / NULLIF(COUNT(*), 0)
        , 2)                                                        AS paid_rate_pct,

        -- premium measures
        SUM(fb.premium_amount)                                     AS total_premium,
        SUM(fb.employer_contribution)                              AS total_employer_contribution,
        SUM(fb.employee_contribution)                              AS total_employee_contribution,

        -- payment latency (paid bills only)
        ROUND(
            AVG(fb.days_to_payment) FILTER (WHERE fb.is_paid = TRUE)
        , 1)                                                        AS avg_days_to_payment

    FROM facts.billing fb

    -- get plan + group keys from parent enrollment fact
    LEFT JOIN facts.enrollment fe
        ON  fe.enrollment_key = fb.enrollment_key

    LEFT JOIN dimensions.plan dp
        ON  dp.plan_key = fe.plan_key

    LEFT JOIN dimensions.group dg
        ON  dg.group_key = fe.group_key

    GROUP BY
        TO_CHAR(fb.billing_period_start, 'YYYY-MM'),
        fb.billing_period_start,
        dp.plan_name,
        dp.metal_tier,
        dg.group_name,
        dg.state
)

SELECT
    year_month,
    plan_name,
    metal_tier,
    group_name,
    state,
    total_bills,
    paid_bills,
    unpaid_bills,
    paid_rate_pct,
    total_premium,
    total_employer_contribution,
    total_employee_contribution,
    avg_days_to_payment,

    -- month-over-month premium change
    LAG(total_premium) OVER (
        PARTITION BY plan_name, group_name
        ORDER BY year_month
    )                                                               AS prev_month_premium,

    ROUND(
        (total_premium - LAG(total_premium) OVER (
            PARTITION BY plan_name, group_name
            ORDER BY year_month
        )) * 100.0
        / NULLIF(LAG(total_premium) OVER (
            PARTITION BY plan_name, group_name
            ORDER BY year_month
        ), 0)
    , 2)                                                            AS mom_change_pct

FROM monthly

ORDER BY year_month, plan_name, group_name;
