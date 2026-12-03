{#-
    mart_billing_monthly — premium billing per month, plan and group

    Grain: one row per (month, plan_key, group_key), month = the billing
    period's start month.

    COMPLETE MONTHS ONLY: billing periods starting on or before
    report_end_date() (the end of the previous month; see
    macros/report_end_date.sql).

    FULL REBUILD: a plain table, recomputed from the facts on every run by
    the monthly DAG (healthcare_marts_monthly, 1st of each month).

    fact_billing has no plan or group key: a billing row carries its
    enrollment_id, so the plan / group come from that enrollment in
    fact_enrollment. (The facts avoid fact-to-fact joins; a reporting mart is
    where that join belongs.) Billing whose enrollment isn't in
    fact_enrollment lands on the Unknown plan / group ('-1'), so totals still
    reconcile.

    Month-over-month change lives in mart_billing_summary (a view on top).
-#}

{{ config(materialized = 'table') }}

WITH params AS (

    SELECT {{ report_end_date() }} AS report_end

),

billed AS (

    SELECT
        date_trunc('month', fb.billing_period_start::timestamp)::date   AS month,
        COALESCE(fe.plan_key,  '-1')                                    AS plan_key,
        COALESCE(fe.group_key, '-1')                                    AS group_key,
        fb.member_key,
        fb.is_paid,
        fb.days_to_payment,
        fb.premium_amount,
        fb.employer_contribution,
        fb.employee_contribution
    FROM {{ ref('fact_billing') }} fb
    LEFT JOIN {{ ref('fact_enrollment') }} fe ON fe.enrollment_id = fb.enrollment_id
    CROSS JOIN params p
    WHERE fb.billing_period_start <= p.report_end

)

SELECT
    b.month,

    b.plan_key,
    dp.plan_id,
    dp.plan_name,
    dp.metal_tier,

    b.group_key,
    dg.group_id,
    dg.group_name,
    dg.state                                                            AS group_state,

    COUNT(*)                                                            AS total_bills,
    COUNT(*) FILTER (WHERE b.is_paid)                                   AS paid_bills,
    COUNT(*) FILTER (WHERE NOT b.is_paid)                               AS unpaid_bills,
    ROUND(COUNT(*) FILTER (WHERE b.is_paid) * 100.0 / NULLIF(COUNT(*), 0), 2)
                                                                        AS paid_rate_pct,
    SUM(b.premium_amount)::numeric                                      AS total_premium,
    SUM(b.employer_contribution)::numeric                               AS total_employer_contribution,
    SUM(b.employee_contribution)::numeric                               AS total_employee_contribution,
    ROUND(AVG(b.days_to_payment) FILTER (WHERE b.is_paid), 1)           AS avg_days_to_payment,
    COUNT(*) FILTER (WHERE b.member_key = '-1')                         AS bills_on_unknown_member,

    MAX(p.report_end)                                                   AS report_end,
    {{ run_started_ts() }}                                              AS dbt_updated_at

FROM billed b
CROSS JOIN params p
LEFT JOIN {{ ref('dim_plan') }}  dp ON dp.plan_key  = b.plan_key
LEFT JOIN {{ ref('dim_group') }} dg ON dg.group_key = b.group_key
GROUP BY
    b.month,
    b.plan_key, dp.plan_id, dp.plan_name, dp.metal_tier,
    b.group_key, dg.group_id, dg.group_name, dg.state
