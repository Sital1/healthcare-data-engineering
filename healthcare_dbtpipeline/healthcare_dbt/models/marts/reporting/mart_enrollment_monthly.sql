{#-
    mart_enrollment_monthly — enrollments per month, plan, group, coverage

    Grain: one row per (month, plan_key, group_key, coverage_type).
    Each enrollment contributes one "member month" to every calendar month it
    covers, from its effective month to its termination month (or the report
    month if it is still open).

    COMPLETE MONTHS ONLY: every month through report_end_date() (the end of
    the previous month; see macros/report_end_date.sql). Measures are taken
    on each month's last day ("active on the last day of the month"), so a
    month's numbers depend only on the data, never on what day the report
    ran.

    FULL REBUILD: a plain table, recomputed from the facts on every run by
    the monthly DAG (healthcare_marts_monthly, 1st of each month). Late data
    and corrections to any past month are picked up automatically because
    every month is recomputed.

    Plan / group attributes are AS IT WAS: the plan_key / group_key on the
    enrollment are the dimension versions in force on its effective_date.
    Unresolved keys point at the dimensions' Unknown rows ('-1'), which show
    up here as plan/group 'Unknown', so totals always reconcile to the fact.
-#}

{{ config(materialized = 'table') }}

WITH params AS (

    SELECT {{ report_end_date() }} AS report_end

),

-- one row per enrollment per month it covers, up to the report month
enrollment_months AS (

    SELECT
        fe.enrollment_id,
        fe.member_key,
        fe.plan_key,
        fe.group_key,
        fe.coverage_type,
        fe.effective_date,
        fe.termination_date,
        fe.is_cobra,
        fe.dual_eligible,
        fe.is_retro_enrollment,
        gs.month::date                                                AS month,
        (gs.month + interval '1 month - 1 day')::date                 AS month_end
    FROM {{ ref('fact_enrollment') }} fe
    CROSS JOIN params p
    -- for each enrollment: its first month .. its last month, capped at the
    -- report month (an open enrollment runs to the report month)
    CROSS JOIN LATERAL generate_series(
        date_trunc('month', fe.effective_date::timestamp),
        date_trunc('month', LEAST(COALESCE(fe.termination_date, p.report_end), p.report_end)::timestamp),
        interval '1 month'
    ) AS gs(month)
    WHERE fe.effective_date <= p.report_end

),

flagged AS (

    SELECT
        *,
        (termination_date IS NULL OR termination_date > month_end)                     AS is_active_at_month_end,
        (date_trunc('month', effective_date::timestamp)::date = month)                  AS is_new_this_month,
        (termination_date IS NOT NULL
         AND date_trunc('month', termination_date::timestamp)::date = month)            AS is_terminated_this_month
    FROM enrollment_months

)

SELECT
    f.month,

    f.plan_key,
    dp.plan_id,
    dp.plan_name,
    dp.metal_tier,

    f.group_key,
    dg.group_id,
    dg.group_name,
    dg.state                                                                AS group_state,

    f.coverage_type,

    COUNT(*) FILTER (WHERE f.is_active_at_month_end)                        AS active_at_month_end,
    COUNT(*) FILTER (WHERE f.is_new_this_month)                             AS new_enrollments,
    COUNT(*) FILTER (WHERE f.is_terminated_this_month)                      AS terminations,
    COUNT(*) FILTER (WHERE f.is_active_at_month_end AND f.is_cobra)         AS active_cobra,
    COUNT(*) FILTER (WHERE f.is_active_at_month_end AND f.dual_eligible)    AS active_dual_eligible,
    COUNT(*) FILTER (WHERE f.is_new_this_month AND f.is_retro_enrollment)   AS new_retro_enrollments,
    -- members the dimension couldn't resolve (orphans, invalid members)
    COUNT(*) FILTER (WHERE f.is_active_at_month_end AND f.member_key = '-1') AS active_on_unknown_member,

    MAX(p.report_end)                                                       AS report_end,
    {{ run_started_ts() }}                                                  AS dbt_updated_at

FROM flagged f
CROSS JOIN params p
LEFT JOIN {{ ref('dim_plan') }}  dp ON dp.plan_key  = f.plan_key
LEFT JOIN {{ ref('dim_group') }} dg ON dg.group_key = f.group_key
GROUP BY
    f.month,
    f.plan_key, dp.plan_id, dp.plan_name, dp.metal_tier,
    f.group_key, dg.group_id, dg.group_name, dg.state,
    f.coverage_type
