{#-
    mart_billing_summary — mart_billing_monthly plus month-over-month change

    A view over mart_billing_monthly, so the comparison is always computed
    over that table's current contents (rebuilt monthly; complete months
    through report_end).

    "Previous month" is the previous BILLED month for the same plan and group
    version (the row before it in month order), as in Month 1's
    marts.billing_summary; a plan with no billing in a month is skipped.
-#}

{{ config(materialized = 'view') }}

SELECT
    m.*,
    LAG(m.total_premium) OVER w                                         AS prev_month_premium,
    ROUND(
        (m.total_premium - LAG(m.total_premium) OVER w) * 100.0
        / NULLIF(LAG(m.total_premium) OVER w, 0)
    , 2)                                                                AS mom_change_pct
FROM {{ ref('mart_billing_monthly') }} m
WINDOW w AS (PARTITION BY m.plan_key, m.group_key ORDER BY m.month)
