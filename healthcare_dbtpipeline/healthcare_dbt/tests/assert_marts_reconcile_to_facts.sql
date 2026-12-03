{#-
    The reporting marts must add up to the facts they summarise, over the
    same reporting period (complete months through report_end_date(), the
    end of the previous month; see macros/report_end_date.sql):

      - billing rows and total premium in mart_billing_monthly
        = rows and premium in fact_billing with billing_period_start <= report_end
      - new_enrollments summed over mart_enrollment_monthly
        = enrollments in fact_enrollment with effective_date <= report_end

    Run with the same --vars as the models (the monthly DAG passes
    report_end to both), so the two sides use one boundary. A mismatch means
    a row was dropped or double-counted on the way into the mart. Returns
    one row per mismatch.
-#}

{{ config(severity = 'error') }}

WITH checks AS (

    SELECT
        'billing rows'                                                       AS check_name,
        (SELECT COUNT(*) FROM {{ ref('fact_billing') }}
          WHERE billing_period_start <= {{ report_end_date() }})::numeric    AS fact_value,
        (SELECT COALESCE(SUM(total_bills), 0) FROM {{ ref('mart_billing_monthly') }})::numeric
                                                                             AS mart_value

    UNION ALL

    SELECT
        'billing premium',
        (SELECT ROUND(COALESCE(SUM(premium_amount), 0)::numeric, 2) FROM {{ ref('fact_billing') }}
          WHERE billing_period_start <= {{ report_end_date() }}),
        (SELECT ROUND(COALESCE(SUM(total_premium), 0), 2) FROM {{ ref('mart_billing_monthly') }})

    UNION ALL

    SELECT
        'enrollments started',
        (SELECT COUNT(*) FROM {{ ref('fact_enrollment') }}
          WHERE effective_date <= {{ report_end_date() }})::numeric,
        (SELECT COALESCE(SUM(new_enrollments), 0) FROM {{ ref('mart_enrollment_monthly') }})::numeric

)

SELECT check_name, fact_value, mart_value, mart_value - fact_value AS difference
FROM checks
WHERE fact_value IS DISTINCT FROM mart_value
