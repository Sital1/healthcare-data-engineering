CREATE SCHEMA IF NOT EXISTS marts;

CREATE OR REPLACE VIEW marts.dq_report AS

-- staging layer: one row per table showing valid vs invalid counts
SELECT
    'staging'           AS layer,
    'members'           AS table_name,
    COUNT(*)                                                        AS total_rows,
    COUNT(*) FILTER (WHERE is_valid = TRUE)                        AS valid_rows,
    COUNT(*) FILTER (WHERE is_valid = FALSE)                       AS invalid_rows,
    ROUND(COUNT(*) FILTER (WHERE is_valid = FALSE) * 100.0
        / NULLIF(COUNT(*), 0), 2)                                  AS invalid_pct,
    NULL::TEXT                                                     AS note
FROM staging.members

UNION ALL

SELECT
    'staging', 'groups',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_valid = TRUE),
    COUNT(*) FILTER (WHERE is_valid = FALSE),
    ROUND(COUNT(*) FILTER (WHERE is_valid = FALSE) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    NULL
FROM staging.groups

UNION ALL

SELECT
    'staging', 'plans',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_valid = TRUE),
    COUNT(*) FILTER (WHERE is_valid = FALSE),
    ROUND(COUNT(*) FILTER (WHERE is_valid = FALSE) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    NULL
FROM staging.plans

UNION ALL

SELECT
    'staging', 'enrollment',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_valid = TRUE),
    COUNT(*) FILTER (WHERE is_valid = FALSE),
    ROUND(COUNT(*) FILTER (WHERE is_valid = FALSE) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    NULL
FROM staging.enrollment

UNION ALL

SELECT
    'staging', 'billing',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_valid = TRUE),
    COUNT(*) FILTER (WHERE is_valid = FALSE),
    ROUND(COUNT(*) FILTER (WHERE is_valid = FALSE) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    NULL
FROM staging.billing

UNION ALL

SELECT
    'staging', 'providers',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_valid = TRUE),
    COUNT(*) FILTER (WHERE is_valid = FALSE),
    ROUND(COUNT(*) FILTER (WHERE is_valid = FALSE) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    NULL
FROM staging.providers

UNION ALL

SELECT
    'staging', 'pcp_assignment',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_valid = TRUE),
    COUNT(*) FILTER (WHERE is_valid = FALSE),
    ROUND(COUNT(*) FILTER (WHERE is_valid = FALSE) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    NULL
FROM staging.pcp_assignment

UNION ALL

-- facts layer: unresolved dim keys in fact_enrollment
SELECT
    'facts', 'enrollment — unresolved member_key',
    COUNT(*),
    COUNT(*) FILTER (WHERE member_key IS NOT NULL),
    COUNT(*) FILTER (WHERE member_key IS NULL),
    ROUND(COUNT(*) FILTER (WHERE member_key IS NULL) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    'member was invalid in staging.members'
FROM facts.enrollment

UNION ALL

SELECT
    'facts', 'enrollment — unresolved plan_key',
    COUNT(*),
    COUNT(*) FILTER (WHERE plan_key IS NOT NULL),
    COUNT(*) FILTER (WHERE plan_key IS NULL),
    ROUND(COUNT(*) FILTER (WHERE plan_key IS NULL) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    'plan was invalid in staging.plans'
FROM facts.enrollment

UNION ALL

SELECT
    'facts', 'enrollment — unresolved group_key',
    COUNT(*),
    COUNT(*) FILTER (WHERE group_key IS NOT NULL),
    COUNT(*) FILTER (WHERE group_key IS NULL),
    ROUND(COUNT(*) FILTER (WHERE group_key IS NULL) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    'group was invalid in staging.groups'
FROM facts.enrollment

UNION ALL

SELECT
    'facts', 'enrollment — has gap',
    COUNT(*),
    COUNT(*) FILTER (WHERE has_enrollment_gap = FALSE),
    COUNT(*) FILTER (WHERE has_enrollment_gap = TRUE),
    ROUND(COUNT(*) FILTER (WHERE has_enrollment_gap = TRUE) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    'member had a lapse in coverage before this span'
FROM facts.enrollment

UNION ALL

SELECT
    'facts', 'billing — unresolved enrollment_key',
    COUNT(*),
    COUNT(*) FILTER (WHERE enrollment_key IS NOT NULL),
    COUNT(*) FILTER (WHERE enrollment_key IS NULL),
    ROUND(COUNT(*) FILTER (WHERE enrollment_key IS NULL) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    'billing row references an enrollment not in facts.enrollment'
FROM facts.billing

UNION ALL

SELECT
    'facts', 'billing — unpaid',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_paid = TRUE),
    COUNT(*) FILTER (WHERE is_paid = FALSE),
    ROUND(COUNT(*) FILTER (WHERE is_paid = FALSE) * 100.0
        / NULLIF(COUNT(*), 0), 2),
    'payment_status != Paid'
FROM facts.billing

ORDER BY layer, table_name;
