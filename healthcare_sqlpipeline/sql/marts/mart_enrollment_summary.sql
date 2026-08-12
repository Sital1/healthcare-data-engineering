CREATE SCHEMA IF NOT EXISTS marts;

CREATE OR REPLACE VIEW marts.enrollment_summary AS

SELECT
    -- plan attributes
    dp.plan_name,
    dp.metal_tier,
    dp.network_id,

    -- group attributes
    dg.group_name,
    dg.state,

    -- enrollment breakdown
    fe.coverage_type,

    -- volume counts
    COUNT(*)                                                        AS total_enrollments,
    COUNT(*) FILTER (WHERE fe.is_active        = TRUE)             AS active_members,
    COUNT(*) FILTER (WHERE fe.is_active        = FALSE)            AS termed_members,
    COUNT(*) FILTER (WHERE fe.is_cobra         = TRUE)             AS cobra_members,
    COUNT(*) FILTER (WHERE fe.dual_eligible    = TRUE)             AS dual_eligible_members,
    COUNT(*) FILTER (WHERE fe.is_retro_enrollment = TRUE)          AS retro_enrollments,
    COUNT(*) FILTER (WHERE fe.has_enrollment_gap = TRUE)           AS members_with_gap,

    -- dim key quality
    COUNT(*) FILTER (WHERE fe.member_key IS NULL)                  AS unresolved_member_key,
    COUNT(*) FILTER (WHERE fe.plan_key   IS NULL)                  AS unresolved_plan_key,
    COUNT(*) FILTER (WHERE fe.group_key  IS NULL)                  AS unresolved_group_key,

    -- duration measure
    ROUND(AVG(fe.enrollment_duration_days), 0)                     AS avg_duration_days,
    MIN(fe.effective_date)                                         AS earliest_effective_date,
    MAX(fe.effective_date)                                         AS latest_effective_date

FROM facts.enrollment fe

LEFT JOIN dimensions.plan dp
    ON dp.plan_key = fe.plan_key

LEFT JOIN dimensions.group dg
    ON dg.group_key = fe.group_key

GROUP BY
    dp.plan_name,
    dp.metal_tier,
    dp.network_id,
    dg.group_name,
    dg.state,
    fe.coverage_type;
