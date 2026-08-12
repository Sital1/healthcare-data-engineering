WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY assignment_id
            ORDER BY {{ dlt_load_timestamp() }} DESC, created_at DESC
        ) AS row_num
    FROM {{ source('healthcare_raw', 'PCP_ASSIGNMENT') }}
    WHERE assignment_id IS NOT NULL
),

deduped AS (
    SELECT * FROM ranked WHERE row_num = 1
)

SELECT
    d.assignment_id,
    TRIM(d.member_id)                                                   AS member_id,
    TRIM(d.enrollment_id)                                               AS enrollment_id,
    TRIM(d.pcp_id)                                                      AS pcp_id,
    DATE(d.effective_date)                                              AS effective_date,
    DATE(d.termination_date)                                            AS termination_date,
    TRIM(d.assignment_source)                                           AS assignment_source,
    d.is_active,
    d.created_at                                                        AS raw_created_at,
    {{ dlt_load_timestamp('d._dlt_load_id') }}                                 AS loaded_at,

    NULLIF(TRIM(CONCAT(
        CASE WHEN d.assignment_id IS NULL                               THEN 'missing_assignment_id, '  ELSE '' END,
        CASE WHEN d.member_id IS NULL                                   THEN 'missing_member_id, '      ELSE '' END,
        CASE WHEN d.enrollment_id IS NULL                               THEN 'missing_enrollment_id, '  ELSE '' END,
        CASE WHEN d.pcp_id IS NULL                                      THEN 'missing_pcp_id, '         ELSE '' END,
        CASE WHEN d.effective_date IS NULL                              THEN 'missing_effective_date, ' ELSE '' END,
        CASE WHEN p.pcp_id IS NULL                                      THEN 'orphan_pcp_id, '          ELSE '' END
    ), ', '), '')                                                       AS dq_issues,

    CASE
        WHEN d.assignment_id IS NULL                                    THEN FALSE
        WHEN d.member_id IS NULL                                        THEN FALSE
        WHEN d.enrollment_id IS NULL                                    THEN FALSE
        WHEN d.pcp_id IS NULL                                           THEN FALSE
        WHEN d.effective_date IS NULL                                   THEN FALSE
        WHEN p.pcp_id IS NULL                                           THEN FALSE
        ELSE TRUE
    END                                                                 AS is_valid

FROM deduped d
LEFT JOIN {{ ref('stg_providers') }} p ON TRIM(d.pcp_id) = p.pcp_id