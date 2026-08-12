SELECT
    enrollment_id,
    member_id,
    plan_id,
    TRIM(group_id)                                                          AS group_id,
    TRIM(coverage_type)                                                     AS coverage_type,
    DATE(effective_date)                                                    AS effective_date,
    DATE(termination_date)                                                  AS termination_date,
    DATE(transaction_date)                                                  AS transaction_date,
    is_retro_enrollment,
    is_cobra,
    DATE(cobra_start_date)                                                  AS cobra_start_date,
    DATE(cobra_end_date)                                                    AS cobra_end_date,
    dual_eligible,
    DATE(aging_out_term_date)                                               AS aging_out_term_date,
    TRIM(subscriber_relationship)                                           AS subscriber_relationship,
    CASE TRIM(subscriber_relationship)
        WHEN '18' THEN 'Self'
        WHEN '01' THEN 'Spouse'
        WHEN '19' THEN 'Child'
        WHEN '53' THEN 'Life Partner'
        WHEN 'G8' THEN 'Other'
        ELSE 'Unknown'
    END                                                                     AS relationship_description,
    TRIM(enrollment_source)                                                 AS enrollment_source,
    TRIM(segment_id)                                                        AS segment_id,
    created_at                                                              AS raw_created_at,
    updated_at                                                              AS raw_updated_at,
    {{ dlt_load_timestamp() }}                                                 AS loaded_at,

    NULLIF(TRIM(CONCAT(
        CASE WHEN enrollment_id IS NULL                                     THEN 'missing_enrollment_id, '  ELSE '' END,
        CASE WHEN member_id IS NULL                                         THEN 'missing_member_id, '      ELSE '' END,
        CASE WHEN plan_id IS NULL                                           THEN 'missing_plan_id, '        ELSE '' END,
        CASE WHEN group_id IS NULL                                          THEN 'missing_group_id, '       ELSE '' END,
        CASE WHEN coverage_type IS NULL                                     THEN 'missing_coverage_type, '  ELSE '' END,
        CASE WHEN effective_date IS NULL                                    THEN 'missing_effective_date, ' ELSE '' END,
        CASE WHEN member_id LIKE 'MBR_ORPHAN%'                             THEN 'orphan_member_id, '       ELSE '' END
    ), ', '), '')                                                           AS dq_issues,

    CASE
        WHEN enrollment_id IS NULL                                          THEN FALSE
        WHEN member_id IS NULL                                              THEN FALSE
        WHEN plan_id IS NULL                                                THEN FALSE
        WHEN group_id IS NULL                                               THEN FALSE
        WHEN coverage_type IS NULL                                          THEN FALSE
        WHEN effective_date IS NULL                                         THEN FALSE
        WHEN member_id LIKE 'MBR_ORPHAN%'                                  THEN FALSE
        ELSE TRUE
    END                                                                     AS is_valid

FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY enrollment_id
            ORDER BY {{ dlt_load_timestamp() }} DESC, created_at DESC
        ) AS row_num
    FROM {{ source('healthcare_raw', 'ENROLLMENT') }}
    WHERE enrollment_id IS NOT NULL
) ranked
WHERE row_num = 1