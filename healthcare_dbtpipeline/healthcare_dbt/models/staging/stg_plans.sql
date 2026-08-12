SELECT
    plan_id,
    TRIM(plan_name)                                                     AS plan_name,
    TRIM(plan_type)                                                     AS plan_type,
    TRIM(metal_tier)                                                    AS metal_tier,
    TRIM(network_id)                                                    AS network_id,
    TRIM(formulary_id)                                                  AS formulary_id,
    individual_deductible,
    family_deductible,
    individual_oop_max,
    family_oop_max,
    pcp_copay,
    specialist_copay,
    DATE(effective_date)                                                AS effective_date,
    DATE(termination_date)                                              AS termination_date,
    TRIM(rx_bin)                                                        AS rx_bin,
    TRIM(rx_pcn)                                                        AS rx_pcn,
    TRIM(hios_plan_id)                                                  AS hios_plan_id,
    {{ dlt_load_timestamp() }}                                                 AS loaded_at,

    NULLIF(TRIM(CONCAT(
        CASE WHEN plan_id IS NULL                                       THEN 'missing_plan_id, '           ELSE '' END,
        CASE WHEN plan_name IS NULL                                     THEN 'missing_plan_name, '         ELSE '' END,
        CASE WHEN plan_type IS NULL                                     THEN 'missing_plan_type, '         ELSE '' END,
        CASE WHEN effective_date IS NULL                                THEN 'missing_effective_date, '    ELSE '' END,
        CASE WHEN individual_deductible < 0                            THEN 'negative_deductible, '       ELSE '' END,
        CASE WHEN individual_oop_max < individual_deductible           THEN 'oop_less_than_deductible, '  ELSE '' END
    ), ', '), '')                                                       AS dq_issues,

    CASE
        WHEN plan_id IS NULL                                            THEN FALSE
        WHEN plan_name IS NULL                                          THEN FALSE
        WHEN plan_type IS NULL                                          THEN FALSE
        WHEN effective_date IS NULL                                     THEN FALSE
        WHEN individual_deductible < 0                                 THEN FALSE
        WHEN individual_oop_max < individual_deductible                THEN FALSE
        ELSE TRUE
    END                                                                 AS is_valid

FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY plan_id
            ORDER BY {{ dlt_load_timestamp() }} DESC, effective_date DESC
        ) AS row_num
    FROM {{ source('healthcare_raw', 'PLANS') }}
    WHERE plan_id IS NOT NULL
) ranked
WHERE row_num = 1