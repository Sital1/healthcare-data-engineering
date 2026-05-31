-- =============================================================================
-- staging.plans
-- Deduplicates raw.plans, cleans fields, flags DQ issues.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.plans (
    plan_id                VARCHAR(20),
    plan_name              VARCHAR(200),
    plan_type              VARCHAR(50),
    metal_tier             VARCHAR(50),
    network_id             VARCHAR(20),
    formulary_id           VARCHAR(20),
    individual_deductible  NUMERIC(10,2),
    family_deductible      NUMERIC(10,2),
    individual_oop_max     NUMERIC(10,2),
    family_oop_max         NUMERIC(10,2),
    pcp_copay              NUMERIC(10,2),
    specialist_copay       NUMERIC(10,2),
    effective_date         DATE,
    termination_date       DATE,
    rx_bin                 VARCHAR(10),
    rx_pcn                 VARCHAR(20),
    hios_plan_id           VARCHAR(50),
    staging_loaded_at      TIMESTAMP,
    dq_issues              TEXT,
    is_valid               BOOLEAN
);

CREATE OR REPLACE PROCEDURE staging.load_plans()
LANGUAGE plpgsql
AS $$
BEGIN

    TRUNCATE TABLE staging.plans;

    INSERT INTO staging.plans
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
        NOW()                                                               AS staging_loaded_at,

        NULLIF(TRIM(BOTH ', ' FROM CONCAT(
            CASE WHEN plan_id IS NULL                                       THEN 'missing_plan_id, '       ELSE '' END,
            CASE WHEN plan_name IS NULL                                     THEN 'missing_plan_name, '     ELSE '' END,
            CASE WHEN plan_type IS NULL                                     THEN 'missing_plan_type, '     ELSE '' END,
            CASE WHEN effective_date IS NULL                                THEN 'missing_effective_date, ' ELSE '' END,
            CASE WHEN individual_deductible < 0                            THEN 'negative_deductible, '   ELSE '' END,
            CASE WHEN individual_oop_max < individual_deductible           THEN 'oop_less_than_deductible, ' ELSE '' END
        )), '')                                                             AS dq_issues,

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
                ORDER BY effective_date DESC
            ) AS row_num
        FROM raw.plans
        WHERE plan_id IS NOT NULL
    ) ranked
    WHERE row_num = 1;

    RAISE NOTICE 'staging.plans loaded: % rows',  (SELECT COUNT(*) FROM staging.plans);
    RAISE NOTICE 'invalid rows: %',               (SELECT COUNT(*) FROM staging.plans WHERE is_valid = FALSE);
    RAISE NOTICE 'valid rows: %',                 (SELECT COUNT(*) FROM staging.plans WHERE is_valid = TRUE);

END;
$$;
