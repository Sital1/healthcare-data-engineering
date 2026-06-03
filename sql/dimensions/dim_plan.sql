CREATE SCHEMA IF NOT EXISTS dimensions;

CREATE TABLE IF NOT EXISTS dimensions.plan (


    plan_key               BIGSERIAL        PRIMARY KEY,
    plan_id                VARCHAR(20)      NOT NULL,

    plan_name              VARCHAR(200),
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

    plan_type              VARCHAR(50),
    hios_plan_id           VARCHAR(50),

    scd_valid_from         DATE             NOT NULL,
    scd_valid_to           DATE,
    scd_is_current         BOOLEAN          NOT NULL DEFAULT TRUE,

    dim_created_at         TIMESTAMP        DEFAULT NOW()
);

-- =============================================================================
-- Stored procedure: SCD2 load
-- =============================================================================
CREATE OR REPLACE PROCEDURE dimensions.load_plan()
LANGUAGE plpgsql
AS $$
DECLARE
    v_expired_count  INT;
    v_inserted_count INT;
BEGIN


    IF (SELECT COUNT(*) FROM dimensions.plan) = 0 THEN

        INSERT INTO dimensions.plan (
            plan_id,
            plan_name, metal_tier, network_id, formulary_id,
            individual_deductible, family_deductible,
            individual_oop_max, family_oop_max,
            pcp_copay, specialist_copay,
            effective_date, termination_date,
            rx_bin, rx_pcn,
            plan_type, hios_plan_id,
            scd_valid_from, scd_valid_to, scd_is_current,
            dim_created_at
        )
        SELECT
            plan_id,
            plan_name, metal_tier, network_id, formulary_id,
            individual_deductible, family_deductible,
            individual_oop_max, family_oop_max,
            pcp_copay, specialist_copay,
            effective_date, termination_date,
            rx_bin, rx_pcn,
            plan_type, hios_plan_id,
            '1900-01-01', NULL, TRUE,   -- scd_valid_from sentinel for first/historical load
            NOW()
        FROM staging.plans
        WHERE is_valid = TRUE;

        RAISE NOTICE 'First load: % plans inserted', (SELECT COUNT(*) FROM dimensions.plan);
        RETURN;

    END IF;


    UPDATE dimensions.plan dp
    SET
        scd_valid_to   = CURRENT_DATE - 1,
        scd_is_current = FALSE
    FROM staging.plans sp
    WHERE dp.plan_id        = sp.plan_id
      AND dp.scd_is_current = TRUE
      AND sp.is_valid        = TRUE
      AND (
            dp.plan_name             IS DISTINCT FROM sp.plan_name
         OR dp.metal_tier            IS DISTINCT FROM sp.metal_tier
         OR dp.network_id            IS DISTINCT FROM sp.network_id
         OR dp.formulary_id          IS DISTINCT FROM sp.formulary_id
         OR dp.individual_deductible IS DISTINCT FROM sp.individual_deductible
         OR dp.family_deductible     IS DISTINCT FROM sp.family_deductible
         OR dp.individual_oop_max    IS DISTINCT FROM sp.individual_oop_max
         OR dp.family_oop_max        IS DISTINCT FROM sp.family_oop_max
         OR dp.pcp_copay             IS DISTINCT FROM sp.pcp_copay
         OR dp.specialist_copay      IS DISTINCT FROM sp.specialist_copay
         OR dp.effective_date        IS DISTINCT FROM sp.effective_date
         OR dp.termination_date      IS DISTINCT FROM sp.termination_date
         OR dp.rx_bin                IS DISTINCT FROM sp.rx_bin
         OR dp.rx_pcn                IS DISTINCT FROM sp.rx_pcn
      );

    GET DIAGNOSTICS v_expired_count = ROW_COUNT;
    RAISE NOTICE 'Expired % plan versions', v_expired_count;


    INSERT INTO dimensions.plan (
        plan_id,
        plan_name, metal_tier, network_id, formulary_id,
        individual_deductible, family_deductible,
        individual_oop_max, family_oop_max,
        pcp_copay, specialist_copay,
        effective_date, termination_date,
        rx_bin, rx_pcn,
        plan_type, hios_plan_id,
        scd_valid_from, scd_valid_to, scd_is_current,
        dim_created_at
    )
    SELECT
        sp.plan_id,
        sp.plan_name, sp.metal_tier, sp.network_id, sp.formulary_id,
        sp.individual_deductible, sp.family_deductible,
        sp.individual_oop_max, sp.family_oop_max,
        sp.pcp_copay, sp.specialist_copay,
        sp.effective_date, sp.termination_date,
        sp.rx_bin, sp.rx_pcn,
        sp.plan_type, sp.hios_plan_id,
        CURRENT_DATE, NULL, TRUE,
        NOW()
    FROM staging.plans sp
    WHERE sp.is_valid = TRUE
      AND NOT EXISTS (
            SELECT 1
            FROM dimensions.plan dp
            WHERE dp.plan_id        = sp.plan_id
              AND dp.scd_is_current = TRUE
      );

    GET DIAGNOSTICS v_inserted_count = ROW_COUNT;
    RAISE NOTICE 'Inserted % new plan versions', v_inserted_count;


    UPDATE dimensions.plan dp
    SET
        plan_type    = sp.plan_type,
        hios_plan_id = sp.hios_plan_id
    FROM staging.plans sp
    WHERE dp.plan_id        = sp.plan_id
      AND dp.scd_is_current = TRUE
      AND sp.is_valid        = TRUE;

    RAISE NOTICE 'dimensions.plan load complete — total current rows: %',
        (SELECT COUNT(*) FROM dimensions.plan WHERE scd_is_current = TRUE);

END;
$$;
