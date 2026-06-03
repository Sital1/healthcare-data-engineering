CREATE SCHEMA IF NOT EXISTS dimensions;

CREATE TABLE IF NOT EXISTS dimensions.provider (

    provider_key           BIGSERIAL        PRIMARY KEY,
    pcp_id                 VARCHAR(20)      NOT NULL,

    -- scd2 tracked
    npi                    CHAR(10),
    first_name             VARCHAR(100),
    last_name              VARCHAR(100),
    specialty              VARCHAR(100),
    group_practice         VARCHAR(200),
    address                VARCHAR(200),
    state                  CHAR(2),
    panel_capacity         INT,

    -- scd1 overwrite
    accepting_new_patients BOOLEAN,

    -- scd2 validity
    scd_valid_from         DATE             NOT NULL,
    scd_valid_to           DATE,
    scd_is_current         BOOLEAN          NOT NULL DEFAULT TRUE,

    dim_created_at         TIMESTAMP        DEFAULT NOW()
);

CREATE OR REPLACE PROCEDURE dimensions.load_provider()
LANGUAGE plpgsql
AS $$
DECLARE
    v_expired_count  INT;
    v_inserted_count INT;
BEGIN

    -- step 1: first load
    IF (SELECT COUNT(*) FROM dimensions.provider) = 0 THEN

        INSERT INTO dimensions.provider (
            pcp_id,
            npi, first_name, last_name, specialty, group_practice, address, state, panel_capacity,
            accepting_new_patients,
            scd_valid_from, scd_valid_to, scd_is_current,
            dim_created_at
        )
        SELECT
            pcp_id,
            npi, first_name, last_name, specialty, group_practice, address, state, panel_capacity,
            accepting_new_patients,
            '1900-01-01', NULL, TRUE,   -- scd_valid_from sentinel for first/historical load
            NOW()
        FROM staging.providers
        WHERE is_valid = TRUE;

        RAISE NOTICE 'First load: % providers inserted', (SELECT COUNT(*) FROM dimensions.provider);
        RETURN;

    END IF;

    -- step 2: expire changed rows
    UPDATE dimensions.provider dp
    SET
        scd_valid_to   = CURRENT_DATE - 1,
        scd_is_current = FALSE
    FROM staging.providers sp
    WHERE dp.pcp_id         = sp.pcp_id
      AND dp.scd_is_current = TRUE
      AND sp.is_valid        = TRUE
      AND (
            dp.npi            IS DISTINCT FROM sp.npi
         OR dp.first_name     IS DISTINCT FROM sp.first_name
         OR dp.last_name      IS DISTINCT FROM sp.last_name
         OR dp.specialty      IS DISTINCT FROM sp.specialty
         OR dp.group_practice IS DISTINCT FROM sp.group_practice
         OR dp.address        IS DISTINCT FROM sp.address
         OR dp.state          IS DISTINCT FROM sp.state
         OR dp.panel_capacity IS DISTINCT FROM sp.panel_capacity
      );

    GET DIAGNOSTICS v_expired_count = ROW_COUNT;
    RAISE NOTICE 'Expired % provider versions', v_expired_count;

    -- step 3: insert new versions
    INSERT INTO dimensions.provider (
        pcp_id,
        npi, first_name, last_name, specialty, group_practice, address, state, panel_capacity,
        accepting_new_patients,
        scd_valid_from, scd_valid_to, scd_is_current,
        dim_created_at
    )
    SELECT
        sp.pcp_id,
        sp.npi, sp.first_name, sp.last_name, sp.specialty, sp.group_practice, sp.address, sp.state, sp.panel_capacity,
        sp.accepting_new_patients,
        CURRENT_DATE, NULL, TRUE,
        NOW()
    FROM staging.providers sp
    WHERE sp.is_valid = TRUE
      AND NOT EXISTS (
            SELECT 1
            FROM dimensions.provider dp
            WHERE dp.pcp_id         = sp.pcp_id
              AND dp.scd_is_current = TRUE
      );

    GET DIAGNOSTICS v_inserted_count = ROW_COUNT;
    RAISE NOTICE 'Inserted % new provider versions', v_inserted_count;

    -- step 4: scd1 overwrite
    UPDATE dimensions.provider dp
    SET
        accepting_new_patients = sp.accepting_new_patients
    FROM staging.providers sp
    WHERE dp.pcp_id         = sp.pcp_id
      AND dp.scd_is_current = TRUE
      AND sp.is_valid        = TRUE;

    RAISE NOTICE 'dimensions.provider load complete — total current rows: %',
        (SELECT COUNT(*) FROM dimensions.provider WHERE scd_is_current = TRUE);

END;
$$;
