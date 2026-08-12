CREATE SCHEMA IF NOT EXISTS dimensions;

CREATE TABLE IF NOT EXISTS dimensions.group (

    group_key              BIGSERIAL        PRIMARY KEY,
    group_id               VARCHAR(20)      NOT NULL,

    -- scd2 tracked
    group_name             VARCHAR(200),
    sic_code               VARCHAR(10),
    state                  CHAR(2),
    effective_date         DATE,
    termination_date       DATE,
    total_employees        INT,

    -- scd1 overwrite
    group_type             VARCHAR(50),
    broker_id              VARCHAR(20),

    -- scd2 validity
    scd_valid_from         DATE             NOT NULL,
    scd_valid_to           DATE,
    scd_is_current         BOOLEAN          NOT NULL DEFAULT TRUE,

    dim_created_at         TIMESTAMP        DEFAULT NOW()
);

CREATE OR REPLACE PROCEDURE dimensions.load_group()
LANGUAGE plpgsql
AS $$
DECLARE
    v_expired_count  INT;
    v_inserted_count INT;
BEGIN

    -- step 1: first load
    IF (SELECT COUNT(*) FROM dimensions.group) = 0 THEN

        INSERT INTO dimensions.group (
            group_id,
            group_name, sic_code, state, effective_date, termination_date, total_employees,
            group_type, broker_id,
            scd_valid_from, scd_valid_to, scd_is_current,
            dim_created_at
        )
        SELECT
            group_id,
            group_name, sic_code, state, effective_date, termination_date, total_employees,
            group_type, broker_id,
            '1900-01-01', NULL, TRUE,   -- scd_valid_from sentinel for first/historical load
            NOW()
        FROM staging.groups
        WHERE is_valid = TRUE;

        RAISE NOTICE 'First load: % groups inserted', (SELECT COUNT(*) FROM dimensions.group);
        RETURN;

    END IF;

    -- step 2: expire changed rows
    UPDATE dimensions.group dg
    SET
        scd_valid_to   = CURRENT_DATE - 1,
        scd_is_current = FALSE
    FROM staging.groups sg
    WHERE dg.group_id       = sg.group_id
      AND dg.scd_is_current = TRUE
      AND sg.is_valid        = TRUE
      AND (
            dg.group_name        IS DISTINCT FROM sg.group_name
         OR dg.sic_code          IS DISTINCT FROM sg.sic_code
         OR dg.state             IS DISTINCT FROM sg.state
         OR dg.effective_date    IS DISTINCT FROM sg.effective_date
         OR dg.termination_date  IS DISTINCT FROM sg.termination_date
         OR dg.total_employees   IS DISTINCT FROM sg.total_employees
      );

    GET DIAGNOSTICS v_expired_count = ROW_COUNT;
    RAISE NOTICE 'Expired % group versions', v_expired_count;

    -- step 3: insert new versions
    INSERT INTO dimensions.group (
        group_id,
        group_name, sic_code, state, effective_date, termination_date, total_employees,
        group_type, broker_id,
        scd_valid_from, scd_valid_to, scd_is_current,
        dim_created_at
    )
    SELECT
        sg.group_id,
        sg.group_name, sg.sic_code, sg.state, sg.effective_date, sg.termination_date, sg.total_employees,
        sg.group_type, sg.broker_id,
        CURRENT_DATE, NULL, TRUE,
        NOW()
    FROM staging.groups sg
    WHERE sg.is_valid = TRUE
      AND NOT EXISTS (
            SELECT 1
            FROM dimensions.group dg
            WHERE dg.group_id       = sg.group_id
              AND dg.scd_is_current = TRUE
      );

    GET DIAGNOSTICS v_inserted_count = ROW_COUNT;
    RAISE NOTICE 'Inserted % new group versions', v_inserted_count;

    -- step 4: scd1 overwrite
    UPDATE dimensions.group dg
    SET
        group_type = sg.group_type,
        broker_id  = sg.broker_id
    FROM staging.groups sg
    WHERE dg.group_id       = sg.group_id
      AND dg.scd_is_current = TRUE
      AND sg.is_valid        = TRUE;

    RAISE NOTICE 'dimensions.group load complete — total current rows: %',
        (SELECT COUNT(*) FROM dimensions.group WHERE scd_is_current = TRUE);

END;
$$;
