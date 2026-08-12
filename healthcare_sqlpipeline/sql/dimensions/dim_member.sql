CREATE SCHEMA IF NOT EXISTS dimensions;

CREATE TABLE IF NOT EXISTS dimensions.member (
    member_key               BIGSERIAL       PRIMARY KEY,
    member_id                VARCHAR(20)     NOT NULL,

    -- scd 2
    ssn                      CHAR(9),
    first_name               VARCHAR(100),
    last_name                VARCHAR(100),
    middle_name              VARCHAR(100),
    date_of_birth            DATE,
    age                      INT,
    gender                   VARCHAR(10),
    address_line1            VARCHAR(200),
    address_line2            VARCHAR(200),
    city                     VARCHAR(100),
    state                    CHAR(2),
    zip_code                 VARCHAR(10),
    phone                    VARCHAR(15),
    email                    VARCHAR(255),

    -- scd 1
    preferred_language       VARCHAR(100),
    race_ethnicity           VARCHAR(100),
    relationship_code        VARCHAR(5),
    relationship_description VARCHAR(50),
    medicare_beneficiary_id  VARCHAR(30),
    medicaid_id              VARCHAR(30),
    group_id                 VARCHAR(20),

    -- SCD2 dates
    scd_valid_from           DATE            NOT NULL,
    scd_valid_to             DATE,
    scd_is_current           BOOLEAN         NOT NULL DEFAULT TRUE,

    dim_created_at           TIMESTAMP       DEFAULT NOW()
);

-- =============================================================================
-- Stored procedure: SCD2 load
-- Step 1 (first load)  : bulk insert all valid staging records
-- Step 2 (expire)      : close out rows where tracked columns changed
-- Step 3 (insert new)  : insert new versions for changed + new members
-- Step 4 (scd1 update) : overwrite non-tracked columns on current rows
-- =============================================================================
CREATE OR REPLACE PROCEDURE dimensions.load_member()
LANGUAGE plpgsql
AS $$
DECLARE
    v_expired_count  INT;
    v_inserted_count INT;
BEGIN

    -- -------------------------------------------------------------------------
    -- Step 1: first load — bulk insert when table is empty
    -- -------------------------------------------------------------------------
    IF (SELECT COUNT(*) FROM dimensions.member) = 0 THEN

        INSERT INTO dimensions.member (
            member_id,
            ssn, first_name, last_name, middle_name,
            date_of_birth, age, gender,
            address_line1, address_line2, city, state, zip_code,
            phone, email,
            preferred_language, race_ethnicity,
            relationship_code, relationship_description,
            medicare_beneficiary_id, medicaid_id, group_id,
            scd_valid_from, scd_valid_to, scd_is_current,
            dim_created_at
        )
        SELECT
            member_id,
            ssn, first_name, last_name, middle_name,
            date_of_birth, age, gender,
            address_line1, address_line2, city, state, zip_code,
            phone, email,
            preferred_language, race_ethnicity,
            relationship_code, relationship_description,
            medicare_beneficiary_id, medicaid_id, group_id,
            '1900-01-01',   -- scd_valid_from (sentinel for first/historical load)
            NULL,           -- scd_valid_to (open-ended, current record)
            TRUE,           -- scd_is_current
            NOW()
        FROM staging.members
        WHERE is_valid = TRUE;

        RAISE NOTICE 'First load: % members inserted', (SELECT COUNT(*) FROM dimensions.member);
        RETURN;

    END IF;

 
    UPDATE dimensions.member dm
    SET
        scd_valid_to   = CURRENT_DATE - 1,
        scd_is_current = FALSE
    FROM staging.members sm
    WHERE dm.member_id      = sm.member_id
      AND dm.scd_is_current = TRUE
      AND sm.is_valid        = TRUE
      AND (
            dm.ssn            IS DISTINCT FROM sm.ssn
         OR dm.first_name     IS DISTINCT FROM sm.first_name
         OR dm.last_name      IS DISTINCT FROM sm.last_name
         OR dm.middle_name    IS DISTINCT FROM sm.middle_name
         OR dm.date_of_birth  IS DISTINCT FROM sm.date_of_birth
         OR dm.gender         IS DISTINCT FROM sm.gender
         OR dm.address_line1  IS DISTINCT FROM sm.address_line1
         OR dm.address_line2  IS DISTINCT FROM sm.address_line2
         OR dm.city           IS DISTINCT FROM sm.city
         OR dm.state          IS DISTINCT FROM sm.state
         OR dm.zip_code       IS DISTINCT FROM sm.zip_code
         OR dm.phone          IS DISTINCT FROM sm.phone
         OR dm.email          IS DISTINCT FROM sm.email
      );

    GET DIAGNOSTICS v_expired_count = ROW_COUNT;
    RAISE NOTICE 'Expired % member versions', v_expired_count;


    INSERT INTO dimensions.member (
        member_id,
        ssn, first_name, last_name, middle_name,
        date_of_birth, age, gender,
        address_line1, address_line2, city, state, zip_code,
        phone, email,
        preferred_language, race_ethnicity,
        relationship_code, relationship_description,
        medicare_beneficiary_id, medicaid_id, group_id,
        scd_valid_from, scd_valid_to, scd_is_current,
        dim_created_at
    )
    SELECT
        sm.member_id,
        sm.ssn, sm.first_name, sm.last_name, sm.middle_name,
        sm.date_of_birth, sm.age, sm.gender,
        sm.address_line1, sm.address_line2, sm.city, sm.state, sm.zip_code,
        sm.phone, sm.email,
        sm.preferred_language, sm.race_ethnicity,
        sm.relationship_code, sm.relationship_description,
        sm.medicare_beneficiary_id, sm.medicaid_id, sm.group_id,
        CURRENT_DATE,   -- scd_valid_from
        NULL,           -- scd_valid_to
        TRUE,           -- scd_is_current
        NOW()
    FROM staging.members sm
    WHERE sm.is_valid = TRUE
      AND NOT EXISTS (
            SELECT 1
            FROM dimensions.member dm
            WHERE dm.member_id      = sm.member_id
              AND dm.scd_is_current = TRUE
      );

    GET DIAGNOSTICS v_inserted_count = ROW_COUNT;
    RAISE NOTICE 'Inserted % new member versions', v_inserted_count;


    UPDATE dimensions.member dm
    SET
        preferred_language       = sm.preferred_language,
        race_ethnicity           = sm.race_ethnicity,
        relationship_code        = sm.relationship_code,
        relationship_description = sm.relationship_description,
        medicare_beneficiary_id  = sm.medicare_beneficiary_id,
        medicaid_id              = sm.medicaid_id,
        group_id                 = sm.group_id
    FROM staging.members sm
    WHERE dm.member_id      = sm.member_id
      AND dm.scd_is_current = TRUE
      AND sm.is_valid        = TRUE;

    RAISE NOTICE 'dimensions.member load complete — total current rows: %',
        (SELECT COUNT(*) FROM dimensions.member WHERE scd_is_current = TRUE);

END;
$$;
