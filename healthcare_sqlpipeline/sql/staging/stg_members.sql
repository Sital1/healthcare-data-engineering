-- =============================================================================
-- staging.members
-- Deduplicates raw.members, cleans fields, flags DQ issues.
-- Run after raw tables are loaded.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

-- -----------------------------------------------------------------------------
-- Staging table definition
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.members (
    member_id                VARCHAR(20),
    subscriber_id            VARCHAR(20),
    ssn                      CHAR(9),
    first_name               VARCHAR(100),
    last_name                VARCHAR(100),
    middle_name              VARCHAR(100),
    date_of_birth            DATE,
    age                      INT,
    gender                   VARCHAR(10),
    race_ethnicity           VARCHAR(100),
    preferred_language       VARCHAR(100),
    address_line1            VARCHAR(200),
    address_line2            VARCHAR(200),
    city                     VARCHAR(100),
    state                    CHAR(2),
    zip_code                 VARCHAR(10),
    phone                    VARCHAR(15),
    email                    VARCHAR(255),
    group_id                 VARCHAR(20),
    relationship_code        VARCHAR(5),
    relationship_description VARCHAR(50),
    medicare_beneficiary_id  VARCHAR(30),
    medicaid_id              VARCHAR(30),
    raw_created_at           TIMESTAMP,
    raw_updated_at           TIMESTAMP,
    staging_loaded_at        TIMESTAMP,
    dq_issues                TEXT,
    is_valid                 BOOLEAN
);

-- -----------------------------------------------------------------------------
-- Stored procedure
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE staging.load_members()
LANGUAGE plpgsql
AS $$
BEGIN

    -- full reload: truncate then insert
    TRUNCATE TABLE staging.members;

    INSERT INTO staging.members
    SELECT
        member_id,
        subscriber_id,

        -- SSN: strip dashes, default invalid values to '000000000'
        CASE
            WHEN ssn IS NULL                                                    THEN '000000000'
            WHEN LENGTH(TRIM(REPLACE(ssn, '-', ''))) <> 9                      THEN '000000000'
            WHEN TRIM(REPLACE(ssn, '-', '')) !~ '^\d+$'                        THEN '000000000'
            ELSE TRIM(REPLACE(ssn, '-', ''))
        END AS ssn,

        TRIM(first_name)                                                        AS first_name,
        TRIM(last_name)                                                         AS last_name,
        TRIM(middle_name)                                                       AS middle_name,
        DATE(date_of_birth)                                                     AS date_of_birth,

        -- age derived from date_of_birth
        DATE_PART('year', AGE(CURRENT_DATE, DATE(date_of_birth)))::INT         AS age,

        CASE
            WHEN UPPER(TRIM(gender)) = 'M' THEN 'Male'
            WHEN UPPER(TRIM(gender)) = 'F' THEN 'Female'
            ELSE 'Unknown'
        END                                                                     AS gender,

        TRIM(race_ethnicity)                                                    AS race_ethnicity,
        TRIM(preferred_language)                                                AS preferred_language,
        TRIM(address_line1)                                                     AS address_line1,
        TRIM(address_line2)                                                     AS address_line2,
        TRIM(city)                                                              AS city,
        TRIM(state)                                                             AS state,
        TRIM(zip_code)                                                          AS zip_code,
        TRIM(REPLACE(phone, '-', ''))                                           AS phone,
        TRIM(email)                                                             AS email,
        TRIM(group_id)                                                          AS group_id,
        TRIM(relationship_code)                                                 AS relationship_code,

        CASE TRIM(relationship_code)
            WHEN '18' THEN 'Self'
            WHEN '01' THEN 'Spouse'
            WHEN '19' THEN 'Child'
            WHEN '53' THEN 'Life Partner'
            WHEN 'G8' THEN 'Other'
            ELSE 'Unknown'
        END                                                                     AS relationship_description,

        TRIM(medicare_beneficiary_id)                                           AS medicare_beneficiary_id,
        TRIM(medicaid_id)                                                       AS medicaid_id,
        created_at                                                              AS raw_created_at,
        updated_at                                                              AS raw_updated_at,
        NOW()                                                                   AS staging_loaded_at,

        -- dq_issues: concatenate all issues found on this row
        NULLIF(TRIM(BOTH ', ' FROM CONCAT(
            CASE WHEN date_of_birth IS NULL                                             THEN 'missing_dob, '       ELSE '' END,
            CASE WHEN DATE(date_of_birth) > CURRENT_DATE                                THEN 'future_dob, '        ELSE '' END,
            CASE WHEN ssn IS NULL                                                       THEN 'missing_ssn, '       ELSE '' END,
            CASE WHEN ssn IS NOT NULL AND LENGTH(TRIM(REPLACE(ssn, '-', ''))) <> 9     THEN 'invalid_ssn, '       ELSE '' END,
            CASE WHEN ssn IS NOT NULL AND TRIM(REPLACE(ssn, '-', '')) !~ '^\d+$'       THEN 'non_numeric_ssn, '   ELSE '' END,
            CASE WHEN email IS NULL                                                     THEN 'missing_email, '     ELSE '' END,
            CASE WHEN state IS NULL                                                    THEN 'missing_state, '     ELSE '' END,
            CASE WHEN state IS NOT NULL AND UPPER(TRIM(state)) NOT IN (
                'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
                'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
                'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
                'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
                'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY',
                'DC','PR','GU','VI','AS','MP'
            ) THEN 'invalid_state, ' ELSE '' END
        )), '')                                                                 AS dq_issues,

        -- is_valid: false if any dq issue exists
        CASE
            WHEN date_of_birth IS NULL                                          THEN FALSE
            WHEN DATE(date_of_birth) > CURRENT_DATE                             THEN FALSE
            WHEN ssn IS NULL                                                    THEN FALSE
            WHEN ssn IS NOT NULL AND LENGTH(TRIM(REPLACE(ssn, '-', ''))) <> 9  THEN FALSE
            WHEN ssn IS NOT NULL AND TRIM(REPLACE(ssn, '-', '')) !~ '^\d+$'    THEN FALSE
            WHEN email IS NULL                                                  THEN FALSE
            WHEN state IS NULL                                                 THEN FALSE
            WHEN UPPER(TRIM(state)) NOT IN (
                'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
                'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
                'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
                'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
                'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY',
                'DC','PR','GU','VI','AS','MP'
            ) THEN FALSE
            ELSE TRUE
        END                                                                     AS is_valid

    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY member_id ORDER BY created_at DESC) AS row_num
        FROM raw.members
        WHERE member_id IS NOT NULL
          AND subscriber_id IS NOT NULL
    ) ranked
    WHERE row_num = 1;

    RAISE NOTICE 'staging.members loaded: % rows', (SELECT COUNT(*) FROM staging.members);
    RAISE NOTICE 'invalid rows: %',                (SELECT COUNT(*) FROM staging.members WHERE is_valid = FALSE);
    RAISE NOTICE 'valid rows: %',                  (SELECT COUNT(*) FROM staging.members WHERE is_valid = TRUE);

END;
$$;
