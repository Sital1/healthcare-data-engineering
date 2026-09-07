{#-
    stg_members — cleansing + dedupe view over healthcare_raw.members

    Materialized as a VIEW and filtered to the loads that dim_member has NOT
    yet consumed. There is no post-hook here: a view has no batch of its own
    to record, and advancing the watermark at build time would empty the view
    before the dimension ever read it. dim_member owns the bookmark and
    advances it only after its rows are safely written.

    Selecting from this view therefore means "unprocessed member changes",
    not "all members". Anything needing current state for every member should
    read dim_member (valid_to IS NULL), not this.
-#}

{{ config(materialized='view') }}

{%- set us_states = [
    'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
    'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
    'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
    'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
    'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY',
    'DC','PR','GU','VI','AS','MP'
] -%}

{%- set state_list = "'" ~ us_states | join("','") ~ "'" -%}

{#- Consumer's bookmark. COALESCE so a missing control row fails OPEN
    (reprocess everything) rather than silently returning zero rows. -#}
{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'dim_member'),
    '0'
)
{%- endset -%}


WITH unprocessed AS (

    SELECT *
    FROM {{ source('healthcare_raw', 'members') }}
    WHERE member_id IS NOT NULL
      AND subscriber_id IS NOT NULL

      -- Filter on the RAW column, not on dlt_load_timestamp(). A predicate on
      -- the bare column can use an ordinary index on _dlt_load_id; wrapping it
      -- in a function would need a matching expression index instead. This
      -- predicate is the entire reason the model stays cheap as raw grows.
      -- dlt load IDs are fixed-width epoch-second strings, so lexical order
      -- matches chronological order.
      AND _dlt_load_id > {{ watermark }}

      -- Only loads dlt finished writing. Without this, a dbt run that lands
      -- mid-load consumes a partial batch and the watermark skips the rest.
      AND _dlt_load_id IN (
            SELECT load_id
            FROM {{ source('healthcare_raw', '_dlt_loads') }}
            WHERE status = 0
      )

),

ranked AS (

    SELECT
        *,
        -- created_at does NOT change when a record is updated, so it cannot
        -- break ties between two versions of a member inside one load.
        -- updated_at can. _dlt_id is the final tiebreak so the result is
        -- deterministic on a rerun.
        --
        -- Postgres has no QUALIFY, so the window function lands in its own
        -- CTE and the next one filters on it.
        ROW_NUMBER() OVER (
            PARTITION BY member_id
            ORDER BY _dlt_load_id DESC, updated_at DESC, _dlt_id DESC
        ) AS row_num
    FROM unprocessed

),

deduped AS (

    SELECT * FROM ranked WHERE row_num = 1

),

cleansed AS (

    SELECT
        member_id,
        subscriber_id,

        -- NULL, not '000000000': a shared sentinel collides every bad-SSN
        -- member into one identity for any downstream matching logic.
        CASE
            WHEN ssn IS NULL                                   THEN NULL
            WHEN LENGTH(TRIM(REPLACE(ssn, '-', ''))) <> 9      THEN NULL
            WHEN TRIM(REPLACE(ssn, '-', '')) !~ '^[0-9]+$'     THEN NULL
            ELSE TRIM(REPLACE(ssn, '-', ''))
        END                                                               AS ssn,

        TRIM(first_name)                                                  AS first_name,
        TRIM(last_name)                                                   AS last_name,
        TRIM(middle_name)                                                 AS middle_name,
        date_of_birth::date                                               AS date_of_birth,

        -- AGE() returns an interval of completed years/months/days, so its
        -- year component is completed years. Extracting the year from a plain
        -- date subtraction, or counting calendar-year boundaries crossed,
        -- would overstate age for anyone who has not had their birthday yet
        -- this year.
        EXTRACT(YEAR FROM AGE(CURRENT_DATE, date_of_birth::date))::int     AS age,

        CASE UPPER(TRIM(gender))
            WHEN 'M' THEN 'Male'
            WHEN 'F' THEN 'Female'
            ELSE 'Unknown'
        END                                                               AS gender,

        TRIM(race_ethnicity)                                              AS race_ethnicity,
        TRIM(preferred_language)                                          AS preferred_language,
        TRIM(address_line1)                                               AS address_line1,
        TRIM(address_line2)                                               AS address_line2,
        TRIM(city)                                                        AS city,
        UPPER(TRIM(state))                                                AS state,
        TRIM(zip_code)                                                    AS zip_code,
        TRIM(REPLACE(phone, '-', ''))                                     AS phone,
        LOWER(TRIM(email))                                                AS email,
        TRIM(group_id)                                                    AS group_id,
        TRIM(relationship_code)                                           AS relationship_code,

        CASE TRIM(relationship_code)
            WHEN '18' THEN 'Self'
            WHEN '01' THEN 'Spouse'
            WHEN '19' THEN 'Child'
            WHEN '53' THEN 'Life Partner'
            WHEN 'G8' THEN 'Other'
            ELSE 'Unknown'
        END                                                               AS relationship_description,

        TRIM(medicare_beneficiary_id)                                     AS medicare_beneficiary_id,
        TRIM(medicaid_id)                                                 AS medicaid_id,

        created_at                                                        AS raw_created_at,
        updated_at                                                        AS raw_updated_at,

        _dlt_load_id                                                      AS src_load_id,
        {{ dlt_load_timestamp() }}                                        AS loaded_at

    FROM deduped

)

SELECT
    c.*,

    -- array_to_string skips NULL elements, so the non-matching CASEs drop out
    -- on their own and there is no trailing-separator cleanup to get wrong.
    -- (Snowflake needed ARRAY_CONSTRUCT_COMPACT for the same effect.)
    NULLIF(
        array_to_string(
            ARRAY[
                CASE WHEN c.date_of_birth IS NULL                THEN 'missing_dob'      END,
                CASE WHEN c.date_of_birth > CURRENT_DATE         THEN 'future_dob'       END,
                CASE WHEN c.date_of_birth < DATE '1900-01-01'    THEN 'implausible_dob'  END,
                CASE WHEN c.ssn IS NULL                          THEN 'missing_or_invalid_ssn' END,
                CASE WHEN c.email IS NULL                        THEN 'missing_email'    END,
                CASE WHEN c.state IS NULL                        THEN 'missing_state'    END,
                CASE WHEN c.state IS NOT NULL
                      AND c.state NOT IN ({{ state_list }})      THEN 'invalid_state'    END,
                CASE WHEN c.zip_code IS NOT NULL
                      AND c.zip_code !~ '^[0-9]{5}(-?[0-9]{4})?$'
                                                                 THEN 'invalid_zip'      END
            ]::text[],
            ', '
        ),
        ''
    )                                                                     AS dq_issues,

    -- STRUCTURAL validity only. dim_member filters on this, so anything
    -- FALSE here is excluded from the dimension entirely and that member
    -- silently freezes at whatever version they last had.
    --
    -- Missing email / missing SSN / missing state are completeness problems,
    -- not identity problems -- a large share of members legitimately have no
    -- email on file. They are reported in dq_issues and still flow through.
    -- Only genuinely corrupt rows are blocked.
    CASE
        WHEN c.date_of_birth > CURRENT_DATE            THEN FALSE
        WHEN c.date_of_birth < DATE '1900-01-01'       THEN FALSE
        ELSE TRUE
    END                                                                   AS is_valid

FROM cleansed c
