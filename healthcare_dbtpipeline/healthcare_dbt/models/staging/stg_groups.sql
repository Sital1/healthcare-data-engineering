SELECT
    group_id,
    TRIM(group_name)                                                    AS group_name,
    TRIM(group_type)                                                    AS group_type,
    TRIM(sic_code)                                                      AS sic_code,
    UPPER(TRIM(state))                                                  AS state,
    DATE(effective_date)                                                AS effective_date,
    DATE(termination_date)                                              AS termination_date,
    total_employees,
    TRIM(broker_id)                                                     AS broker_id,
    created_at                                                          AS raw_created_at,
    {{ dlt_load_timestamp() }}                                                 AS loaded_at,

    NULLIF(TRIM(CONCAT(
        CASE WHEN group_name IS NULL                                    THEN 'missing_group_name, '  ELSE '' END,
        CASE WHEN group_type IS NULL                                    THEN 'missing_group_type, '  ELSE '' END,
        CASE WHEN sic_code IS NULL                                      THEN 'missing_sic_code, '    ELSE '' END,
        CASE WHEN state IS NULL                                         THEN 'missing_state, '       ELSE '' END,
        CASE WHEN state IS NOT NULL AND UPPER(TRIM(state)) NOT IN (
            'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
            'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
            'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
            'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
            'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY',
            'DC','PR','GU','VI','AS','MP'
        )                                                               THEN 'invalid_state, '       ELSE '' END
    ), ', '), '')                                                       AS dq_issues,

    CASE
        WHEN group_name IS NULL                                         THEN FALSE
        WHEN group_type IS NULL                                         THEN FALSE
        WHEN sic_code IS NULL                                           THEN FALSE
        WHEN state IS NULL                                              THEN FALSE
        WHEN UPPER(TRIM(state)) NOT IN (
            'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
            'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
            'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
            'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
            'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY',
            'DC','PR','GU','VI','AS','MP'
        )                                                               THEN FALSE
        ELSE TRUE
    END                                                                 AS is_valid

FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY group_id
            ORDER BY
                {{ dlt_load_timestamp() }} DESC,
                created_at DESC,
                CASE WHEN group_name = 'DUPLICATE GROUP - DQ' THEN 1 ELSE 0 END ASC,
                LENGTH(group_name) ASC
        ) AS row_num
    FROM {{ source('healthcare_raw', 'GROUPS') }}
    WHERE group_id IS NOT NULL
) ranked
WHERE row_num = 1