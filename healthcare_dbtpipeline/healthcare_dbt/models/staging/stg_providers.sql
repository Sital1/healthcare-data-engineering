SELECT
    TRIM(pcp_id)                                                        AS pcp_id,
    TRIM(npi)                                                           AS npi,
    TRIM(first_name)                                                    AS first_name,
    TRIM(last_name)                                                     AS last_name,
    TRIM(specialty)                                                     AS specialty,
    TRIM(group_practice)                                                AS group_practice,
    TRIM(address)                                                       AS address,
    UPPER(TRIM(state))                                                  AS state,
    accepting_new_patients,
    panel_capacity,
    {{ dlt_load_timestamp() }}                                                 AS loaded_at,

    NULLIF(TRIM(CONCAT(
        CASE WHEN pcp_id IS NULL                                        THEN 'missing_pcp_id, '         ELSE '' END,
        CASE WHEN npi IS NULL                                           THEN 'missing_npi, '             ELSE '' END,
        CASE WHEN npi IS NOT NULL AND LENGTH(TRIM(npi)) <> 10          THEN 'invalid_npi_length, '      ELSE '' END,
        CASE WHEN npi IS NOT NULL AND NOT REGEXP_LIKE(TRIM(npi), '^[0-9]+$') THEN 'non_numeric_npi, '  ELSE '' END,
        CASE WHEN first_name IS NULL                                    THEN 'missing_first_name, '      ELSE '' END,
        CASE WHEN last_name IS NULL                                     THEN 'missing_last_name, '       ELSE '' END,
        CASE WHEN panel_capacity IS NULL OR panel_capacity <= 0        THEN 'invalid_panel_capacity, '  ELSE '' END
    ), ', '), '')                                                       AS dq_issues,

    CASE
        WHEN pcp_id IS NULL                                             THEN FALSE
        WHEN npi IS NULL                                                THEN FALSE
        WHEN LENGTH(TRIM(npi)) <> 10                                   THEN FALSE
        WHEN NOT REGEXP_LIKE(TRIM(npi), '^[0-9]+$')                    THEN FALSE
        WHEN first_name IS NULL                                         THEN FALSE
        WHEN last_name IS NULL                                          THEN FALSE
        WHEN panel_capacity IS NULL OR panel_capacity <= 0             THEN FALSE
        ELSE TRUE
    END                                                                 AS is_valid

FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY pcp_id
            ORDER BY {{ dlt_load_timestamp() }} DESC
        ) AS row_num
    FROM {{ source('healthcare_raw', 'PCP_REFERENCE') }}
    WHERE pcp_id IS NOT NULL
) ranked
WHERE row_num = 1