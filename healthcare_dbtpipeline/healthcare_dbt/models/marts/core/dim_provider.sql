SELECT
pcp_id,
npi, first_name, last_name, specialty, group_practice, address, state,
accepting_new_patients, panel_capacity
FROM {{ ref('stg_providers') }}
WHERE is_valid = TRUE
