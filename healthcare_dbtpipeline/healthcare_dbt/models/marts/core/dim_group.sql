SELECT
group_id,
group_name, group_type, sic_code, state,
effective_date, termination_date, total_employees, broker_id
FROM {{ ref('stg_groups') }}
WHERE is_valid = TRUE
