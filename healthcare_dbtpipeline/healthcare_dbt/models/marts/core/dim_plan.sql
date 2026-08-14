SELECT
plan_id,
plan_name, plan_type, metal_tier, network_id, formulary_id,
individual_deductible, family_deductible, individual_oop_max, family_oop_max,
pcp_copay, specialist_copay,
effective_date, termination_date,
rx_bin, rx_pcn, hios_plan_id
FROM {{ ref('stg_plans') }}
WHERE is_valid = TRUE
