SELECT
member_id,
ssn, first_name, last_name, middle_name,
date_of_birth, age, gender,
address_line1, address_line2, city, state, zip_code,
phone, email,
preferred_language, race_ethnicity,
relationship_code, relationship_description,
medicare_beneficiary_id, medicaid_id, group_id
FROM  {{ ref('stg_members') }}
WHERE is_valid = TRUE