{#-
    Every member's timeline in dim_member must be one clean run of versions:

      - no interval that ends before it starts
      - each version starts the day after the previous one ends
        (valid_to is INCLUSIVE, so next valid_from = valid_to + 1: no gap,
        no overlap)
      - exactly one current version (valid_to IS NULL), and it is the last one
      - the first version starts at the 1900-01-01 sentinel, so facts dated
        before the member's first recorded change still resolve

    These are exactly the ways the old close-and-append dim_member broke on a
    late, backdated change (MBR0000940: an inverted Newtown row and two
    versions covering the same dates). dim_member now rebuilds timelines by
    business date and should never produce any of them.

    Returns one row per violation; any row fails the test.
-#}

{{ config(severity = 'error') }}

WITH ordered AS (

    SELECT
        member_id,
        member_key,
        valid_from,
        valid_to,
        LAG(valid_from)  OVER (PARTITION BY member_id ORDER BY valid_from) AS prev_valid_from,
        LEAD(valid_from) OVER (PARTITION BY member_id ORDER BY valid_from) AS next_valid_from,
        COUNT(*) FILTER (WHERE valid_to IS NULL) OVER (PARTITION BY member_id) AS current_versions
    FROM {{ ref('dim_member') }}

),

checked AS (

    SELECT
        *,
        CASE
            WHEN valid_to IS NOT NULL AND valid_to < valid_from
                THEN 'interval ends before it starts'
            WHEN current_versions <> 1
                THEN 'member has ' || current_versions || ' current versions (expected 1)'
            WHEN next_valid_from IS NOT NULL AND valid_to IS NULL
                THEN 'current version is not the last one'
            WHEN next_valid_from IS NOT NULL AND next_valid_from <> valid_to + 1
                THEN 'gap or overlap with the next version'
            WHEN prev_valid_from IS NULL AND valid_from <> DATE '1900-01-01'
                THEN 'first version does not start at 1900-01-01'
        END AS problem
    FROM ordered

)

SELECT member_id, member_key, valid_from, valid_to, next_valid_from, problem
FROM checked
WHERE problem IS NOT NULL
