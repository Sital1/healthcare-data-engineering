{#-
    stg_pcp_assignment — cleansing + dedupe view over healthcare_raw.pcp_assignment

    Same mechanism as the other staging views: a VIEW filtered to loads
    fact_pcp_assignment has NOT yet consumed. No post-hook here --
    fact_pcp_assignment owns the bookmark (etl_control.last_load_id for
    'fact_pcp_assignment') and advances it only after its rows are safely
    written.

    pcp_id LIKE 'PCP_INVALID%' is deliberately NOT structural, same reasoning
    as orphan_member_id on stg_enrollment: excluding it here would silently
    drop the row before fact_pcp_assignment's point-in-time join against
    dim_provider ever runs, defeating the provider_key IS NOT NULL test.
    Flows through flagged instead.

    is_active is a genuine source-provided column here (PCP_ASSIGNMENT sends
    it directly), not something derived from CURRENT_DATE -- unlike
    dim_group's is_active, it doesn't have the calendar-drift problem and is
    safe to pass through as-is.
-#}

{{ config(materialized='view') }}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'fact_pcp_assignment'),
    '0'
)
{%- endset -%}


WITH unprocessed AS (

    SELECT
        *,
        COUNT(*) OVER (PARTITION BY assignment_id, _dlt_load_id) AS dup_count_in_load
    FROM {{ source('healthcare_raw', 'pcp_assignment') }}
    WHERE assignment_id IS NOT NULL

      AND _dlt_load_id > {{ watermark }}

      AND _dlt_load_id IN (
            SELECT load_id
            FROM {{ source('healthcare_raw', '_dlt_loads') }}
            WHERE status = 0
      )

),

ranked AS (

    SELECT
        *,
        -- No updated_at here either -- created_at is the best tiebreak
        -- available, same situation as GROUPS. Postgres has no QUALIFY,
        -- hence the extra CTE.
        ROW_NUMBER() OVER (
            PARTITION BY assignment_id
            ORDER BY _dlt_load_id DESC, created_at DESC, _dlt_id DESC
        ) AS row_num
    FROM unprocessed

),

deduped AS (

    SELECT * FROM ranked WHERE row_num = 1

),

cleansed AS (

    SELECT
        assignment_id,
        TRIM(member_id)                                                   AS member_id,
        TRIM(enrollment_id)                                               AS enrollment_id,
        TRIM(pcp_id)                                                      AS pcp_id,
        effective_date::date                                              AS effective_date,

        -- PCP_ASSIGNMENT's date columns arrive as genuine timestamps
        -- (correctly inferred by dlt) -- a plain ::date cast is correct here,
        -- same as stg_enrollment/stg_billing.
        termination_date::date                                            AS termination_date,
        TRIM(assignment_source)                                           AS assignment_source,
        is_active,

        created_at                                                        AS raw_created_at,
        _dlt_load_id                                                      AS src_load_id,
        {{ dlt_load_timestamp() }}                                        AS loaded_at

    FROM deduped

)

-- No join back to `deduped` here, unlike the other staging views: this one
-- never had a duplicate_assignment_id_in_load flag in dq_issues, so
-- dup_count_in_load is computed in `unprocessed` for symmetry and simply
-- never read. Add the flag and the join together if it is ever wanted.
SELECT
    c.*,

    NULLIF(
        array_to_string(
            ARRAY[
                CASE WHEN c.member_id IS NULL                     THEN 'missing_member_id' END,
                CASE WHEN c.pcp_id IS NULL                        THEN 'missing_pcp_id' END,
                CASE WHEN c.effective_date IS NULL                THEN 'missing_effective_date' END,
                CASE WHEN c.enrollment_id IS NULL                 THEN 'missing_enrollment_id' END,
                CASE WHEN c.termination_date IS NOT NULL
                      AND c.termination_date < c.effective_date   THEN 'termination_before_effective' END,
                CASE WHEN c.pcp_id LIKE 'PCP_INVALID%'            THEN 'orphan_pcp_id' END
            ]::text[],
            ', '
        ),
        ''
    )                                                                     AS dq_issues,

    -- STRUCTURAL validity only. fact_pcp_assignment filters on this.
    --
    -- member_id/pcp_id/effective_date are structural: without them the row
    -- can't attempt the point-in-time joins that are the fact's purpose. A
    -- termination before the effective date is a logical impossibility.
    -- enrollment_id is a degenerate dimension here (a carried reference, not
    -- a join key this fact resolves), so missing it is a completeness
    -- problem, not structural. orphan_pcp_id is deliberately NOT here, same
    -- reasoning as orphan_member_id on stg_enrollment.
    CASE
        WHEN c.member_id IS NULL                                    THEN FALSE
        WHEN c.pcp_id IS NULL                                       THEN FALSE
        WHEN c.effective_date IS NULL                               THEN FALSE
        WHEN c.termination_date IS NOT NULL
             AND c.termination_date < c.effective_date              THEN FALSE
        ELSE TRUE
    END                                                                   AS is_valid

FROM cleansed c
