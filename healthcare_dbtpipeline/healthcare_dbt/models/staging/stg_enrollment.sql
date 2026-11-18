{#-
    stg_enrollment — cleansing + dedupe view over healthcare_raw.enrollment

    Same mechanism as the other staging views: a VIEW filtered to loads
    fact_enrollment has NOT yet consumed. No post-hook here -- fact_enrollment
    owns the bookmark (etl_control.last_load_id for 'fact_enrollment') and
    advances it only after its rows are safely written.

    orphan_member_id (member_id LIKE 'MBR_ORPHAN%') is deliberately NOT
    structural here. Excluding it at staging would silently drop the row
    before fact_enrollment's point-in-time join ever runs, which defeats the
    member_key IS NOT NULL test and the Unknown-member placeholder -- both
    built specifically to catch this. Fact tables should never silently lose
    rows over a failed dimension lookup (reconciliation integrity); the row
    flows through, flagged, and the failure surfaces downstream where it's
    actually actionable.
-#}

{{ config(materialized='view') }}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'fact_enrollment'),
    '0'
)
{%- endset -%}


WITH unprocessed AS (

    SELECT
        *,
        COUNT(*) OVER (PARTITION BY enrollment_id, _dlt_load_id) AS dup_count_in_load
    FROM {{ source('healthcare_raw', 'enrollment') }}
    WHERE enrollment_id IS NOT NULL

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
        -- updated_at, not created_at: created_at is fixed at the transaction's
        -- original entry and doesn't move on a retroactive correction, so it
        -- can't break ties between two versions of the same enrollment.
        -- Postgres has no QUALIFY, hence the extra CTE.
        ROW_NUMBER() OVER (
            PARTITION BY enrollment_id
            ORDER BY _dlt_load_id DESC, updated_at DESC, _dlt_id DESC
        ) AS row_num
    FROM unprocessed

),

deduped AS (

    SELECT * FROM ranked WHERE row_num = 1

),

cleansed AS (

    SELECT
        enrollment_id,
        member_id,
        plan_id,
        TRIM(group_id)                                                     AS group_id,
        TRIM(coverage_type)                                                AS coverage_type,
        effective_date::date                                               AS effective_date,

        -- ENROLLMENT's date columns arrive as genuine timestamps, so a plain
        -- ::date cast is correct -- real nulls, no 'NaT' string artifacts to
        -- strip (see stg_groups for that history).
        termination_date::date                                             AS termination_date,

        -- Provenance, not a bitemporal interval: when this transaction was
        -- actually entered, distinct from effective_date/termination_date
        -- (when coverage actually started/ended in the real world). A
        -- retroactive termination is exactly transaction_date landing well
        -- after termination_date.
        transaction_date::date                                             AS transaction_date,

        is_retro_enrollment,
        is_cobra,

        -- All real date/timestamp columns now that RAW is loaded via the
        -- ingest package's Arrow path. Previously these three landed as text
        -- with 'NaT' string literals for the ~94% null rows (dlt inferred
        -- them from the old to_dict("records") path).
        cobra_start_date::date                                             AS cobra_start_date,
        cobra_end_date::date                                               AS cobra_end_date,
        dual_eligible,
        aging_out_term_date::date                                          AS aging_out_term_date,
        TRIM(subscriber_relationship)                                      AS subscriber_relationship,

        CASE TRIM(subscriber_relationship)
            WHEN '18' THEN 'Self'
            WHEN '01' THEN 'Spouse'
            WHEN '19' THEN 'Child'
            WHEN '53' THEN 'Life Partner'
            WHEN 'G8' THEN 'Other'
            ELSE 'Unknown'
        END                                                                AS relationship_description,

        TRIM(enrollment_source)                                            AS enrollment_source,
        TRIM(segment_id)                                                   AS segment_id,

        created_at                                                         AS raw_created_at,
        updated_at                                                         AS raw_updated_at,

        _dlt_load_id                                                       AS src_load_id,
        {{ dlt_load_timestamp() }}                                         AS loaded_at,

        dup_count_in_load

    FROM deduped

)

-- Explicit column list so dup_count_in_load stays internal (Postgres has no
-- `SELECT * EXCLUDE`). See stg_groups for why this is not a join back to
-- `deduped`.
SELECT
    c.enrollment_id,
    c.member_id,
    c.plan_id,
    c.group_id,
    c.coverage_type,
    c.effective_date,
    c.termination_date,
    c.transaction_date,
    c.is_retro_enrollment,
    c.is_cobra,
    c.cobra_start_date,
    c.cobra_end_date,
    c.dual_eligible,
    c.aging_out_term_date,
    c.subscriber_relationship,
    c.relationship_description,
    c.enrollment_source,
    c.segment_id,
    c.raw_created_at,
    c.raw_updated_at,
    c.src_load_id,
    c.loaded_at,

    NULLIF(
        array_to_string(
            ARRAY[
                CASE WHEN c.member_id IS NULL                      THEN 'missing_member_id' END,
                CASE WHEN c.plan_id IS NULL                        THEN 'missing_plan_id' END,
                CASE WHEN c.group_id IS NULL                       THEN 'missing_group_id' END,
                CASE WHEN c.coverage_type IS NULL                  THEN 'missing_coverage_type' END,
                CASE WHEN c.effective_date IS NULL                 THEN 'missing_effective_date' END,
                CASE WHEN c.termination_date IS NOT NULL
                      AND c.termination_date < c.effective_date    THEN 'termination_before_effective' END,
                CASE WHEN c.member_id LIKE 'MBR_ORPHAN%'           THEN 'orphan_member_id' END,
                CASE WHEN c.dup_count_in_load > 1                  THEN 'duplicate_enrollment_id_in_load' END
            ]::text[],
            ', '
        ),
        ''
    )                                                                     AS dq_issues,

    -- STRUCTURAL validity only. fact_enrollment filters on this, so anything
    -- FALSE here is excluded from the fact table entirely.
    --
    -- member_id/plan_id/group_id/effective_date are structural: without
    -- them the row can't even attempt the point-in-time dimension joins that
    -- are the entire purpose of a fact row. A termination before the
    -- effective date is a logical impossibility. orphan_member_id is
    -- deliberately NOT here -- it references something real-shaped that
    -- turns out not to exist, which is a resolvable-at-the-join problem, not
    -- a malformed row. Missing coverage_type is a completeness problem --
    -- reported in dq_issues, still flows through.
    CASE
        WHEN c.member_id IS NULL                                    THEN FALSE
        WHEN c.plan_id IS NULL                                      THEN FALSE
        WHEN c.group_id IS NULL                                     THEN FALSE
        WHEN c.effective_date IS NULL                               THEN FALSE
        WHEN c.termination_date IS NOT NULL
             AND c.termination_date < c.effective_date              THEN FALSE
        ELSE TRUE
    END                                                                   AS is_valid

FROM cleansed c
