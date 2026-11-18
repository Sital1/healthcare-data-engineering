{#-
    stg_plans — cleansing + dedupe view over healthcare_raw.plans

    Same mechanism as stg_groups/stg_members: a VIEW filtered to loads
    dim_plan has NOT yet consumed. No post-hook here -- dim_plan owns the
    bookmark (etl_control.last_load_id for 'dim_plan') and advances it only
    after its rows are safely written.

    PLANS has no created_at or updated_at at all -- not even the
    effective_date-as-created_at convention GROUPS has. The only time signals
    are _dlt_load_id (load time) and effective_date (a real business date,
    same role as it plays for GROUPS). dim_plan is therefore single-time-pair
    SCD2 with the same LEAST(effective_date, loaded_at) clamp dim_group uses,
    not load-time-only as originally assumed.
-#}

{{ config(materialized='view') }}

{#- Consumer's bookmark. COALESCE so a missing control row fails OPEN
    (reprocess everything) rather than silently returning zero rows. -#}
{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'dim_plan'),
    '0'
)
{%- endset -%}


WITH unprocessed AS (

    SELECT
        *,
        -- Visibility into same-load identity collisions, computed BEFORE
        -- dedup collapses them.
        COUNT(*) OVER (PARTITION BY plan_id, _dlt_load_id) AS dup_count_in_load
    FROM {{ source('healthcare_raw', 'plans') }}
    WHERE plan_id IS NOT NULL

      -- Filter on the RAW column, not a derived expression -- a predicate on
      -- the bare column can use an ordinary index on _dlt_load_id, where a
      -- function applied to it would need an expression index.
      AND _dlt_load_id > {{ watermark }}

      -- Only loads dlt finished writing.
      AND _dlt_load_id IN (
            SELECT load_id
            FROM {{ source('healthcare_raw', '_dlt_loads') }}
            WHERE status = 0
      )

),

ranked AS (

    SELECT
        *,
        -- No created_at/updated_at to break ties with at all -- _dlt_id is
        -- the only deterministic tiebreak available. Postgres has no QUALIFY,
        -- hence the extra CTE.
        ROW_NUMBER() OVER (
            PARTITION BY plan_id
            ORDER BY _dlt_load_id DESC, _dlt_id DESC
        ) AS row_num
    FROM unprocessed

),

deduped AS (

    SELECT * FROM ranked WHERE row_num = 1

),

cleansed AS (

    SELECT
        plan_id,
        TRIM(plan_name)                                                   AS plan_name,
        TRIM(plan_type)                                                   AS plan_type,
        TRIM(metal_tier)                                                  AS metal_tier,
        TRIM(network_id)                                                  AS network_id,
        TRIM(formulary_id)                                                AS formulary_id,

        -- All six arrive already numeric (dlt infers them from Parquet's
        -- native float64), so there is no bad-string case to guard against.
        -- Pass through as-is.
        individual_deductible,
        family_deductible,
        individual_oop_max,
        family_oop_max,
        pcp_copay,
        specialist_copay,

        effective_date::date                                              AS effective_date,

        -- Real DATE column now (ingest Arrow path) -- see stg_groups for the
        -- old NaT-as-string history.
        termination_date::date                                            AS termination_date,
        TRIM(rx_bin)                                                      AS rx_bin,
        TRIM(rx_pcn)                                                      AS rx_pcn,
        TRIM(hios_plan_id)                                                AS hios_plan_id,

        _dlt_load_id                                                      AS src_load_id,
        {{ dlt_load_timestamp() }}                                        AS loaded_at,

        dup_count_in_load

    FROM deduped

)

-- Explicit column list so dup_count_in_load stays internal (Postgres has no
-- `SELECT * EXCLUDE`). See stg_groups for why this is not a join back to
-- `deduped`.
SELECT
    c.plan_id,
    c.plan_name,
    c.plan_type,
    c.metal_tier,
    c.network_id,
    c.formulary_id,
    c.individual_deductible,
    c.family_deductible,
    c.individual_oop_max,
    c.family_oop_max,
    c.pcp_copay,
    c.specialist_copay,
    c.effective_date,
    c.termination_date,
    c.rx_bin,
    c.rx_pcn,
    c.hios_plan_id,
    c.src_load_id,
    c.loaded_at,

    NULLIF(
        array_to_string(
            ARRAY[
                CASE WHEN c.plan_name IS NULL                        THEN 'missing_plan_name' END,
                CASE WHEN c.plan_type IS NULL                        THEN 'missing_plan_type' END,
                CASE WHEN c.individual_deductible IS NOT NULL
                      AND c.individual_deductible < 0                THEN 'negative_individual_deductible' END,
                CASE WHEN c.family_deductible IS NOT NULL
                      AND c.family_deductible < 0                    THEN 'negative_family_deductible' END,
                CASE WHEN c.individual_oop_max IS NOT NULL
                      AND c.individual_deductible IS NOT NULL
                      AND c.individual_oop_max < c.individual_deductible
                                                                      THEN 'individual_oop_less_than_deductible' END,
                CASE WHEN c.family_oop_max IS NOT NULL
                      AND c.family_deductible IS NOT NULL
                      AND c.family_oop_max < c.family_deductible      THEN 'family_oop_less_than_deductible' END,
                CASE WHEN c.effective_date IS NULL                    THEN 'missing_effective_date' END,
                -- Not structural, same reasoning as dim_group: a plan filed
                -- today for a future effective date is a legitimate record.
                -- dim_plan clamps this via LEAST(effective_date, loaded_at)
                -- on the first version, same mechanism as dim_group.
                CASE WHEN c.effective_date IS NOT NULL
                      AND c.effective_date > CURRENT_DATE            THEN 'future_effective_date' END,
                CASE WHEN c.termination_date IS NOT NULL
                      AND c.termination_date < c.effective_date       THEN 'termination_before_effective' END,
                CASE WHEN c.dup_count_in_load > 1                     THEN 'duplicate_plan_id_in_load' END
            ]::text[],
            ', '
        ),
        ''
    )                                                                     AS dq_issues,

    -- STRUCTURAL validity only. dim_plan filters on this, so anything FALSE
    -- here is excluded from the dimension entirely.
    --
    -- effective_date is structural for the same reason it is on dim_group:
    -- the first version's scd_valid_from is seeded from it. A termination
    -- date before the effective date is a logical impossibility. Negative
    -- deductibles, an oop_max below the deductible, and missing
    -- name/type/state are completeness or business-rule problems -- reported
    -- in dq_issues, still flow through.
    CASE
        WHEN c.effective_date IS NULL                              THEN FALSE
        WHEN c.termination_date IS NOT NULL
             AND c.termination_date < c.effective_date              THEN FALSE
        ELSE TRUE
    END                                                                   AS is_valid

FROM cleansed c
