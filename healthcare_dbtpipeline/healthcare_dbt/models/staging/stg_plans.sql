{#-
    stg_plans — cleansing + dedupe view over healthcare_raw.PLANS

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
    FROM {{ source('healthcare_raw', 'PLANS') }}
    WHERE plan_id IS NOT NULL

      -- Filter on the RAW column, not a derived expression -- Snowflake can
      -- prune on _dlt_load_id's own micro-partition metadata, not on a
      -- function applied to it.
      AND _dlt_load_id > {{ watermark }}

      -- Only loads dlt finished writing.
      AND _dlt_load_id IN (
            SELECT load_id
            FROM {{ source('healthcare_raw', '_dlt_loads') }}
            WHERE status = 0
      )

),

deduped AS (

    SELECT *
    FROM unprocessed
    -- No created_at/updated_at to break ties with at all -- _dlt_id is the
    -- only deterministic tiebreak available.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY plan_id
        ORDER BY _dlt_load_id DESC, _dlt_id DESC
    ) = 1

),

cleansed AS (

    SELECT
        plan_id,
        TRIM(plan_name)                                                   AS plan_name,
        TRIM(plan_type)                                                   AS plan_type,
        TRIM(metal_tier)                                                  AS metal_tier,
        TRIM(network_id)                                                  AS network_id,
        TRIM(formulary_id)                                                AS formulary_id,

        -- TRY_TO_NUMBER over a bare pass-through: a bad source value becomes
        -- a detectable NULL here instead of a runtime cast failure downstream.
        -- All six arrive already numeric (dlt infers them from Parquet's
        -- native float64) -- TRY_TO_NUMBER was guarding against a bad string
        -- value that can't actually occur here, and Snowflake's TRY_CAST
        -- can't reliably narrow an already-FLOAT column to TRY_TO_NUMBER's
        -- default NUMBER(38,0) anyway. Pass through as-is.
        individual_deductible,
        family_deductible,
        individual_oop_max,
        family_oop_max,
        pcp_copay,
        specialist_copay,

        DATE(effective_date)                                              AS effective_date,

        -- Same NaT-as-string issue as stg_groups.termination_date -- see
        -- that comment for the full explanation.
        TRY_TO_DATE(NULLIF(termination_date, 'NaT'))                      AS termination_date,
        TRIM(rx_bin)                                                      AS rx_bin,
        TRIM(rx_pcn)                                                      AS rx_pcn,
        TRIM(hios_plan_id)                                                AS hios_plan_id,

        dup_count_in_load,
        _dlt_load_id                                                      AS src_load_id,
        {{ dlt_load_timestamp() }}                                        AS loaded_at

    FROM deduped

)

SELECT
    c.* EXCLUDE (dup_count_in_load),

    NULLIF(
        ARRAY_TO_STRING(
            ARRAY_CONSTRUCT_COMPACT(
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
            ),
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
