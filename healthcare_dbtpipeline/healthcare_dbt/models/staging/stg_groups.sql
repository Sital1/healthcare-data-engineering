{#-
    stg_groups — cleansing + dedupe view over healthcare_raw.groups

    Same mechanism as stg_members: a VIEW filtered to loads dim_group has NOT
    yet consumed. No post-hook here -- dim_group owns the bookmark
    (etl_control.last_load_id for 'dim_group') and advances it only after its
    rows are safely written.

    Selecting from this view means "unprocessed group changes", not
    "all groups". Anything needing current state for every group should read
    dim_group (scd_valid_to IS NULL), not this.

    GROUPS has no updated_at, so there is no source change-timestamp. The only
    time signal is _dlt_load_id (load time). dim_group is therefore single-
    time-pair SCD2, not bitemporal: scd_valid_from = effective_date on the
    first version, load time on every version after.
-#}

{{ config(materialized='view') }}

{%- set us_states = [
    'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
    'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
    'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
    'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
    'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY',
    'DC','PR','GU','VI','AS','MP'
] -%}

{%- set state_list = "'" ~ us_states | join("','") ~ "'" -%}

{#- Consumer's bookmark. COALESCE so a missing control row fails OPEN
    (reprocess everything) rather than silently returning zero rows. -#}
{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'dim_group'),
    '0'
)
{%- endset -%}


WITH unprocessed AS (

    SELECT
        *,
        -- Visibility into same-load identity collisions, computed BEFORE
        -- dedup collapses them. A group_id appearing twice in one load means
        -- the source key isn't unique for that load -- surface it, don't
        -- silently resolve it.
        COUNT(*) OVER (PARTITION BY group_id, _dlt_load_id) AS dup_count_in_load
    FROM {{ source('healthcare_raw', 'groups') }}
    WHERE group_id IS NOT NULL

      -- Filter on the RAW column, not a derived expression -- a predicate on
      -- the bare column can use an ordinary index on _dlt_load_id, where a
      -- function applied to it would need a matching expression index. This
      -- is what keeps the view cheap as raw grows.
      AND _dlt_load_id > {{ watermark }}

      -- Only loads dlt finished writing. Without this, a run landing mid-load
      -- consumes a partial batch and the watermark skips the rest forever.
      AND _dlt_load_id IN (
            SELECT load_id
            FROM {{ source('healthcare_raw', '_dlt_loads') }}
            WHERE status = 0
      )

),

ranked AS (

    SELECT
        *,
        -- GROUPS has no updated_at, so created_at is the best tiebreak
        -- available. No name-based tiebreak: which row survives a same-load
        -- collision is arbitrary-but-deterministic; dup_count_in_load flags
        -- that it happened. Postgres has no QUALIFY, hence the extra CTE.
        ROW_NUMBER() OVER (
            PARTITION BY group_id
            ORDER BY _dlt_load_id DESC, created_at DESC, _dlt_id DESC
        ) AS row_num
    FROM unprocessed

),

deduped AS (

    SELECT * FROM ranked WHERE row_num = 1

),

cleansed AS (

    SELECT
        group_id,
        TRIM(group_name)                                                  AS group_name,
        TRIM(group_type)                                                  AS group_type,
        TRIM(sic_code)                                                    AS sic_code,
        UPPER(TRIM(state))                                                AS state,
        effective_date::date                                              AS effective_date,

        -- Real DATE column with real nulls now that RAW is loaded via the
        -- ingest package's Arrow path (scripts/ingest/sources.py). The old
        -- parquet -> to_dict("records") -> dlt path serialized pandas NaT as
        -- the literal string 'NaT', which forced a TRY_TO_DATE(NULLIF(..))
        -- guard here.
        termination_date::date                                            AS termination_date,

        -- total_employees arrives already numeric (dlt infers it from
        -- Parquet's native int64), so there is no bad-string case to guard
        -- against. Pass through as-is.
        total_employees,

        TRIM(broker_id)                                                   AS broker_id,

        -- Derived, not sourced: NULL or future termination_date reads as
        -- active. Time-dependent since it's evaluated in a view against
        -- CURRENT_DATE -- it only refreshes when a load makes this row
        -- pending again, so don't expect same-day accuracy the day a group
        -- actually terminates with no new load to trigger a re-read.
        CASE
            WHEN termination_date IS NULL         THEN TRUE
            WHEN termination_date > CURRENT_DATE  THEN TRUE
            ELSE FALSE
        END                                                               AS is_active,

        -- Despite the name this is NOT a change-tracking timestamp -- the
        -- generator sets it equal to effective_date for every row. Don't
        -- treat it as "when this record was last touched."
        created_at                                                        AS raw_created_at,

        _dlt_load_id                                                      AS src_load_id,
        {{ dlt_load_timestamp() }}                                        AS loaded_at,

        dup_count_in_load

    FROM deduped

)

-- dup_count_in_load is carried through `cleansed` and left out of the output
-- by spelling out the column list -- Postgres has no `SELECT * EXCLUDE`.
--
-- This used to be `SELECT c.* ... JOIN deduped d` to avoid the list, but the
-- planner cannot estimate a filtered CTE (it guesses ~1 row for `deduped`)
-- and picks a nested loop over two full copies of it: quadratic, which on
-- stg_billing (~75k rows) ran for many minutes per test. A dropped column
-- here is not silent either: the dims select `src.*` with
-- on_schema_change='fail', so a missing column fails the run.
SELECT
    c.group_id,
    c.group_name,
    c.group_type,
    c.sic_code,
    c.state,
    c.effective_date,
    c.termination_date,
    c.total_employees,
    c.broker_id,
    c.is_active,
    c.raw_created_at,
    c.src_load_id,
    c.loaded_at,

    -- array_to_string skips NULL elements, so non-matching CASEs drop out on
    -- their own -- the Postgres equivalent of ARRAY_CONSTRUCT_COMPACT.
    NULLIF(
        array_to_string(
            ARRAY[
                CASE WHEN c.group_name IS NULL                   THEN 'missing_group_name' END,
                CASE WHEN c.group_type IS NULL                   THEN 'missing_group_type' END,
                CASE WHEN c.sic_code IS NULL                     THEN 'missing_sic_code'   END,
                CASE WHEN c.state IS NULL                        THEN 'missing_state'      END,
                CASE WHEN c.state IS NOT NULL
                      AND c.state NOT IN ({{ state_list }})      THEN 'invalid_state'      END,
                CASE WHEN c.total_employees IS NOT NULL
                      AND c.total_employees <= 0                 THEN 'invalid_employee_count' END,
                CASE WHEN c.effective_date IS NULL               THEN 'missing_effective_date' END,
                -- Not structural: a group signed today with coverage starting
                -- next quarter is a legitimate record, not corrupt data. But
                -- it's still worth flagging -- dim_group has to clamp against
                -- it or a same-week correction can close v1 before it opens.
                CASE WHEN c.effective_date IS NOT NULL
                      AND c.effective_date > CURRENT_DATE         THEN 'future_effective_date' END,
                CASE WHEN c.termination_date IS NOT NULL
                      AND c.termination_date < c.effective_date   THEN 'termination_before_effective' END,
                CASE WHEN c.dup_count_in_load > 1                 THEN 'duplicate_group_id_in_load' END
            ]::text[],
            ', '
        ),
        ''
    )                                                                     AS dq_issues,

    -- STRUCTURAL validity only. dim_group filters on this, so anything FALSE
    -- here is excluded from the dimension entirely.
    --
    -- effective_date is structural, not just completeness: dim_group's first
    -- version uses it to seed scd_valid_from, so a missing value breaks the
    -- versioning bootstrap itself, not just a reporting field. A termination
    -- date before the effective date is a logical impossibility, not a
    -- judgment call. A FUTURE effective_date is deliberately NOT struck down
    -- here -- excluding it would drop legitimate not-yet-active groups from
    -- the dimension entirely. dim_group clamps it instead (LEAST against
    -- load time) so it can't invert scd_valid_to < scd_valid_from on v1.
    -- Missing group_name/type/sic_code/state/employee count are completeness
    -- problems -- reported in dq_issues, still flow through.
    CASE
        WHEN c.effective_date IS NULL                             THEN FALSE
        WHEN c.termination_date IS NOT NULL
             AND c.termination_date < c.effective_date            THEN FALSE
        ELSE TRUE
    END                                                                   AS is_valid

FROM cleansed c
