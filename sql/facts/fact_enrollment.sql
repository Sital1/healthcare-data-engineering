CREATE SCHEMA IF NOT EXISTS facts;

CREATE TABLE IF NOT EXISTS facts.enrollment (

    enrollment_key              BIGSERIAL       PRIMARY KEY,
    enrollment_id               VARCHAR(20)     NOT NULL UNIQUE,    -- natural key for upsert

    -- dimension surrogate keys
    member_key                  BIGINT,
    plan_key                    BIGINT,
    group_key                   BIGINT,
    effective_date_key          INT,                                -- FK to dimensions.date (YYYYMMDD)
    termination_date_key        INT,                                -- FK to dimensions.date (nullable)

    -- degenerate dimensions (no dim table)
    coverage_type               VARCHAR(50),
    subscriber_relationship     VARCHAR(5),
    relationship_description    VARCHAR(50),
    enrollment_source           VARCHAR(50),
    segment_id                  VARCHAR(10),

    -- dates kept as-is for convenience
    effective_date              DATE,
    termination_date            DATE,
    transaction_date            DATE,

    -- flags from staging
    is_retro_enrollment         BOOLEAN,
    is_cobra                    BOOLEAN,
    dual_eligible               BOOLEAN,

    -- derived flags
    is_active                   BOOLEAN,                           -- term_date IS NULL OR >= today
    has_enrollment_gap          BOOLEAN,                           -- LAG: gap before this span

    -- derived measures
    enrollment_duration_days    INT,                               -- COALESCE(term, today) - effective
    days_gap                    INT,                               -- days between prev term and this effective (NULL if no gap)

    fact_loaded_at              TIMESTAMP       DEFAULT NOW()
);

CREATE OR REPLACE PROCEDURE facts.load_enrollment()
LANGUAGE plpgsql
AS $$
DECLARE
    v_upserted_count INT;
BEGIN

    -- cte: resolve dim surrogate keys for each valid enrollment row
    WITH source AS (
        SELECT
            se.enrollment_id,
            se.member_id,
            se.plan_id,
            se.group_id,

            -- surrogate keys from dims (point-in-time SCD2 join on effective_date)
            dm.member_key,
            dp.plan_key,
            dg.group_key,
            dd_eff.date_key                                             AS effective_date_key,
            dd_term.date_key                                            AS termination_date_key,

            -- degenerate dims
            se.coverage_type,
            se.subscriber_relationship,
            se.relationship_description,
            se.enrollment_source,
            se.segment_id,

            -- dates
            se.effective_date,
            se.termination_date,
            se.transaction_date,

            -- flags from staging
            se.is_retro_enrollment,
            se.is_cobra,
            se.dual_eligible,

            -- derived: is_active
            (se.termination_date IS NULL OR se.termination_date >= CURRENT_DATE) AS is_active,

            -- derived: duration
            (COALESCE(se.termination_date, CURRENT_DATE) - se.effective_date)    AS enrollment_duration_days,

            -- gap detection: look at the previous termination_date for this member, ordered by effective_date
            LAG(se.termination_date) OVER (
                PARTITION BY se.member_id
                ORDER BY se.effective_date
            )                                                                     AS prev_termination_date

        FROM staging.enrollment se

        -- member: match on natural key + effective_date falls within SCD2 validity window
        LEFT JOIN dimensions.member dm
            ON  dm.member_id    = se.member_id
            AND se.effective_date BETWEEN dm.scd_valid_from AND COALESCE(dm.scd_valid_to, '9999-12-31')

        -- plan: same SCD2 join pattern
        LEFT JOIN dimensions.plan dp
            ON  dp.plan_id      = se.plan_id
            AND se.effective_date BETWEEN dp.scd_valid_from AND COALESCE(dp.scd_valid_to, '9999-12-31')

        -- group: same SCD2 join pattern
        LEFT JOIN dimensions.group dg
            ON  dg.group_id     = se.group_id
            AND se.effective_date BETWEEN dg.scd_valid_from AND COALESCE(dg.scd_valid_to, '9999-12-31')

        -- date dim: effective_date
        LEFT JOIN dimensions.date dd_eff
            ON  dd_eff.full_date = se.effective_date

        -- date dim: termination_date (nullable — no match if termination_date is NULL)
        LEFT JOIN dimensions.date dd_term
            ON  dd_term.full_date = se.termination_date

        WHERE se.is_valid = TRUE
    )

    -- step 3: upsert — insert new rows, update existing on re-run
    INSERT INTO facts.enrollment (
        enrollment_id,
        member_key, plan_key, group_key,
        effective_date_key, termination_date_key,
        coverage_type, subscriber_relationship, relationship_description,
        enrollment_source, segment_id,
        effective_date, termination_date, transaction_date,
        is_retro_enrollment, is_cobra, dual_eligible,
        is_active,
        has_enrollment_gap,
        enrollment_duration_days,
        days_gap,
        fact_loaded_at
    )
    SELECT
        enrollment_id,
        member_key, plan_key, group_key,
        effective_date_key, termination_date_key,
        coverage_type, subscriber_relationship, relationship_description,
        enrollment_source, segment_id,
        effective_date, termination_date, transaction_date,
        is_retro_enrollment, is_cobra, dual_eligible,
        is_active,

        -- has_gap: TRUE if there was a previous span AND a gap exists before this one
        CASE
            WHEN prev_termination_date IS NOT NULL
             AND effective_date > prev_termination_date + 1
            THEN TRUE
            ELSE FALSE
        END                                                                       AS has_enrollment_gap,

        enrollment_duration_days,

        -- days_gap: how long was the gap (NULL if no gap)
        CASE
            WHEN prev_termination_date IS NOT NULL
             AND effective_date > prev_termination_date + 1
            THEN (effective_date - (prev_termination_date + 1))
            ELSE NULL
        END                                                                       AS days_gap,

        NOW()
    FROM source

    ON CONFLICT (enrollment_id) DO UPDATE SET
        member_key               = EXCLUDED.member_key,
        plan_key                 = EXCLUDED.plan_key,
        group_key                = EXCLUDED.group_key,
        effective_date_key       = EXCLUDED.effective_date_key,
        termination_date_key     = EXCLUDED.termination_date_key,
        coverage_type            = EXCLUDED.coverage_type,
        subscriber_relationship  = EXCLUDED.subscriber_relationship,
        relationship_description = EXCLUDED.relationship_description,
        enrollment_source        = EXCLUDED.enrollment_source,
        segment_id               = EXCLUDED.segment_id,
        effective_date           = EXCLUDED.effective_date,
        termination_date         = EXCLUDED.termination_date,
        transaction_date         = EXCLUDED.transaction_date,
        is_retro_enrollment      = EXCLUDED.is_retro_enrollment,
        is_cobra                 = EXCLUDED.is_cobra,
        dual_eligible            = EXCLUDED.dual_eligible,
        is_active                = EXCLUDED.is_active,
        has_enrollment_gap       = EXCLUDED.has_enrollment_gap,
        enrollment_duration_days = EXCLUDED.enrollment_duration_days,
        days_gap                 = EXCLUDED.days_gap,
        fact_loaded_at           = NOW();

    GET DIAGNOSTICS v_upserted_count = ROW_COUNT;
    RAISE NOTICE 'facts.enrollment load complete — % rows upserted', v_upserted_count;
    RAISE NOTICE 'unresolved member_key: %', (SELECT COUNT(*) FROM facts.enrollment WHERE member_key IS NULL);
    RAISE NOTICE 'unresolved plan_key:   %', (SELECT COUNT(*) FROM facts.enrollment WHERE plan_key   IS NULL);
    RAISE NOTICE 'unresolved group_key:  %', (SELECT COUNT(*) FROM facts.enrollment WHERE group_key  IS NULL);
    RAISE NOTICE 'members with gap:      %', (SELECT COUNT(*) FROM facts.enrollment WHERE has_enrollment_gap = TRUE);

END;
$$;
