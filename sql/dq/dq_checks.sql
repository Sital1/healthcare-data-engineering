CREATE SCHEMA IF NOT EXISTS dq;

-- =============================================================================
-- dq.check_results
-- Accumulates one row per check per run. Query this table to see history.
-- =============================================================================
CREATE TABLE IF NOT EXISTS dq.check_results (

    check_id        BIGSERIAL       PRIMARY KEY,
    check_name      VARCHAR(200)    NOT NULL,
    category        VARCHAR(50)     NOT NULL,   -- freshness | volume | reconciliation | null_keys
    status          VARCHAR(10)     NOT NULL,   -- PASS | FAIL | WARN
    expected        TEXT,                       -- threshold or expected value
    actual          TEXT,                       -- what was observed
    detail          TEXT,                       -- human-readable explanation
    checked_at      TIMESTAMP       DEFAULT NOW()
);

-- =============================================================================
-- dq.run_checks()
-- Runs all DQ checks and inserts results into dq.check_results.
-- Designed to be called by a cron job on a schedule.
-- =============================================================================
CREATE OR REPLACE PROCEDURE dq.run_checks()
LANGUAGE plpgsql
AS $$
DECLARE
    v_count         BIGINT;
    v_count2        BIGINT;
    v_rate          NUMERIC;
    v_hrs           NUMERIC;
    v_status        VARCHAR(10);
    v_detail        TEXT;
BEGIN

    RAISE NOTICE '=== DQ checks starting at % ===', NOW();

    -- =========================================================================
    -- CATEGORY 1: FRESHNESS
    -- Was each fact/staging table loaded within the expected window?
    -- =========================================================================

    -- check: facts.enrollment freshness (threshold: 24 hrs)
    SELECT ROUND(EXTRACT(EPOCH FROM (NOW() - MAX(fact_loaded_at))) / 3600, 1)
    INTO v_hrs
    FROM facts.enrollment;

    v_status := CASE WHEN v_hrs <= 24 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'Last loaded ' || v_hrs || ' hrs ago — threshold 24 hrs';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('facts.enrollment freshness', 'freshness', v_status, '<= 24 hrs', v_hrs || ' hrs', v_detail);
    RAISE NOTICE '[%] facts.enrollment freshness — %', v_status, v_detail;

    -- check: facts.billing freshness (threshold: 24 hrs)
    SELECT ROUND(EXTRACT(EPOCH FROM (NOW() - MAX(fact_loaded_at))) / 3600, 1)
    INTO v_hrs
    FROM facts.billing;

    v_status := CASE WHEN v_hrs <= 24 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'Last loaded ' || v_hrs || ' hrs ago — threshold 24 hrs';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('facts.billing freshness', 'freshness', v_status, '<= 24 hrs', v_hrs || ' hrs', v_detail);
    RAISE NOTICE '[%] facts.billing freshness — %', v_status, v_detail;

    -- check: staging.enrollment freshness (threshold: 24 hrs)
    SELECT ROUND(EXTRACT(EPOCH FROM (NOW() - MAX(staging_loaded_at))) / 3600, 1)
    INTO v_hrs
    FROM staging.enrollment;

    v_status := CASE WHEN v_hrs <= 24 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'Last loaded ' || v_hrs || ' hrs ago — threshold 24 hrs';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('staging.enrollment freshness', 'freshness', v_status, '<= 24 hrs', v_hrs || ' hrs', v_detail);
    RAISE NOTICE '[%] staging.enrollment freshness — %', v_status, v_detail;

    -- check: staging.billing freshness (threshold: 24 hrs)
    SELECT ROUND(EXTRACT(EPOCH FROM (NOW() - MAX(staging_loaded_at))) / 3600, 1)
    INTO v_hrs
    FROM staging.billing;

    v_status := CASE WHEN v_hrs <= 24 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'Last loaded ' || v_hrs || ' hrs ago — threshold 24 hrs';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('staging.billing freshness', 'freshness', v_status, '<= 24 hrs', v_hrs || ' hrs', v_detail);
    RAISE NOTICE '[%] staging.billing freshness — %', v_status, v_detail;

    -- =========================================================================
    -- CATEGORY 2: VOLUME
    -- Did row counts collapse? Flag zeros and severe drops.
    -- =========================================================================

    -- check: facts.enrollment not empty
    SELECT COUNT(*) INTO v_count FROM facts.enrollment;

    v_status := CASE WHEN v_count > 0 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'facts.enrollment has ' || v_count || ' rows';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('facts.enrollment row count', 'volume', v_status, '> 0 rows', v_count || ' rows', v_detail);
    RAISE NOTICE '[%] facts.enrollment volume — %', v_status, v_detail;

    -- check: facts.billing not empty
    SELECT COUNT(*) INTO v_count FROM facts.billing;

    v_status := CASE WHEN v_count > 0 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'facts.billing has ' || v_count || ' rows';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('facts.billing row count', 'volume', v_status, '> 0 rows', v_count || ' rows', v_detail);
    RAISE NOTICE '[%] facts.billing volume — %', v_status, v_detail;

    -- check: staging.members minimum volume (threshold: 1000 rows)
    SELECT COUNT(*) INTO v_count FROM staging.members;

    v_status := CASE WHEN v_count >= 1000 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'staging.members has ' || v_count || ' rows — threshold 1000';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('staging.members minimum volume', 'volume', v_status, '>= 1000 rows', v_count || ' rows', v_detail);
    RAISE NOTICE '[%] staging.members volume — %', v_status, v_detail;

    -- check: staging.billing minimum volume (threshold: 1000 rows)
    SELECT COUNT(*) INTO v_count FROM staging.billing;

    v_status := CASE WHEN v_count >= 1000 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'staging.billing has ' || v_count || ' rows — threshold 1000';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('staging.billing minimum volume', 'volume', v_status, '>= 1000 rows', v_count || ' rows', v_detail);
    RAISE NOTICE '[%] staging.billing volume — %', v_status, v_detail;

    -- =========================================================================
    -- CATEGORY 3: RECONCILIATION
    -- Do valid staging counts align with what landed in the fact tables?
    -- Threshold: fact rows should be >= 90% of staging valid rows.
    -- =========================================================================

    -- check: staging.enrollment valid → facts.enrollment
    SELECT COUNT(*) INTO v_count  FROM staging.enrollment WHERE is_valid = TRUE;
    SELECT COUNT(*) INTO v_count2 FROM facts.enrollment;

    v_rate   := ROUND(v_count2 * 100.0 / NULLIF(v_count, 0), 1);
    v_status := CASE WHEN v_rate >= 90 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'staging valid=' || v_count || ' facts=' || v_count2 || ' (' || v_rate || '% landed)';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('enrollment staging → fact reconciliation', 'reconciliation', v_status, '>= 90% landed', v_rate || '%', v_detail);
    RAISE NOTICE '[%] enrollment reconciliation — %', v_status, v_detail;

    -- check: staging.billing valid → facts.billing
    SELECT COUNT(*) INTO v_count  FROM staging.billing WHERE is_valid = TRUE;
    SELECT COUNT(*) INTO v_count2 FROM facts.billing;

    v_rate   := ROUND(v_count2 * 100.0 / NULLIF(v_count, 0), 1);
    v_status := CASE WHEN v_rate >= 90 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := 'staging valid=' || v_count || ' facts=' || v_count2 || ' (' || v_rate || '% landed)';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('billing staging → fact reconciliation', 'reconciliation', v_status, '>= 90% landed', v_rate || '%', v_detail);
    RAISE NOTICE '[%] billing reconciliation — %', v_status, v_detail;

    -- =========================================================================
    -- CATEGORY 4: NULL KEYS
    -- Are unresolved dim keys above acceptable threshold?
    -- Threshold: <= 10% NULL rate on any key.
    -- =========================================================================

    -- check: facts.enrollment member_key NULL rate
    SELECT COUNT(*) INTO v_count  FROM facts.enrollment;
    SELECT COUNT(*) INTO v_count2 FROM facts.enrollment WHERE member_key IS NULL;

    v_rate   := ROUND(v_count2 * 100.0 / NULLIF(v_count, 0), 1);
    v_status := CASE WHEN v_rate <= 10 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := v_count2 || ' of ' || v_count || ' enrollment rows have NULL member_key (' || v_rate || '%)';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('enrollment.member_key NULL rate', 'null_keys', v_status, '<= 10% NULL', v_rate || '%', v_detail);
    RAISE NOTICE '[%] enrollment.member_key NULL rate — %', v_status, v_detail;

    -- check: facts.enrollment plan_key NULL rate
    SELECT COUNT(*) INTO v_count2 FROM facts.enrollment WHERE plan_key IS NULL;

    v_rate   := ROUND(v_count2 * 100.0 / NULLIF(v_count, 0), 1);
    v_status := CASE WHEN v_rate <= 10 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := v_count2 || ' of ' || v_count || ' enrollment rows have NULL plan_key (' || v_rate || '%)';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('enrollment.plan_key NULL rate', 'null_keys', v_status, '<= 10% NULL', v_rate || '%', v_detail);
    RAISE NOTICE '[%] enrollment.plan_key NULL rate — %', v_status, v_detail;

    -- check: facts.enrollment group_key NULL rate
    SELECT COUNT(*) INTO v_count2 FROM facts.enrollment WHERE group_key IS NULL;

    v_rate   := ROUND(v_count2 * 100.0 / NULLIF(v_count, 0), 1);
    v_status := CASE WHEN v_rate <= 10 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := v_count2 || ' of ' || v_count || ' enrollment rows have NULL group_key (' || v_rate || '%)';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('enrollment.group_key NULL rate', 'null_keys', v_status, '<= 10% NULL', v_rate || '%', v_detail);
    RAISE NOTICE '[%] enrollment.group_key NULL rate — %', v_status, v_detail;

    -- check: facts.billing enrollment_key NULL rate
    SELECT COUNT(*) INTO v_count  FROM facts.billing;
    SELECT COUNT(*) INTO v_count2 FROM facts.billing WHERE enrollment_key IS NULL;

    v_rate   := ROUND(v_count2 * 100.0 / NULLIF(v_count, 0), 1);
    v_status := CASE WHEN v_rate <= 10 THEN 'PASS' ELSE 'FAIL' END;
    v_detail := v_count2 || ' of ' || v_count || ' billing rows have NULL enrollment_key (' || v_rate || '%)';

    INSERT INTO dq.check_results (check_name, category, status, expected, actual, detail)
    VALUES ('billing.enrollment_key NULL rate', 'null_keys', v_status, '<= 10% NULL', v_rate || '%', v_detail);
    RAISE NOTICE '[%] billing.enrollment_key NULL rate — %', v_status, v_detail;

    RAISE NOTICE '=== DQ checks complete. Query dq.check_results for full history. ===';
    RAISE NOTICE 'FAILs this run: %',
        (SELECT COUNT(*) FROM dq.check_results
         WHERE status = 'FAIL'
           AND checked_at >= NOW() - INTERVAL '1 minute');

END;
$$;
