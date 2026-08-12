CREATE SCHEMA IF NOT EXISTS dimensions;

CREATE TABLE IF NOT EXISTS dimensions.date (

    date_key        INT              PRIMARY KEY,   -- YYYYMMDD integer key

    full_date       DATE             NOT NULL UNIQUE,

    -- day attributes
    day_of_week     INT,             -- 1=Mon ... 7=Sun (ISO)
    day_name        VARCHAR(9),
    day_of_month    INT,
    day_of_year     INT,
    week_of_year    INT,

    -- month attributes
    month_num       INT,
    month_name      VARCHAR(9),

    -- quarter / year
    quarter         INT,
    year            INT,

    -- flags
    is_weekend      BOOLEAN          NOT NULL DEFAULT FALSE,
    is_weekday      BOOLEAN          NOT NULL DEFAULT TRUE,

    -- fiscal year starts Oct 1 (common for CMS/ACA enrollment)
    fiscal_year     INT,
    fiscal_quarter  INT,
    fiscal_month    INT,

    dim_created_at  TIMESTAMP        DEFAULT NOW()
);

CREATE OR REPLACE PROCEDURE dimensions.load_date(
    p_start_date DATE DEFAULT '2015-01-01',
    p_end_date   DATE DEFAULT '2035-12-31'
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_inserted_count INT;
BEGIN

    -- step 1: first load
    IF (SELECT COUNT(*) FROM dimensions.date) = 0 THEN

        INSERT INTO dimensions.date (
            date_key, full_date,
            day_of_week, day_name, day_of_month, day_of_year, week_of_year,
            month_num, month_name,
            quarter, year,
            is_weekend, is_weekday,
            fiscal_year, fiscal_quarter, fiscal_month,
            dim_created_at
        )
        SELECT
            TO_CHAR(d, 'YYYYMMDD')::INT                                   AS date_key,
            d::DATE                                                        AS full_date,

            EXTRACT(ISODOW  FROM d)::INT                                   AS day_of_week,
            TRIM(TO_CHAR(d, 'Day'))                                        AS day_name,
            EXTRACT(DAY     FROM d)::INT                                   AS day_of_month,
            EXTRACT(DOY     FROM d)::INT                                   AS day_of_year,
            EXTRACT(WEEK    FROM d)::INT                                   AS week_of_year,

            EXTRACT(MONTH   FROM d)::INT                                   AS month_num,
            TRIM(TO_CHAR(d, 'Month'))                                      AS month_name,

            EXTRACT(QUARTER FROM d)::INT                                   AS quarter,
            EXTRACT(YEAR    FROM d)::INT                                   AS year,

            EXTRACT(ISODOW FROM d) IN (6, 7)                               AS is_weekend,
            EXTRACT(ISODOW FROM d) NOT IN (6, 7)                           AS is_weekday,

            -- fiscal year: Oct 1 start, so Oct 2024 = FY2025
            CASE WHEN EXTRACT(MONTH FROM d) >= 10
                 THEN EXTRACT(YEAR FROM d)::INT + 1
                 ELSE EXTRACT(YEAR FROM d)::INT
            END                                                            AS fiscal_year,

            -- fiscal month: Oct=1, Nov=2, ..., Sep=12
            CASE WHEN EXTRACT(MONTH FROM d) >= 10
                 THEN EXTRACT(MONTH FROM d)::INT - 9
                 ELSE EXTRACT(MONTH FROM d)::INT + 3
            END                                                            AS fiscal_month,

            -- fiscal quarter derived from fiscal month (1-3=Q1, 4-6=Q2, 7-9=Q3, 10-12=Q4)
            CEIL(
                CASE WHEN EXTRACT(MONTH FROM d) >= 10
                     THEN EXTRACT(MONTH FROM d) - 9
                     ELSE EXTRACT(MONTH FROM d) + 3
                END / 3.0
            )::INT                                                         AS fiscal_quarter,

            NOW()
        FROM generate_series(p_start_date, p_end_date, INTERVAL '1 day') AS gs(d);

        GET DIAGNOSTICS v_inserted_count = ROW_COUNT;
        RAISE NOTICE 'First load: % dates inserted (% to %)', v_inserted_count, p_start_date, p_end_date;
        RETURN;

    END IF;

    -- step 2: extend range — insert any dates not already present
    INSERT INTO dimensions.date (
        date_key, full_date,
        day_of_week, day_name, day_of_month, day_of_year, week_of_year,
        month_num, month_name,
        quarter, year,
        is_weekend, is_weekday,
        fiscal_year, fiscal_quarter, fiscal_month,
        dim_created_at
    )
    SELECT
        TO_CHAR(d, 'YYYYMMDD')::INT                                       AS date_key,
        d::DATE                                                            AS full_date,

        EXTRACT(ISODOW  FROM d)::INT                                       AS day_of_week,
        TRIM(TO_CHAR(d, 'Day'))                                            AS day_name,
        EXTRACT(DAY     FROM d)::INT                                       AS day_of_month,
        EXTRACT(DOY     FROM d)::INT                                       AS day_of_year,
        EXTRACT(WEEK    FROM d)::INT                                       AS week_of_year,

        EXTRACT(MONTH   FROM d)::INT                                       AS month_num,
        TRIM(TO_CHAR(d, 'Month'))                                          AS month_name,

        EXTRACT(QUARTER FROM d)::INT                                       AS quarter,
        EXTRACT(YEAR    FROM d)::INT                                       AS year,

        EXTRACT(ISODOW FROM d) IN (6, 7)                                   AS is_weekend,
        EXTRACT(ISODOW FROM d) NOT IN (6, 7)                               AS is_weekday,

        CASE WHEN EXTRACT(MONTH FROM d) >= 10
             THEN EXTRACT(YEAR FROM d)::INT + 1
             ELSE EXTRACT(YEAR FROM d)::INT
        END                                                                AS fiscal_year,

        CASE WHEN EXTRACT(MONTH FROM d) >= 10
             THEN EXTRACT(MONTH FROM d)::INT - 9
             ELSE EXTRACT(MONTH FROM d)::INT + 3
        END                                                                AS fiscal_month,

        CEIL(
            CASE WHEN EXTRACT(MONTH FROM d) >= 10
                 THEN EXTRACT(MONTH FROM d) - 9
                 ELSE EXTRACT(MONTH FROM d) + 3
            END / 3.0
        )::INT                                                             AS fiscal_quarter,

        NOW()
    FROM generate_series(p_start_date, p_end_date, INTERVAL '1 day') AS gs(d)
    WHERE NOT EXISTS (
        SELECT 1 FROM dimensions.date dd
        WHERE dd.full_date = d::DATE
    );

    GET DIAGNOSTICS v_inserted_count = ROW_COUNT;
    RAISE NOTICE 'Extended date range: % new dates inserted', v_inserted_count;

    RAISE NOTICE 'dimensions.date load complete — total rows: %',
        (SELECT COUNT(*) FROM dimensions.date);

END;
$$;
