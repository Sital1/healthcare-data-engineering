-- Runs once, on first boot of an empty warehouse volume
-- (/docker-entrypoint-initdb.d). Re-running means wiping the volume:
--   docker compose down && docker volume rm airflow_warehouse-db-volume
--
-- Both schemas would be created on demand anyway -- dlt creates its dataset
-- schema, dbt creates target.schema -- but creating them up front means a
-- fresh `dbt run-operation init_etl_control` works before any load has
-- happened, and it documents the layout in one place.
--
-- Everything is lower case on purpose. Postgres folds unquoted identifiers to
-- lower case, while dbt quotes what it finds in profiles.yml verbatim; an
-- upper-case `DBT_SSITOULA` in the profile would create a case-sensitive
-- "DBT_SSITOULA" that every hand-written query then has to quote too. The
-- Snowflake-era upper-case names (HEALTHCARE.RAW, DBT_SSITOULA) are gone.

CREATE SCHEMA IF NOT EXISTS raw;            -- dlt lands here (dataset "raw")
CREATE SCHEMA IF NOT EXISTS dbt_ssitoula;   -- dbt models + etl_control

-- The pipeline stores absolute instants (timestamptz) and expects them to
-- render in Central time, the same thing `ALTER ACCOUNT SET TIMEZONE` did on
-- Snowflake. This is not cosmetic: dbt_utils.generate_surrogate_key casts
-- timestamps to text, so a session that renders them in a different zone
-- would hash to a different surrogate key for the same row.
ALTER DATABASE healthcare SET timezone TO 'America/Chicago';
