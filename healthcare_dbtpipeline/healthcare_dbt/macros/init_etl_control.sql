{% macro init_etl_control() %}

    {#- The schema is created by warehouse/init/01_schemas.sql on a fresh
        volume, but a custom --target or a hand-made database might not have
        it yet, and this macro is often the very first thing run. -#}
    {% set schema_sql %}
        CREATE SCHEMA IF NOT EXISTS {{ target.schema }}
    {% endset %}
    {% do run_query(schema_sql) %}

    {% set create_sql %}
        CREATE TABLE IF NOT EXISTS {{ target.schema }}.etl_control (
            model_name      VARCHAR PRIMARY KEY,
            last_load_id    VARCHAR,
            last_run_at     TIMESTAMPTZ,
            rows_processed  INT
        )
    {% endset %}
    {% do run_query(create_sql) %}

    {#- Only models that own/advance a bookmark need a row here.
        stg_members / stg_enrollment are plain views that read dim_member's /
        fact_enrollment's bookmark -- they never write one of their own.

        ON CONFLICT rather than the old NOT IN (SELECT ...) anti-join: the
        model_name primary key already states the rule, so let it enforce it.
        This is also what each model's self-register post-hook now uses. -#}
    {% set seed_sql %}
        INSERT INTO {{ target.schema }}.etl_control (model_name, last_load_id, last_run_at, rows_processed)
        SELECT m.model_name, '0', NULL, NULL
        FROM (
            SELECT 'dim_member' AS model_name
            UNION ALL SELECT 'dim_group'
            UNION ALL SELECT 'dim_plan'
            UNION ALL SELECT 'dim_provider'
            UNION ALL SELECT 'fact_enrollment'
            UNION ALL SELECT 'fact_pcp_assignment'
            UNION ALL SELECT 'fact_billing'
        ) m
        ON CONFLICT (model_name) DO NOTHING
    {% endset %}
    {% do run_query(seed_sql) %}

    {{ log("etl_control initialized/verified for: dim_member, dim_group, dim_plan, dim_provider, fact_enrollment, fact_pcp_assignment, fact_billing", info=True) }}

{% endmacro %}
