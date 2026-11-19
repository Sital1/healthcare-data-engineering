{#-
    fact_billing — incremental fact, no SCD2 / no bitemporal

    Same shape as fact_enrollment/fact_pcp_assignment: plain upsert
    (materialized incremental, unique_key = billing_id, delete+insert), no
    pre_hooks -- a billing transaction isn't a slowly-changing entity, so
    dbt's own upsert is already correct.

    member_key resolved via point-in-time LEFT JOIN against dim_member on
    billing_period_start. enrollment_id is a degenerate dimension -- carried
    as a plain attribute, NOT resolved via a join to fact_enrollment. Month
    1's facts.billing does exactly that fact-to-fact join (enrollment_key
    FK); deliberately not replicated here, same reasoning as
    fact_pcp_assignment's enrollment_id: fact-to-fact joins are avoided by
    design.

    billing_period_days, is_paid, and days_to_payment ARE kept, unlike
    fact_enrollment's excluded columns -- these are safe. Each is a pure
    function of THIS row's own stored values (arithmetic between two dates
    already on the row, or a status string already on the row), not
    CURRENT_DATE and not another row's data via LAG(). They can't drift: if
    premium_amount or payment_date changes, the row gets reprocessed and
    these recompute consistently. That's the actual line between "safe to
    store" and "must be read-time" -- not "is it derived" but "can it go
    stale without this row itself changing."
-#}

{#- Postgres parses the ISO 8601 'T'/'Z' form directly, so the literal
    needs no conversion function wrapped around it. -#}
{%- set run_ts = run_started_ts() -%}

{%- set watermark -%}
COALESCE(
    (SELECT last_load_id FROM {{ target.schema }}.etl_control WHERE model_name = 'fact_billing'),
    '0'
)
{%- endset -%}


{#- ---------- post-hook A: self-register in etl_control ----------
    ON CONFLICT rather than MERGE ... WHEN NOT MATCHED: etl_control.model_name
    is the primary key, so the constraint already states the rule. -#}
{%- set hook_register -%}
INSERT INTO {{ target.schema }}.etl_control (model_name, last_load_id, last_run_at, rows_processed)
VALUES ('fact_billing', '0', NULL, NULL)
ON CONFLICT (model_name) DO NOTHING
{%- endset -%}


{#- ---------- post-hook B: advance the load-id bookmark ---------- -#}
{%- set hook_watermark -%}
UPDATE {{ target.schema }}.etl_control
SET
    last_load_id = GREATEST(
        COALESCE(last_load_id, '0'),
        COALESCE((SELECT MAX(src_load_id) FROM {{ this }}), '0')
    ),
    last_run_at    = {% raw %}{{ run_started_ts() }}{% endraw %},
    rows_processed = (
        SELECT COUNT(*) FROM {{ this }} WHERE dbt_updated_at = {% raw %}{{ run_started_ts() }}{% endraw %}
    )
WHERE model_name = 'fact_billing'
{%- endset -%}


{#- incremental_strategy: delete+insert, not merge. dbt-postgres implements
    it as "DELETE the incoming keys, then INSERT" in one transaction, which is
    exactly the upsert-on-business-key semantic this fact wants, and works on
    every Postgres version (MERGE needs 15+). A corrected transaction replaces
    its own row in place, no fan-out. -#}
{{
    config(
        materialized     = 'incremental',
        unique_key       = 'billing_id',
        incremental_strategy = 'delete+insert',
        on_schema_change = 'fail',
        post_hook = [hook_register, hook_watermark]
    )
}}

WITH src AS (

    SELECT *
    FROM {{ ref('stg_billing') }}
    WHERE is_valid = TRUE
      AND src_load_id > {{ watermark }}

)

SELECT
    src.billing_id,

    dm.member_key,

    -- Degenerate dimension -- carried reference, not a resolved join.
    src.enrollment_id,

    src.payment_status,
    src.invoice_number,

    src.billing_period_start,
    src.billing_period_end,
    src.payment_date,

    src.premium_amount,
    src.employer_contribution,
    src.employee_contribution,

    -- Safe derived measures -- see header comment for why these three don't
    -- have the drift problem the excluded fact_enrollment columns did.
    (src.billing_period_end - src.billing_period_start + 1)  AS billing_period_days,
    (src.payment_status = 'Paid')                             AS is_paid,
    CASE
        WHEN src.payment_date IS NOT NULL
        THEN (src.payment_date - src.billing_period_end)
        ELSE NULL
    END                                                        AS days_to_payment,

    src.src_load_id,
    {{ run_ts }} AS dbt_updated_at

FROM src

-- member: point-in-time match on dim_member's business-time interval,
-- anchored on billing_period_start (this fact's own effective date).
LEFT JOIN {{ ref('dim_member') }} dm
       ON dm.member_id = src.member_id
      AND src.billing_period_start BETWEEN dm.valid_from AND COALESCE(dm.valid_to, TIMESTAMPTZ '9999-12-31')
