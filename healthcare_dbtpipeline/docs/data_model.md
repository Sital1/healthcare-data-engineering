# Data model

A star schema for health-insurance enrollment: four SCD2 dimensions, three
transactional facts, and monthly reporting marts built from them. Everything
lives in one Postgres schema (`dbt_ssitoula`); the layers are dbt folders, not
separate schemas.

## Core: dimensions and facts

```mermaid
erDiagram
    dim_member   ||--o{ fact_enrollment     : "member_key"
    dim_plan     ||--o{ fact_enrollment     : "plan_key"
    dim_group    ||--o{ fact_enrollment     : "group_key"
    dim_member   ||--o{ fact_billing        : "member_key"
    dim_member   ||--o{ fact_pcp_assignment : "member_key"
    dim_provider ||--o{ fact_pcp_assignment : "provider_key"
    fact_enrollment ||..o{ fact_billing        : "enrollment_id (degenerate)"
    fact_enrollment ||..o{ fact_pcp_assignment : "enrollment_id (degenerate)"

    dim_member {
        string member_key PK "md5 of member_id and valid_from"
        string member_id "durable business key"
        string first_name "SCD2"
        string last_name "SCD2"
        string address_line1 "SCD2 (also city, state, zip, phone, email, ssn)"
        date   date_of_birth "SCD1 (also gender, language, medicaid_id ...)"
        date   valid_from "1900-01-01 on the first version"
        date   valid_to "inclusive; NULL = current"
        string src_load_id
    }
    dim_plan {
        string plan_key PK "hash(plan_id, scd_valid_from, src_load_id)"
        string plan_id
        string plan_name "SCD2"
        string metal_tier "SCD2 (also deductibles, OOP max, copays, network)"
        string plan_type "SCD1"
        timestamp scd_valid_from
        timestamp scd_valid_to "NULL = current"
        string valid_from_source "effective_date | load_time"
    }
    dim_group {
        string group_key PK
        string group_id
        string group_name "SCD2"
        string state "SCD2 (also sic_code, dates, total_employees)"
        string group_type "SCD1 (also broker_id)"
        timestamp scd_valid_from
        timestamp scd_valid_to
    }
    dim_provider {
        string provider_key PK
        string pcp_id
        string npi "SCD2 (also name, specialty, practice, panel_capacity)"
        boolean accepting_new_patients "SCD1"
        timestamp scd_valid_from
        timestamp scd_valid_to
    }
    fact_enrollment {
        string enrollment_id PK "grain: one coverage span"
        string member_id
        string member_key FK
        string plan_key FK
        string group_key FK
        string coverage_type
        date   effective_date "point-in-time join date"
        date   termination_date
        date   transaction_date "when it was entered"
        boolean is_retro_enrollment
        boolean is_cobra
    }
    fact_billing {
        string billing_id PK "grain: one monthly premium bill"
        string member_id
        string member_key FK
        string enrollment_id "degenerate dimension"
        date   billing_period_start "point-in-time join date"
        numeric premium_amount
        numeric employer_contribution
        numeric employee_contribution
        boolean is_paid
        int    days_to_payment
    }
    fact_pcp_assignment {
        string assignment_id PK "grain: one PCP assignment"
        string member_id
        string member_key FK
        string provider_key FK
        string enrollment_id "degenerate dimension"
        date   effective_date "point-in-time join date"
        boolean is_active
    }
```

Only the columns that explain the model are shown; every table also carries
`dbt_updated_at`, and the dimensions carry `attr_hash` / `scd1_hash` for change
detection. Full column lists are in `healthcare_dbt/models/marts/core/schema.yml`.

### How the pieces fit

**Surrogate vs business keys.** Each dimension row is one *version* of an
entity: `member_key` identifies the version, `member_id` the member. Facts store
both: the key for joins, the id so a fact can be re-pointed when a member's
history is rebuilt.

**Point-in-time joins.** A fact picks the dimension version valid on its own
date:

```sql
LEFT JOIN dim_member dm
  ON  dm.member_id = src.member_id
  AND src.effective_date BETWEEN dm.valid_from AND COALESCE(dm.valid_to, DATE '9999-12-31')
```

`fact_billing` joins on `billing_period_start`; plans and groups use
`scd_valid_from` / `scd_valid_to`.

**Unknown rows.** Every dimension has a row with key `'-1'`. A fact whose
member, plan, group or provider has no matching version gets `'-1'` instead of
NULL, so an INNER JOIN never drops it and totals still reconcile. A warn-level
test counts these orphans. For members only, the facts also keep `member_id`,
so when the real member arrives later a pre-hook moves the fact to the real key.

**Two kinds of SCD2.**

| | `dim_member` | `dim_plan`, `dim_group`, `dim_provider` |
|---|---|---|
| Interval | `valid_from` / `valid_to`, DATE, inclusive | `scd_valid_from` / `scd_valid_to`, timestamp |
| Version start | the source's `updated_at` (business date) | first version: `effective_date` (plans, groups) or 1900 (providers); later versions: load time |
| How it changes | rebuilds each affected member's whole timeline from raw history | closes the open version and appends a new one |
| Late / out-of-order changes | slot into the right place | not handled (sources have no change timestamp) |

**Degenerate dimension.** `enrollment_id` on billing and PCP assignments is a
carried attribute, not a join between facts. The billing mart uses it to find a
bill's plan and group through `fact_enrollment`.

**What the facts leave out.** Values that change with the calendar
(`is_active`, enrollment duration) or depend on other rows (enrollment gaps via
`LAG()`) are not stored on the facts: they would go stale without the row
changing. Marts compute them fresh.

## Reporting marts

```mermaid
flowchart LR
    fe[fact_enrollment] --> me[mart_enrollment_monthly]
    dp[dim_plan] --> me
    dg[dim_group] --> me
    fb[fact_billing] --> mb[mart_billing_monthly]
    fe -->|"plan_key, group_key via enrollment_id"| mb
    dp --> mb
    dg --> mb
    mb --> ms["mart_billing_summary (view)"]
```

| Mart | Grain | Measures |
|---|---|---|
| `mart_enrollment_monthly` | month × plan × group × coverage type | active at month end, new enrollments, terminations, active COBRA, dual eligible, retro enrollments, active on the Unknown member |
| `mart_billing_monthly` | billing month × plan × group | bills, paid / unpaid, paid rate, premium and contributions, average days to payment, bills on the Unknown member |
| `mart_billing_summary` (view) | same as above | plus previous month's premium and month-over-month change |

Rebuilt in full each month for every complete month through `report_end` (the
end of the previous month), so late data and corrections to any past month are
picked up. `assert_marts_reconcile_to_facts` checks mart totals equal fact
totals over the same period.

## Supporting tables

| Table | Purpose |
|---|---|
| `etl_control` | one row per model that owns a bookmark: `last_load_id` (newest raw load processed), `last_run_at`, `rows_processed` |
| `dq_duplicate_log` | append-only log of keys that arrived twice in one load with different content |
| `idempotency.check_runs` | before/after results of every idempotency check and backfill |
