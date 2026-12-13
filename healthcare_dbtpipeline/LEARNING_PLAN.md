# Month 2 Learning Plan: dbt + Airflow + Modern Batch Pipelines

**Domain:** Healthcare enrollment (same data as Month 1 Postgres pipeline)  
**Goal:** Rebuild as a production-grade ELT pipeline using dbt + Snowflake, then orchestrate with Airflow  
**Approach:** For each step — what it is, why we use it, where to learn more, then how to implement it  
**dbt version:** dbt-core 1.12.0, dbt-snowflake 1.12.0 — use `data_tests:` (not the deprecated `tests:` key) and docs/syntax for this version

---

## Ground Rules
\

- You will not be handed finished code. Each step tells you *what* and *why*, then you build it.
- Every concept maps to something you already built in Postgres — that comparison is the learning.
- "Production-ready" means: tested, documented, idempotent, observable, and recoverable from failure.

---

## Phase 1: dbt + Snowflake Foundation (Week 1)

### Step 1.1 — Set up Snowflake

**What it is:** A cloud data warehouse. Compute and storage are separated — you pay for queries run, not a server sitting idle. This is the fundamental shift from running Postgres in Docker.

**Why we use it:** Industry standard for analytics engineering. dbt was built alongside Snowflake-style warehouses. Free trial gives you $400 credits — more than enough for this project.

**Learn more:** [Snowflake free trial + architecture overview](https://docs.snowflake.com/en/user-guide/intro-key-concepts)

**Steps to implement:**
1. Create a Snowflake trial account at snowflake.com
2. Create a database called `HEALTHCARE`
3. Create schemas: `RAW`, `STAGING`, `DIMENSIONS`, `FACTS`, `MARTS`
4. Create a warehouse (compute): `TRANSFORMING` (X-Small is fine)
5. Create a role and user for dbt: `DBT_ROLE`, `DBT_USER` with appropriate grants
6. Note down: account identifier, warehouse name, database, role, user, password — you'll need these for dbt

---

### Step 1.2 — Initialize the dbt project

**What it is:** dbt (data build tool) turns SELECT statements into a transformation pipeline. Instead of stored procedures you write `.sql` files. dbt handles the `CREATE TABLE AS`, dependency ordering, and testing.

**Why we use it:** It separates transformation logic from orchestration. Every model is testable, documented, and version-controlled. The `ref()` function is what makes it a DAG instead of a pile of scripts.

**Learn more:** [dbt project structure](https://docs.getdbt.com/docs/build/projects) | [Why dbt](https://www.getdbt.com/blog/what-exactly-is-dbt)

**Steps to implement:**
1. `pip install dbt-snowflake` in a new virtual env inside `healthcare_dbt/`
2. `dbt init healthcare_dbt` — walk through the prompts, point it at Snowflake
3. Understand the generated structure: `models/`, `tests/`, `macros/`, `snapshots/`, `seeds/`, `dbt_project.yml`, `profiles.yml`
4. Run `dbt debug` — green across the board means your connection works
5. Run `dbt run` on the example model, then `dbt test` on it — see what passes

---

### Step 1.3 — Load raw data into Snowflake

**What it is:** The "E" in ELT. Raw data lands in Snowflake as-is — no transformations yet. dbt handles the "T"; a separate ingestion step handles the "L" into raw.

**Why we use it:** Raw tables are the immutable source of truth. You never transform in-place. If something breaks downstream, you re-run from raw. This is the core principle behind ELT vs ETL.

**Learn more:** [ELT vs ETL](https://www.getdbt.com/analytics-engineering/etl-workflow/) | [Snowflake COPY INTO](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table)

**Steps to implement:**
1. Reuse `generate_enrollment_data.py` from Month 1 to regenerate your parquet files
2. Write a Python script (`scripts/load_to_snowflake.py`) using `snowflake-connector-python` to load parquet → `RAW.*` tables
3. Verify all 7 raw tables exist in Snowflake with expected row counts
4. These raw tables are your dbt **sources** — do not touch them from dbt models

---

## Phase 2: dbt Core Concepts (Week 1–2)

### Step 2.1 — Sources

**What it is:** A declaration in YAML that tells dbt "these tables were not built by dbt — they came from outside." Sources get freshness checks, documentation, and are referenced via `{{ source('schema', 'table') }}` instead of hardcoded table names.

**Why we use it:** If someone renames a raw table or it stops loading, dbt can alert you via `dbt source freshness`. It also makes lineage accurate — dbt knows where data enters the pipeline.

**Learn more:** [dbt Sources](https://docs.getdbt.com/docs/build/sources)

**Steps to implement:**
1. Create `models/staging/sources.yml`
2. Declare all 7 raw tables as sources under the `RAW` schema
3. Add `freshness` thresholds (warn after 1 day, error after 2 days) on `loaded_at` columns
4. Run `dbt source freshness` and see what it reports
5. Replace any hardcoded `RAW.members` references with `{{ source('raw', 'members') }}`

---

### Step 2.2 — Staging models

**What it is:** One staging model per raw source table. Staging does light cleaning only: rename columns, cast types, basic filtering. No joins, no aggregations, no business logic.

**Why we use it:** Staging is the contract between raw and everything downstream. If the source schema changes, you fix it in one place. All downstream models reference staging, not raw.

**Learn more:** [dbt staging conventions](https://docs.getdbt.com/best-practices/how-we-structure/2-staging)

**Steps to implement:**
1. Create `models/staging/stg_members.sql` — port your Postgres staging logic into a SELECT (no stored proc, no TRUNCATE)
2. Repeat for all 7 tables: `stg_groups`, `stg_plans`, `stg_enrollment`, `stg_billing`, `stg_providers`, `stg_pcp_assignment`
3. Materialization: `view` (default for staging — they're cheap to recompute and rarely queried directly)
4. Add a `schema.yml` in `models/staging/` with column descriptions for at least one model
5. Run `dbt run --select staging` and verify the views exist in Snowflake

---

### Step 2.3 — Refs and the DAG

**What it is:** `{{ ref('stg_members') }}` is how dbt models reference each other. dbt parses all refs at compile time to build a dependency graph (DAG) and runs models in the correct order.

**Why we use it:** This replaces your manual stored proc call order from Month 1. You can no longer call things in the wrong order by accident — dbt won't allow it.

**Learn more:** [ref() function](https://docs.getdbt.com/reference/dbt-jinja-functions/ref) | [Understanding the DAG](https://docs.getdbt.com/terms/dag)

**Steps to implement:**
1. Create `models/marts/core/dim_member.sql` referencing `{{ ref('stg_members') }}`
2. Run `dbt run --select dim_member` — observe that dbt also runs `stg_members` first
3. Run `dbt ls --select dim_member+` to see downstream dependents
4. Open the dbt DAG in `dbt docs serve` — visually confirm the lineage

---

### Step 2.4 — Generic tests

**What it is:** Four built-in tests you declare in YAML: `not_null`, `unique`, `accepted_values`, `relationships`. dbt generates the SQL and runs it against your models.

**Why we use it:** This replaces your `dq.run_checks()` procedure for structural checks. It's faster to write and the failures are surfaced in `dbt test` output and CI.

**Learn more:** [dbt generic tests](https://docs.getdbt.com/docs/build/data-tests)

**Steps to implement:**
1. In `models/staging/schema.yml`, add tests to `stg_members`: `not_null` on `member_id`, `unique` on `member_id`
2. Add `accepted_values` on `coverage_type` in `stg_enrollment`
3. Add `relationships` test: `stg_enrollment.member_id` references `stg_members.member_id`
4. Run `dbt test --select staging` — expect some failures (the intentional DQ issues from Month 1 data)
5. Understand the difference between `warn` and `error` severity — set the orphan relationship test to `warn`

---

### Step 2.5 — Custom singular tests

**What it is:** A `.sql` file in `tests/` that returns rows when the test *fails*. Zero rows = pass. These handle business logic that generic tests can't express.

**Why we use it:** Things like "termination date must be after effective date" or "billing amount must be positive" can't be expressed as `not_null` or `unique`. Singular tests are the escape hatch.

**Learn more:** [Singular tests](https://docs.getdbt.com/docs/build/data-tests#singular-data-tests)

**Steps to implement:**
1. Write `tests/assert_enrollment_dates_valid.sql` — returns rows where `termination_date < effective_date`
2. Write `tests/assert_no_negative_deductibles.sql` against `stg_plans`
3. Run `dbt test` and see both tests in the output
4. These map directly to the DQ checks you hand-wrote in Month 1 — note the difference in approach

---

### Step 2.6 — Intermediate models

**What it is:** A layer between staging and marts for complex joins or business logic that would be repeated across multiple mart models. Not a dbt-enforced concept — just a convention.

**Why we use it:** Keeps mart models readable. If both `mart_enrollment_summary` and `mart_billing_summary` need a member-plan join, that join lives once in `int_member_plan.sql`.

**Learn more:** [dbt intermediate layer](https://docs.getdbt.com/best-practices/how-we-structure/3-intermediate)

**Steps to implement:**
1. Create `models/intermediate/int_enrollment_with_members.sql` — join `stg_enrollment` to `stg_members`, resolve coverage type labels
2. Reference it from your fact model using `{{ ref('int_enrollment_with_members') }}`
3. Materialization: `view` or `ephemeral` (no physical table — just inlined SQL at compile time)

---

### Step 2.7 — Incremental models, driven by a control table (not `MAX(updated_at)`)

**What it is:** A materialization that only processes new or changed rows instead of rebuilding the full table. **Built differently than originally planned here** — instead of dbt's usual self-referential `WHERE col > (SELECT MAX(col) FROM {{ this }})` pattern, every incremental model in this project reads its watermark from a dedicated control table (`etl_control`: `model_name`, `last_load_id`, `last_run_at`, `rows_processed`), and only the *staging* layer actually filters raw by it — the mart-layer incremental models (`dim_member`, `dim_group`, `dim_plan`, `dim_provider`, and all three facts) consume an already-scoped staging view with no filter of their own.

**Why this way:** `MAX(col) FROM {{ this }}` forces a full scan/aggregation over an ever-growing target table just to find where you left off. A control table is a single small row lookup instead, doesn't get more expensive as the table grows, only advances on a *successful* run (a mid-run failure leaves the batch pending, next run retries it — free idempotency), and gives every model a place to log `rows_processed` for free (this doubles as the Phase 6 "audit table," not a separate thing). The watermark itself is `last_load_id` — the raw `_dlt_load_id` string, not a cast timestamp — because Snowflake keeps pruning metadata on the raw column but not on a function applied to it (`dlt_load_timestamp()`); filtering on the derived expression would defeat partition pruning as raw grows.

**Learn more:** [Incremental models](https://docs.getdbt.com/docs/build/incremental-models) | [Incremental strategies](https://docs.getdbt.com/docs/build/incremental-strategy) | [dbt `run_query`/`run-operation`](https://docs.getdbt.com/reference/dbt-jinja-functions/run_query)

**Steps to implement (as actually built):**
1. `macros/init_etl_control.sql` — a `run-operation` macro creating `etl_control` and seeding one row per model that owns a bookmark (dims + facts, not staging views)
2. Each staging view (`stg_members`, `stg_groups`, etc.) filters raw to `_dlt_load_id > (its consuming model's last_load_id)`, no watermark of its own
3. Each dim/fact self-registers its own `etl_control` row via a `post_hook` (`MERGE ... WHEN NOT MATCHED THEN INSERT`) and advances `last_load_id` via a second `post_hook` after a successful run
4. Facts specifically (`fact_enrollment`, `fact_pcp_assignment`, `fact_billing`) are the *simple* case: `materialized='incremental'`, `unique_key = <natural key>`, `incremental_strategy = 'merge'`, **no `pre_hook`s at all** — a fact row is one transaction, not a slowly-changing entity, so dbt's native merge (update on key match, insert if new) is already correct
5. `dbt run --full-refresh` once to bootstrap everything; ordinary runs after that are just `dbt run`

---

### Step 2.8 — dim_member: hand-rolled SCD2 + bitemporal (no dbt snapshot)

**What it is:** SCD Type 2, built directly into `dim_member` as an incremental dbt model rather than via `dbt snapshot`. `dim_member` does its own change-detection (compare incoming staged member against its current stored version), its own expire/insert dance (`pre_hook` UPDATE to close the old version, main insert for the new one), and generates its own versioned surrogate key — the full Month 1 stored-proc pattern, translated into dbt's incremental materialization instead of a Postgres procedure. It also carries two independent time pairs instead of one — **valid time** (`valid_from`/`valid_to`, from `raw_updated_at` — when a change was actually true in the real world) and **transaction time** (`system_valid_from`/`system_valid_to`, from `loaded_at` — when this pipeline actually captured it).

**Why this way, not `dbt snapshot`:** decided against snapshot (2026-08-23) so the pipeline reasons about raw as genuinely append-only from the start, and so `dim_member`'s comparison logic is fully visible/custom SQL rather than opaque snapshot internals — meaning if the cleaning logic ever drifts and injects a bad version, it's directly debuggable and `--full-refresh`-able. Compare both approaches side by side — knowing when dbt snapshot is and isn't the right tool is itself the interview-relevant knowledge, not just knowing the feature exists.

**Why bitemporal, specifically:** a single-timeline SCD2 silently gives the wrong answer for late-arriving records — if a member's address changed in reality on day 1 but wasn't loaded until day 15, `valid_from = load date` makes every query for day 1–15 read the old, already-outdated address. Splitting valid time from transaction time fixes that, and separately supports "what did we believe if we'd run this report on day X" audit queries. The `--late-arriving` flag already built into `load_to_snowflake.py` is the tool to simulate a genuine divergence between the two for testing.

**Learn more:** [dbt incremental models](https://docs.getdbt.com/docs/build/incremental-models) | [dbt pre-hooks and post-hooks](https://docs.getdbt.com/reference/resource-configs/pre-hook-post-hook) | [Bitemporal History — Martin Fowler](https://martinfowler.com/articles/bitemporal-history.html)

**Design settled going in (see project memory for full reasoning):**
- First-load `valid_from` uses the sentinel `'1900-01-01'`, not `CURRENT_DATE` — CURRENT_DATE would NULL out every fact→dim join against the historical 2022/2023 enrollment data this project generated.
- Versioned surrogate key: `{{ dbt_utils.generate_surrogate_key(['member_id', 'raw_updated_at']) }}` — deterministic, no sequence needed, since the value differs by construction across versions.
- SCD2-tracked columns (versioned): ssn, first_name, last_name, middle_name, address_line1/2, city, state, zip_code, phone, email. SCD1 (overwrite in place): date_of_birth, gender, race_ethnicity, preferred_language, relationship_code/description, medicare_beneficiary_id, medicaid_id. `group_id` and `age` excluded entirely — `group_id` belongs to enrollment, not member; `age` is a `CURRENT_DATE`-derived value that would manufacture a phantom version every year on its own, with no real change behind it.

**As actually built (differs from the original sketch above):** change detection uses one MD5 hash per SCD-tier (`attr_hash` over the SCD2 columns, `scd1_hash` over the SCD1 columns, via `MD5(TO_JSON(ARRAY_CONSTRUCT(...)))` — `TO_JSON` specifically because a plain string concat would collide `NULL` with `''`) instead of a long `IS DISTINCT FROM` chain — cheaper to compare, and the column list only has to be typed once. No watermark filter inside `dim_member` itself either — `stg_members` is already scoped to unprocessed loads (see Step 2.7), so `dim_member` just reads all of it.

**Steps to implement:**
1. Write `dim_member.sql` as `materialized='incremental'`, `unique_key='member_key'`, `incremental_strategy='merge'`, sourced from `{{ ref('stg_members') }}` — no filter needed, the view is already scoped
2. Add two `pre_hook`s: (a) closes `system_valid_to`/`valid_to` on any row whose `attr_hash` no longer matches (the SCD2 close), with a late-arrival guard (`raw_updated_at > dm.valid_from` — reject a correction older than the current version, or it inverts the interval); (b) overwrites the SCD1 columns in place on whatever row is still open, no new version
3. Main `SELECT`'s only condition: `WHERE dm.member_id IS NULL` against `current_dim` (open rows) — a member with no open row is either genuinely new, or was just closed by pre_hook (a) this same run, so both land here correctly
4. First run: bulk-insert everyone with `valid_from = '1900-01-01'`, both `_to` columns NULL
5. Modify a member's address in raw, reload, rerun `dim_member` — verify old row closed (both `_to` columns set) and new row inserted with a new `member_key`
6. Run `python scripts/load_to_snowflake.py --late-arriving` — verify `system_valid_from` (late load date) diverges from `valid_from` (true, earlier change date) on the new version
7. Add an `error`-severity test on `fact_enrollment` asserting `member_key IS NOT NULL` (ports forward Month 1's `RAISE NOTICE 'unresolved member_key'` check as an enforced test) — **done**
8. Add an "Unknown member" placeholder row (`member_key = -1`) in `dim_member` for facts that reference a member absent from the dimension entirely — **built 2026-11-18** (see "Late-Arriving Data Process", A)
9. Point `fact_enrollment`'s point-in-time join at `valid_from`/`valid_to` (business time); document `system_valid_from`/`system_valid_to` in `schema.yml` as reserved for audit/report-reproduction queries only — join done, `schema.yml` documentation of the two timelines not yet added

**Siblings built the same session, simpler variant:** `dim_group`, `dim_plan`, `dim_provider` follow the identical hand-rolled pre_hook/post_hook mechanism, but are **not bitemporal** — none of GROUPS/PLANS/PCP_REFERENCE has an `updated_at` signal, so there's only one time pair (`scd_valid_from`/`scd_valid_to`), plus a `valid_from_source` column (`'effective_date'` | `'load_time'` | `'sentinel'`) recording whether that row's start date is a real business signal or a fallback. `dim_group`/`dim_plan` seed `scd_valid_from` from `LEAST(effective_date, loaded_at)` on a row's first version (clamped so a future-dated `effective_date` can't invert the interval); `dim_provider` has no `effective_date` at all, so it uses the plain sentinel like `dim_member` does.

**REDESIGNED 2026-11-18 (supersedes the build steps above).** The close-and-append design could not handle a late, backdated change: both pre-hooks only ever touched the *current* version, so a change dated before the current version produced an inverted interval and an overlap (see "Late-Arriving Data", section B). `dim_member` now **rebuilds each affected member's timeline from their full history, ordered by business date**:
- `stg_members` returns the **full history** of every member with an unprocessed change (`batch_members` → `history` across all loads → one row per member per `updated_at`), plus `raw_updated_date`.
- `dim_member` is a CTE chain: `daily` (last change per day) → `LAG` flags a new version when `attr_hash` changes → running `SUM(...) ROWS UNBOUNDED PRECEDING` numbers the versions ("gaps and islands") → `DISTINCT ON` keeps each version's first day → `valid_to = LEAD(valid_from) - 1`.
- **Replace, not supersede:** `delete+insert` with `unique_key='member_id'`, no pre-hooks. `system_valid_from`/`system_valid_to` and `scd1_hash` dropped; the bitemporal "what did we believe on date X" audit is given up (open question for the instructor, `QUESTIONS_FOR_INSTRUCTOR.md` Q2).
- **Date-grain, inclusive `valid_to`**; one version per day; `'1900-01-01'` on every member's first version.
- **SCD1 = the member's latest values (by `updated_at`) on every version** (Kimball: a Type 1 change overwrites all rows of the member).
- `member_key = MD5(member_id || '|' || valid_from)`, so an unchanged version keeps its key across rebuilds.
- Facts store `member_id` as a **durable key** next to `member_key` (Kimball type 7) and re-point stale keys in a pre-hook.
- Verified: `MBR0000001` → Savannah 1900-01-01..2026-10-19, Rivertown (arrived last) 2026-10-20..2026-11-18, Newtown 2026-11-19..current.

---

### Step 2.9 — Seeds

**What it is:** CSV files in `seeds/` that dbt loads as tables. Useful for small reference data that doesn't change often: state codes, coverage type labels, fiscal calendars.

**Why we use it:** Instead of hardcoding lookup values in SQL, seeds make them a first-class artifact — versioned, documented, and testable.

**Learn more:** [dbt Seeds](https://docs.getdbt.com/docs/build/seeds)

**Steps to implement:**
1. Create `seeds/state_codes.csv` with columns `state_code`, `state_name`, `region`
2. Run `dbt seed` — verify the table appears in Snowflake
3. Join it into `stg_members` using `{{ ref('state_codes') }}`
4. Add a `not_null` and `unique` test on `state_code` in `seeds/schema.yml`

---

### Step 2.10 — Documentation

**What it is:** Column and model descriptions written in YAML and Markdown, rendered as a browsable data catalog via `dbt docs serve`.

**Why we use it:** In production, nobody knows what `mbr_elig_cd` means. Documentation is how the team doesn't re-derive tribal knowledge every quarter.

**Learn more:** [dbt docs](https://docs.getdbt.com/docs/collaborate/documentation)

**Steps to implement:**
1. Add `description:` fields to every model and at least 5 columns per model in `schema.yml`
2. Create a `docs/` folder with a `overview.md` — write a 1-paragraph description of the pipeline
3. Reference it in `dbt_project.yml` as the project description
4. Run `dbt docs generate && dbt docs serve` — browse the full lineage and column docs

---

## Phase 3: Mart Models (Week 2)

### Step 3.1 — Dimension and fact marts — DONE (2026-08-25)

Built `dim_member`, `dim_group`, `dim_plan`, `dim_provider`, `fact_enrollment`, `fact_pcp_assignment`, `fact_billing` — no intermediate layer, no snapshot layer, both dropped from the design (see Step 2.6 and Step 2.8). `fact_pcp_assignment` wasn't in the original Month 1 pipeline at all — added fresh here once `pcp_assignment` was confirmed to be a fact (member+provider+time span, structurally identical to enrollment), not a dimension.

**Materializations actually used:**
- Dimensions: `incremental`, not `table` — full rebuild would throw away version history every run, which defeats the point of SCD2
- Facts: `incremental`, merge on natural key, no `pre_hook`s (see Step 2.7)

**Design choices that came up building these, worth knowing for the next dimensional model you build:**
- Fact-to-fact joins avoided by design — `fact_pcp_assignment.enrollment_id` and `fact_billing.enrollment_id` are both kept as plain "degenerate dimension" attributes, not resolved via a join to `fact_enrollment` (Month 1's `facts.billing` does join to `facts.enrollment` for `enrollment_key`; deliberately not replicated)
- Derived/calculated columns are only safe to store on a fact/dim if they can't go stale without the row itself changing — `is_active`/`enrollment_duration_days` (calendar-dependent) and `has_enrollment_gap`/`days_gap` (dependent on a *different* row via `LAG()`) were all dropped from Month 1's design for this reason; `billing_period_days`/`is_paid`/`days_to_payment` were kept on `fact_billing` because they're pure functions of that row's own stored values
- Orphan foreign keys (`MBR_ORPHAN_*` member IDs, `PCP_INVALID_*` provider IDs — both intentionally seeded by the generator) are deliberately let through staging rather than filtered — a fact table should never silently lose rows over a failed dimension lookup (breaks reconciliation between fact row count and source transaction count); the point-in-time `LEFT JOIN` failing to resolve, caught by an `error`-severity test, is the correct place to surface it

---

### Step 3.2 — Reporting mart models

Rebuild `mart_enrollment_summary` and `mart_billing_summary` as dbt models.

**Materializations to use:**
- Marts: `table` or `view` depending on query frequency
- Add generic tests on the mart models: `not_null` on grain columns, row count checks

**Built 2026-12-02** (`models/marts/reporting/`), **rebuilt monthly in full**:

| Model | Grain | Materialization |
|---|---|---|
| `mart_enrollment_monthly` | month × plan_key × group_key × coverage_type | table |
| `mart_billing_monthly` | billing month × plan_key × group_key | table |
| `mart_billing_summary` | as above + `prev_month_premium`, `mom_change_pct` | view |

Decisions (user's): **as-it-was** attributes (group by the plan / group
version on the enrollment); **full rebuild of complete months only, on the
1st of each month, in its own DAG** (`healthcare_marts_monthly`, `0 8 1 * *`,
`dbt_marts → test_marts`, same `healthcare_warehouse` pool). The daily
pipeline no longer builds marts.

*History:* first built incremental by month (delete+insert on `month`,
months chosen by fact rows newer than the mart's last build; proven identical
to a full rebuild). Switched the same day to a monthly full rebuild: simpler
(no month-finding logic), every past month is recomputed so late data and
corrections are always reflected, and ~1 s at this size.

*Report boundary:* `macros/report_end_date.sql`. The DAG passes
`--vars '{"report_end": "..."}'` = last day of the month before the run's
`data_interval_end` (run on 2027-01-01 → 2026-12-31; a manual trigger on
2026-12-02 → 2026-11-30; overridable with the `report_end` param). The same
var goes to `dbt run` and `dbt test`, so the models and the reconciliation
test share one boundary and re-running a month reproduces its report. Without
the var (a by-hand run) it falls back to the end of the previous month.

How it differs from Month 1's marts:
- **No calendar drift.** Month 1 read `is_active` / duration / gap flags
  frozen into the fact. Here measures are taken on each **month's last day**
  (`active_at_month_end`, `new_enrollments`, `terminations`, active COBRA /
  dual / on-Unknown), so a month's numbers depend only on the data.
- **Billing gets plan / group via its enrollment** (`fact_billing.enrollment_id`
  → `fact_enrollment`): a fact-to-fact join that belongs in a mart.
- **Unknown rows instead of "unresolved key" counts:** totals reconcile.

*Tests:* grain uniqueness and not_null, value ranges, and singular test
`assert_marts_reconcile_to_facts` (billing rows, premium total and started
enrollments through report_end must equal the facts; error). `test_core`
uses `--indirect-selection cautious` so it never runs the mart test.
*Verified 2026-12-02:* monthly DAG run → report_end 2026-11-30, enrollment
months 2019-01..2026-11, billing 2019-01..2024-12, 12/12 tests pass.
`report_end` DAG param is optional (`type: ["null","string"]`, `YYYY-MM-DD`
pattern): empty = previous month end, a malformed date is rejected before the
run. **Step 3.2 done.** New DAGs start paused: unpause
`healthcare_marts_monthly` for the monthly schedule.
---

## Phase 4: Airflow (Week 3)

### Step 4.1 — Airflow setup

**What it is:** A workflow orchestrator. You define pipelines as Python DAGs (Directed Acyclic Graphs). Airflow schedules, retries, and monitors them.

**Why we use it:** dbt doesn't schedule itself. Airflow handles "run this at 6am, retry 3 times on failure, alert if SLA missed."

**Learn more:** [Airflow quick start](https://airflow.apache.org/docs/apache-airflow/stable/start.html) | [Airflow concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/index.html)

**Steps to implement:**
1. Add Airflow to `docker-compose.yml` (use the official Airflow Docker Compose template)
2. Run `docker compose up airflow-init && docker compose up`
3. Access the UI at `localhost:8080`
4. Understand: DAG, Task, Operator, TaskInstance, DagRun

---

### Step 4.2 — Build the pipeline DAG

**What it is:** One DAG that runs the full ELT: ingest → validate → dbt run → dbt test → alert on failure.

**Steps to implement:**
1. Create `dags/healthcare_pipeline.py`
2. Tasks in order:
   - `ingest_raw` — PythonOperator running your load script
   - `validate_raw` — PythonOperator checking row counts
   - `dbt_staging` — BashOperator running `dbt run --select staging`
   - `dbt_core` — BashOperator running `dbt run --select intermediate dims facts`
   - `dbt_test` — BashOperator running `dbt test`
   - `dbt_marts` — BashOperator running `dbt run --select marts`
3. Wire dependencies with `>>` operator
4. Set schedule: `0 6 * * *` (6am daily)

---

### Step 4.3 — Retries, SLAs, and failure handling

**What it is:** Production DAGs don't just run — they handle failure gracefully.

**Steps to implement:**
1. Add `retries=3`, `retry_delay=timedelta(minutes=5)` to your tasks
2. Add `sla=timedelta(hours=2)` to the DAG — alerts if the run takes more than 2 hours
3. Add `on_failure_callback` that logs the failure task name and timestamp to a Snowflake audit table
4. Simulate a failure: break your ingest script, trigger the DAG, watch it retry then fail

---

### Step 4.4 — Backfills and idempotency

**What it is:** Idempotency means running the same pipeline twice produces the same result. Backfilling means re-running for historical dates after a bug fix or outage.

**Why it matters:** This is a top interview topic. "What happens if your pipeline runs twice?" should never be "we get duplicate rows."

**Learn more:** [Airflow backfill](https://airflow.apache.org/docs/apache-airflow/stable/dag-run.html#backfill) | [Idempotency in data pipelines](https://www.startdataengineering.com/post/why-idempotency-matters/)

**Steps to implement:**
1. Ensure your dbt incremental model uses `merge` not `insert` — run twice, count rows, verify no duplicates
2. Trigger a backfill for the last 7 days: `airflow dags backfill -s 2026-06-24 -e 2026-07-01 healthcare_pipeline`
3. Observe: Airflow creates one DagRun per day, runs them in parallel (or series per config)
4. Verify Snowflake row counts are unchanged after the backfill

**Built 2026-11-30 — idempotency proven. Backfill built 2026-12-12, for `dim_member` only (see the end of this step).**

*Why the original steps above don't apply as written:* Airflow's backfill is
**date-based** (one DAG run per logical date), but this pipeline's dbt models
select data by **load-id bookmark** (`etl_control.last_load_id`), not by date.
A date backfill of `healthcare_pipeline` just runs `baseline` repeatedly: no
new load, bookmarks unchanged, nothing reprocessed. Two different jobs:

| Want to… | Tool |
|---|---|
| load data for missed dates (outage, late daily files) | Airflow Backfill, once ingest reads a file per `{{ ds }}` |
| reprocess data already in raw (bug fix, new column) | rewind bookmarks + re-run dbt |

*Why replay is safe here:* raw is append-only; `dim_member` rebuilds each
member from their FULL history whatever the bookmark (so a partial replay
can't regress it); facts take the newest copy of each id in the replayed
window (a newer load is always inside any window that contains an older one)
and `delete+insert` on the business id; keys are hashes of business values.
Lookback-window incrementals ("reprocess the last 3 days") were not needed:
selection by arrival means late data of any age is picked up.

*What was built:*
- `scripts/ingest/idempotency.py` → `python -m ingest idempotency
  snapshot|rewind|compare|cleanup`. Fingerprint = row count + one md5 over
  every row minus `dbt_updated_at`; `_before` copies in schema `idempotency`;
  row-level diff with `EXCEPT ALL`; results in `idempotency.check_runs`.
  Rewind: `full` ('0'), `partial` (just before the N newest loads, never moving
  a bookmark forward), `none`.
- `dags/healthcare_idempotency_check.py`: manual DAG, params `mode`,
  `loads_back`, `models` (default all 7):
  `snapshot_before → rewind_bookmarks → dbt_replay → test_core →
  compare_after (runs even if earlier tasks fail) → cleanup (only on a clean
  compare)`. No retries; copies kept on failure for diff/restore.
- Overlap protection: single-slot Airflow pool `healthcare_warehouse` used by
  every task of both DAGs, and `max_active_runs=1` on `healthcare_pipeline`
  (dlt load ids are load START times, so overlapping runs could let a bookmark
  skip a slow load forever).

*Result:* all three variants pass on all 7 models with 0 differing rows,
including a partial replay run right after new and changed records were
loaded (5 passing checks recorded on 2026-11-30). `dim_plan` / `dim_group` /
`dim_provider` pass too, and a plain replay (same logic) is safe for them:
staging keeps the newest copy of each id, which is what their open version
already holds. *(Corrected 2026-12-12: this used to say they "would regress
on a partial replay".)* Their real limit is a **logic-fix** backfill: they
only compare the open version, so a corrected value is recorded as a new
version starting today, and closed versions keep the old values. Repairing
their history needs a `--full-refresh` (approximate dates) or a rebuild-from-
history redesign like `dim_member`'s.

*Backfill, built 2026-12-12 (`dim_member` only; POC scope):*
`dags/healthcare_backfill_member.py`, manual, params `mode` (`full` |
`partial`) and `loads_back`:
`snapshot_before` (dim_member + the 3 facts) → `rewind_dim_member` (only its
bookmark) → `dbt_backfill` (`--select stg_members "dim_member+,marts.core"`:
redeploys the staging view so a staging fix takes effect, rebuilds dim_member,
runs the facts only so their re-point pre-hook follows the rebuilt keys; fact
bookmarks are not rewound) → `test_core` → `report` (`ingest idempotency
compare --report-only`: differences are reported, not failed on) and a
`watcher` (`one_failed`) so a failed rebuild still fails the run. Pre-backfill
copies stay in schema `idempotency` for review or restore.

Use `mode=full` after a bug fix: `dim_member` rebuilds only members that have
rows in the replayed loads, so `partial` would fix just the recent ones.
`loads_back` counts entries in `raw._dlt_loads`, which keeps loads whose rows
a `--refresh` reload dropped; asking for more loads than exist falls back to
a full replay.

*Demonstrated 2026-12-13:* planted `UPPER(TRIM(city))` in `stg_members` →
backfill: `dim_member` 994 rows changed, the 3 facts 0 → reverted the bug →
backfill: 994 rows changed back → backfill again: `0 of 4 models changed`.
Lesson found on the way: the first version did not redeploy `stg_members`
(dbt only rebuilds a view that is selected), so a staging fix silently had no
effect; and a failed `dbt_backfill` left the run green because `report`
(`all_done`) was its last task, and left dim_member's bookmark rewound (safe:
the next run rebuilds it from raw).

*Optional:* schedule the idempotency check weekly (e.g. Sunday 03:00).

---

## Phase 5: Failure Scenarios (Week 3–4)

Build and test each of these explicitly:

| Scenario | How to simulate | Expected behavior |
|---|---|---|
| Missing raw file | Delete parquet before ingest task | DAG fails on `ingest_raw`, retries 3x, sends alert |
| Duplicate records | Double-insert raw rows | dbt `unique` test fails, DAG stops before marts |
| Invalid status code | Insert `coverage_type = 'INVALID'` | `accepted_values` test fails with clear message |
| Late-arriving record | Insert a row with `effective_date` 30 days ago | Incremental model picks it up on next run. **Built 2026-11-18:** `dim_member` rebuilds the member's timeline by business date, so the late version slots in before newer ones; facts re-point. Test with the `member_ids` param (see "Late-Arriving Data Process", B) |
| Backfill after bug fix | Fix a transform bug, re-run historical dates | Correct results replace incorrect ones idempotently |

---

## Phase 6: Production Polish (Week 4)

- **dbt macros:** Write a reusable macro for your dedup logic — `{{ deduplicate('member_id', 'updated_at') }}`
- **dbt packages:** Add `dbt-utils` from dbt Hub, use `dbt_utils.generate_surrogate_key()` for surrogate keys
- **Audit table:** Log every dbt run (model name, row count, duration, status) to `MARTS.DBT_RUN_LOG`
- **Alerting:** Add a final DAG task that queries the audit table and sends a summary (print to log for now)
- **Batch-scoped tests:** Right now `dbt test --select marts.core` full-scans every fact table on every run. Scope the point-in-time key tests (`member_key`/`plan_key`/`group_key`/`provider_key` not_null) to the current batch via a `where:` config keyed off a `batch_cutoff` var. Airflow passes the same `--vars '{batch_cutoff: {{ data_interval_start }} }'` to **both** `dbt run` and `dbt test` so the boundary is identical (can't key off `etl_control.last_load_id` — the fact's post-hook already advanced it by test time; can't key off `run_started_at` — differs between the run and test invocations). Blind spot this creates: an SCD2 correction to a dim can retroactively break an *untouched* old fact row's join, which a batch-scoped test never re-checks — so also keep a `full_scan: true` var that no-ops the `where`, run on a nightly/weekly schedule. Fast scoped tests gate each batch; full scan catches drift.
- **dbt Cloud (optional):** Connect your project to dbt Cloud free tier for the IDE and scheduled job UI

---

## Late-Arriving Data Process (A and B decided and built 2026-11-18; C still open)

Added 2026-11-17. Two different problems share the "late-arriving" name and
need separate answers. A and B: decided and built. C: open.

### A. Fact arrives before (or without) its dimension row — DECIDED 2026-11-18: Unknown row per dimension

A billing/enrollment/PCP row references a `member_id` or `pcp_id` that is not
in `dim_member` / `dim_provider` yet (late member, or a true orphan such as
`MBR_ORPHAN_*` / `PCP_INVALID_*`). Before: the point-in-time `LEFT JOIN` left
the key NULL, so any report that `INNER JOIN`ed the dimension silently lost the
row (billing was 1046 rows short), and `test_core` was red on known orphans
every run.

**Decision: option 2, one Unknown row per dimension** (key `'-1'`). Chosen over
the inferred member (option 3: more correct but more work and makes dim_member
depend on fact staging) and over keeping NULLs. Production context: Unknown
rows (often also `-2` Not applicable, `-3` Error) are the near-universal
Kimball default; inferred members are common where one source reliably runs
ahead of another (claims before eligibility); NULL keys + `LEFT JOIN`
discipline is common in modern dbt shops but breaks when analysts write their
own joins.

**How the row survives a full refresh:** a `UNION ALL` in the dimension's own
model SQL (chosen over a post-hook insert or seed files: it is visible, part of
lineage, and fails loudly if columns change). Seeds become worth it if several
special rows per dimension are added later.

**Step 1 — dim_member — BUILT 2026-11-18:**
- `dim_member` `UNION ALL`s `member_key '-1'`, `member_id 'UNKNOWN'`, text
  attributes `'Unknown'`, valid `1900-01-01` → NULL. `delete+insert` on
  `member_id` rewrites it every run, so it never duplicates; it passes the
  timeline test.
- Facts: `COALESCE(dm.member_key, '-1')`; second pre-hook
  `hook_unknown_member` turns existing NULL keys into `'-1'` (no full refresh
  needed). The re-point hook moves a `'-1'` row to the real key once the member
  exists; a true orphan stays on `'-1'`.
- Tests on each fact's `member_key`: `not_null` (error), `relationships` to
  `dim_member.member_key` (error, full table), model-level
  `member_key <> '-1'` (**warn** = the orphan signal). Behaviour change:
  enrollment orphans no longer fail `test_core`; they warn.
- Reports: exclude `member_key = '-1'` when counting members, keep it when
  summing money so totals reconcile.
- How to verify: `run_checks`-style queries (one `-1` row in dim_member; 0
  NULL keys; 82 / 1046 / 60 rows on `-1`; `INNER JOIN` totals equal the raw
  totals) plus a temp-table simulation of a `-1` row being re-pointed.

**Step 1 verified 2026-11-18:** one `-1` row; 0 NULL member keys; 82 / 1046
/ 60 rows on `-1`; an `INNER JOIN` keeps all 75,044 billing rows and the full
premium total. The rows on `-1` are 25 `MBR_ORPHAN_*` members (493 fact rows)
and **30 members that exist in raw but are excluded from `dim_member` as
invalid** (birth date in the future or before 1900; 695 fact rows). Open
question: should a structurally invalid member be hidden from the dimension
(today), or kept with a flag so their facts resolve?

**Step 2 — BUILT 2026-11-18:** `dim_provider`, `dim_plan`, `dim_group` each
`UNION ALL` an Unknown row (`'-1'` / `'UNKNOWN'`, name columns `'Unknown'`,
everything else NULL, `valid_from_source = 'unknown'`). Their older
close-and-append logic uses `delete+insert` on the surrogate key, so on
incremental runs the row is emitted only `WHERE NOT EXISTS` (first run
inserted 1 per dim, a re-run inserted 0). Facts: `COALESCE` on `plan_key`,
`group_key`, `provider_key`; the NULL-backfill pre-hook covers all keys.
Tests: same `not_null` + `relationships` (error) + `<> '-1'` (warn) pattern.
**Result: `test_core` has 0 errors for the first time** (PASS 19, WARN 6):
member 82/1046/60, provider 40 (`PCP_INVALID_*`), plan 2545 and group 1991
(the generator's enrollment-before-plan/group-effective-date mismatch; fixed in
the generator 2026-12-02, so the plan/group warnings are gone and the member
counts are now 76/631/54 on the regenerated data).
Limitation: only `member_key` has a re-point hook (facts store `member_id` but
not `plan_id`/`group_id`/`pcp_id`), so a fact on `-1` for those keys stays
there; acceptable while plans, groups and providers load before the facts.

**Possible later:** an end-to-end "early fact" scenario (fact for a brand-new
member in one load, the member in a later one) to watch a `-1` row heal
through the DAG.

Options that were evaluated:

1. **Keep NULL keys + test (current).** Simple and visible, but every run is
   red until the member shows up, and reports that join to the dim drop the row.
2. **One static "Unknown" placeholder row** (e.g. `member_key = '-1'`) that
   unresolved facts point at. Reports stop losing rows. But the fact never
   gets re-pointed when the real member arrives unless something re-resolves it.
3. **Inferred member row** (Kimball "inferred member"): on first sight of an
   unknown `member_id`, insert a stub dim row for that natural key with
   `is_inferred = TRUE` and NULL attributes. When the real member arrives,
   overwrite the stub in place (not a new SCD2 version) and clear the flag.
   Facts keep a real, specific key from day one.
4. **Hold the fact row** in a quarantine/pending table and retry the join on
   later runs, then alert if it is still unresolved after N days.

Questions to answer whichever option is picked:

- **Re-resolving keys.** Facts are upserts keyed on the business id and only
  reprocess when the fact row itself changes. Something has to revisit
  NULL/placeholder keys after the dimension catches up. *Partly answered
  2026-11-18:* the facts now store `member_id` and run a re-point pre-hook
  every run, so a NULL `member_key` is filled in automatically once the
  member exists in `dim_member` (option 1 now self-heals). A placeholder or
  inferred row (options 2/3) would need that hook to also replace `-1` / the
  stub's key.
- **Late vs. never.** How to tell a genuinely late member from a real orphan
  (the seeded `MBR_ORPHAN_*` / `PCP_INVALID_*` cases)? Time threshold? Source
  confirmation?
- **Point-in-time interaction.** An inferred/placeholder row needs a valid
  interval wide enough to cover the fact's date ('1900-01-01' sentinel?).
- **Test severity.** Once handled, should the not_null tests become "count of
  placeholder/inferred keys older than N days" instead?

### B. Dimension change arrives out of order (backdated SCD2 correction) — DECIDED AND BUILT 2026-11-18

**Problem.** `late_arriving_record`: a member change whose `updated_at`
predates a version already loaded. The old close-and-append `dim_member`
produced an inverted interval and an overlap (`MBR0000940`: Newtown
`valid_from Nov 18 → valid_to Oct 19`, Akron and Rivertown both covering
Oct 19–Nov 18). With the guard on, the correction was silently dropped.

**Decision: rebuild each affected member's timeline from raw, ordered by
business date** ("as it really was"), replacing their rows. Alternatives
considered: guard on (loses the change), patch the timeline in place (too many
edge cases), forward-only corrections (simple and reproducible, but the
dimension shows "as known" history; kept as instructor question 2). Design
details are under Step 2.8 "REDESIGNED". Decisions, all the user's:

| Choice | Picked |
|---|---|
| Write mode | replace (`delete+insert` on `member_id`), not supersede |
| Interval convention | date-grain, inclusive `valid_to` (`= next valid_from - 1`) |
| First version | `'1900-01-01'` for every member |
| SCD1 | latest value by `updated_at`, on every version |
| Key | `MD5(member_id \|\| '\|' \|\| valid_from)` |
| Staging | one `stg_members` view returning the full history of the batch's members |
| Facts | store `member_id` (durable key) + re-point pre-hook |

**Test tooling.** Scenario sampling is seeded by the run date (Airflow `ds`,
UTC) and `changed_rows`, so two scenarios rarely hit the same members. New
DAG param `member_ids` (→ `--member-ids`) targets exact base members:
`{"scenario": "changed_records", "member_ids": "MBR0000001,MBR0000002"}` then
the same with `late_arriving_record`. `run_checks.sql` section 12 shows the
result (12b: timeline with arrival order + sanity, 12c: out-of-order versions).

**Still to do for B:**
- ~~Singular test for the timeline~~ **done 2026-11-18:**
  `tests/assert_dim_member_timeline_valid.sql` (error severity, runs in
  `test_core`): inverted interval, gap/overlap, current versions <> 1, current
  not last, first version not at 1900-01-01. Proven by planting each problem
  in a temp copy of `dim_member`.
- ~~Deploy the fact change~~ **done 2026-11-18** (full refresh of the 3 facts;
  every `member_key` matches its point-in-time version).
- Same-day collapse means two changes on one day keep only the last one;
  revisit if a source ever sends intraday changes that matter.
- `stg_members` reads all of `raw.members` for the batch's members on every
  run; fine at this size, revisit (materialize history incrementally) if raw
  grows large.

### C. Coverage gap from removing the staging relationships tests

The 8 staging `relationships` tests were removed (2026-11-17). They compared
one batch against another batch, so on normal runs they warned on valid rows
(e.g. billing for an existing member who did not change that day), and on a
full reload Postgres planned them as nested loops (~56s for one test). The
member/plan/group/provider checks are covered by the `test_core` key not_null
tests against the full dimensions. **Not covered anymore:**
`fact_billing.enrollment_id` and `fact_pcp_assignment.enrollment_id` →
`fact_enrollment`. If wanted back, add them as full-table relationships tests
on the facts, not on staging.

---

## Open: Bad Data That Fails a Test Blocks Everything (revisit later — nothing decided)

Added 2026-11-18, after running the `invalid_status_code` scenario. Questions
for the instructor are in [QUESTIONS_FOR_INSTRUCTOR.md](QUESTIONS_FOR_INSTRUCTOR.md).

**What happens today:** 5 enrollments with `coverage_type = 'INVALID'` fail
the error-severity `accepted_values` test, so `test_staging` goes red and
`dbt_core` never runs. No bookmark moves, the bad rows stay in
`stg_enrollment`, and **every later run fails at `test_staging` too**,
including runs carrying only good data. One bad batch halts all loading until
someone acts.

**Current ways out:**
1. Mark `test_staging` as success in Airflow. The bad codes load into
   `fact_enrollment`.
2. Send a corrected record (same ids, valid code). Staging keeps the newest
   version and the test passes. No scenario does this yet.
3. Rebuild from scratch.

**Options to evaluate:**

- **Quarantine / dead-letter table.** Route failing rows to a table with the
  failure reason, exclude them from the facts, alert, and let the rest of the
  batch load. Open question: how quarantined rows get re-processed once
  fixed, and how that fits the bookmark design (the bookmark would move past
  rows that were never loaded).
- **Severity policy.** Decide which failures stop everything (missing file,
  schema change, volume anomaly, conflicting duplicates) and which only warn
  or quarantine (a bad code on a single row).
- **Unknown bucket.** Map unrecognized codes to `'Unknown'` and alert instead
  of failing. Needs a decision on whether that's acceptable for healthcare
  data.
- **Catch earlier.** Validate allowed values in `validate_raw` or a
  contract check at ingestion instead of after the data lands in raw.
- **Correction scenario.** Add an ingest scenario that re-sends corrected rows
  for a given load, to exercise way out #2.

Related: the batch-scoped duplicate-halting test (Phase B step 2) raises the
same "stop vs. flag" question for duplicate rows.

---

## Deliverables Checklist

- [x] Snowflake + dbt connected and `dbt debug` green
- [x] 7 staging models with sources.yml
- [x] Generic tests on all staging models
- [~] At least 3 custom singular tests — **2 of 3:** `assert_dim_member_timeline_valid` (2026-11-18) and `assert_marts_reconcile_to_facts` (2026-12-02). The duplicate halting test would be the third.
- [~] ~~Snapshots for at least 2 dimension tables~~ — dropped `dbt snapshot` entirely in favor of hand-rolled SCD2 (see Step 2.8) for a genuinely append-only raw layer and fully custom/debuggable comparison logic. All 4 dimensions (`dim_member`, `dim_group`, `dim_plan`, `dim_provider`) do this, more than the original "2 dimension tables" ask — arguably exceeds the spirit of the deliverable even though it doesn't literally use `dbt snapshot`.
- [ ] 1 seed table used in a model — `state_codes` earmarked (Step 2.9), tabled for now (2026-08-25); currently a `dbt_project.yml` var as a stopgap
- [x] Incremental model for `fact_enrollment` — done, plus `fact_pcp_assignment`/`fact_billing` (not in the original ask) using the same pattern
- [x] Full mart layer rebuilt in dbt and run end-to-end against Snowflake (2026-08-25). `dbt run --full-refresh` green. `dbt test` surfaces real, understood results, not silent — see the point-in-time join note below.
- [ ] `dbt docs serve` showing complete lineage — not started
- [ ] Airflow DAG running the full pipeline — **starting now (2026-08-25)**
- [ ] Retry + SLA config on the DAG — not started
- [ ] At least 2 failure scenarios tested — not started; late-arriving-record scenario has a known design gap already identified (see Phase 5 below)
- [x] Backfill demonstrated and verified idempotent — idempotency check (2026-11-30, all 7 models, 0 differing rows) and a `dim_member` bug-fix backfill (2026-12-13: a planted staging bug applied to 994 rows, reverted, then 0 changes on a rerun). Rewinding `etl_control.last_load_id` is the mechanism. See Step 4.4
- [ ] README explaining architecture decisions — not started (this file + project memory are the record so far, not yet distilled into a README)

**Point-in-time join test results (2026-08-25) — real, diagnosed, not a pipeline bug:**
`member_key`/`provider_key` test failures (82, 60, 40, 1046 across the three facts) trace exactly to the generator's intentionally-seeded `MBR_ORPHAN_*`/`PCP_INVALID_*` bad references — the safety net working as designed (see Step 3.1). `plan_key`/`group_key` failures (2545, 1991 on `fact_enrollment`) are a *different*, genuine finding: `plan_id`/`group_id` are always valid, real IDs in the generator, but an enrollment's `effective_date` is generated completely independently of the chosen plan's/group's own `effective_date`/`termination_date` window — nothing enforces that a plan/group was actually "in effect" yet when an enrollment references it. The point-in-time join is correctly refusing to resolve a dimension version that didn't exist at that date, rather than guessing. Real fix is in `generate_enrollment_data.py` (constrain plan/group selection to ones whose date range covers the enrollment's `effective_date`) — a data-generation change, not a dbt one. **Tabled for now** in favor of Airflow, same as seeds and the Unknown-member placeholder row. **FIXED 2026-12-02:** `build_enrollment` now only picks plans (incl. COBRA and overlap plans) already in effect on the span's start date, and starts the first span no earlier than the member's group's `effective_date`; the orphan rows get real, in-effect plans and groups so only the MEMBER is the planted orphan. Seeded (42) with a fixed TODAY, so groups/plans/members regenerate byte-identical; enrollment (8,552), billing (68,919), pcp_assignment (5,460) and pcp_reference details change. Mismatches 2,545 / 1,991 → 0 / 0, all planted DQ issues kept. The old parquet is backed up outside the repo (data files are not in git). Warehouse reset from the new data: `test_core` now PASS 21, WARN 4 (member 76/631/54, provider 40), no plan/group warnings. NOTE: Month 1 (`healthcare_sqlpipeline`) reads the same files, so its counts change on its next load.

---

## Reference: Month 1 → Month 2 Concept Map

| Month 1 (Postgres) | Month 2 (dbt + Snowflake) |
|---|---|
| Stored procedure | dbt model (`.sql` file) |
| Manual call order | `ref()` + DAG |
| TRUNCATE + INSERT | `table` materialization |
| ON CONFLICT upsert | `incremental` + merge |
| 4-step SCD2 proc | hand-rolled incremental dbt model (`pre_hook` expire + merge insert) — not `dbt snapshot`, see Step 2.8 |
| `dq.run_checks()` | `dbt test` |
| pgAdmin | Snowflake UI + dbt docs |
| Postgres Docker | Snowflake (cloud) |
| cron job | Airflow DAG |
