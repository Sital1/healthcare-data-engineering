# Healthcare enrollment ELT pipeline (dbt + Airflow + Postgres)

A batch ELT pipeline for synthetic health-insurance data: members, employer
groups, plans, enrollments, monthly premium bills, primary-care providers and
PCP assignments. Raw files are loaded with dlt, modelled with dbt into a star
schema with SCD2 dimensions, and orchestrated by Airflow, all in Docker on a
laptop.

The point of the project is the reliability work around the models: incremental
loads driven by a bookmark table, late and out-of-order data, orphan records,
idempotent re-runs, backfills, and data-quality checks that decide whether a
run stops or carries on.

## Architecture

```mermaid
flowchart LR
    gen["Parquet files<br/>(synthetic generator)"] -->|"dlt, append"| raw[("raw<br/>7 tables")]
    raw --> stg["staging views<br/>clean, dedupe, flag"]
    stg --> dims["4 SCD2 dimensions"]
    stg --> facts["3 facts"]
    dims --> facts
    facts --> marts["monthly marts"]
    dims --> marts
    raw -.-> dq["dq_duplicate_log"]
    ctl[("etl_control<br/>bookmarks")] -.->|"which loads are new"| stg
    af{{"Airflow"}} -.->|"orchestrates"| gen
```

- **raw** is append-only: every load adds rows tagged with its dlt load id
  (`_dlt_load_id`). Nothing is overwritten, so history can always be replayed.
- **staging** views show only the loads the downstream model has not processed
  yet (`_dlt_load_id > etl_control.last_load_id`), deduplicated and cleaned.
  Bad values are flagged in `dq_issues` rather than dropped, unless they make a
  row structurally unusable.
- **core** builds the dimensions and facts incrementally and advances each
  model's bookmark only after its rows are written.
- **marts** are rebuilt monthly for every complete month.

| Layer | Tool |
|---|---|
| Ingestion | Python package `scripts/ingest` using dlt |
| Warehouse | Postgres 16 in Docker (ported from Snowflake; the Snowflake target is kept) |
| Transformation | dbt-core 1.12 + dbt-postgres, dbt-utils |
| Orchestration | Airflow 3.3 (CeleryExecutor) in Docker Compose |

## Data model

Four SCD2 dimensions (`dim_member`, `dim_plan`, `dim_group`, `dim_provider`),
three facts (`fact_enrollment`, `fact_billing`, `fact_pcp_assignment`) and three
monthly marts. Facts resolve each dimension with a point-in-time join on their
own date, and every dimension has an Unknown row (`'-1'`) so no fact is lost to
a missing reference.

**Full diagram and explanation: [docs/data_model.md](docs/data_model.md).**

## Airflow DAGs

| DAG | Schedule | What it does |
|---|---|---|
| `healthcare_pipeline` | daily 06:00 UTC | `ingest_raw → validate_raw → source_freshness → dbt_staging → test_staging → dbt_core → test_core`. Params choose a scenario (new rows, changed records, duplicates, late arrival, invalid code, full reload) |
| `healthcare_marts_monthly` | 1st of the month | rebuilds the reporting marts through the end of the previous month, then tests that mart totals equal fact totals |
| `healthcare_deadline_check` | daily 07:00 Chicago | fails if the pipeline's latest run did not succeed in the last 12 hours (business deadline, independent of the pipeline) |
| `healthcare_idempotency_check` | manual | snapshot → rewind bookmarks → re-run → compare: proves a replay changes nothing |
| `healthcare_backfill_member` | manual | after a bug fix: rebuilds `dim_member` from history and reports how many rows changed |
| `healthcare_reset` | manual, needs a confirm switch | wipes the warehouse, reloads raw from the base files, runs the pipeline and marts DAGs |

Every task that writes to the warehouse runs in a single-slot pool
(`healthcare_warehouse`), so no two DAGs ever move bookmarks at the same time.

## Design decisions

**Bookmarks instead of dates.** Each model records the newest raw load it has
processed in `etl_control`. A run handles every load after that, whatever dates
its rows carry, so late data of any age is picked up. The cost: Airflow's
date-based backfill does nothing useful here; reprocessing means rewinding
bookmarks, which the idempotency and backfill DAGs do.

**Hand-written SCD2, not dbt snapshots.** Snapshots compare successive copies of
a table and stamp changes with load time. `dim_member` instead rebuilds each
affected member's whole timeline from all of their raw history, ordered by the
source's `updated_at`. A change that arrives late, or before an earlier one,
lands in the right place, and a bug-fix backfill corrects past versions too.
The other three sources have no change timestamp, so those dimensions use a
simpler close-and-append design.

**Unknown rows instead of NULL keys.** Facts never lose rows over a missing
dimension record: they point at the `'-1'` row, the count shows up as a warning,
and member facts are moved to the real key once the member arrives.

**Stop or warn, decided per check.** Structural problems stop the run (a load
that did not commit, stale sources, an invalid coverage type, a broken
`dim_member` timeline). Expected messiness only warns (orphan references,
conflicting duplicates, contribution mismatches). Conflicting duplicates (same
key twice in one load, different content) are also written to
`dq_duplicate_log` with their table, key and load.

**Test staging before building core.** Staging views go empty once core moves
the bookmarks, so `test_staging` runs before `dbt_core`; testing afterwards
would pass on zero rows.

**Facts store only values that cannot go stale.** Calendar-dependent values
(`is_active`, durations) and cross-row values (enrollment gaps via `LAG()`) are
computed in marts, not stored on fact rows.

## Data quality and failure handling

| Check | Where | Effect |
|---|---|---|
| Load committed, newer than the previous one, row counts match what was sent | `validate_raw` | stops the run |
| Raw freshness (24 h for daily tables, 30 days warn-only for reference tables) | `source_freshness` | stops scenario runs; warns on no-op scheduled runs |
| ~100 generic tests (not null, unique, accepted values, ranges, expressions) | `test_staging`, `test_core` | error or warn per test |
| `assert_dim_member_timeline_valid`: no gaps, overlaps, inverted intervals, exactly one current version | `test_core` | error |
| `assert_marts_reconcile_to_facts` | `test_marts` | error |
| `assert_no_duplicates_in_batch`: conflicting duplicates in this run | `test_staging` | warn |
| Retries with exponential backoff, a 30-minute run limit, a 07:00 deadline check | DAG settings | retries, then fails |

Scenarios exercised through Airflow:

| Scenario | Result |
|---|---|
| New members (full graph: member, enrollment, billing, PCP) | loaded and modelled |
| Changed records | new `dim_member` version dated the change day; facts updated in place |
| Late / out-of-order change | slotted into the member's timeline by business date; facts re-pointed |
| Invalid status code | `accepted_values` error stops the run at `test_staging` |
| Duplicates | identical copies deduplicated silently; conflicting ones logged and warned |
| Replay (full, partial, empty) | idempotency check: 0 differing rows on all 7 core models |
| Bug-fix backfill | a planted staging bug changed 994 `dim_member` rows; reverting it changed them back; a rerun changed nothing |

## Running it locally

Requires Docker and Python 3 (built with 3.13).

1. **Generate the source files** (written to `healthcare_sqlpipeline/data/enrollment/`, not committed):
   ```bash
   cd healthcare_sqlpipeline
   pip install -r requirements.txt
   python generate_enrollment_data.py
   ```
2. **Credentials** (both gitignored):
   - `healthcare_dbtpipeline/.dlt/secrets.toml` with a `[destination.postgres.credentials]`
     section (database, username, password, host `localhost`, port `5433`).
   - a `healthcare_dbt` profile in `~/.dbt/profiles.yml`, target `dev`, type
     `postgres`, reading host and port from `HEALTHCARE_PG_HOST` /
     `HEALTHCARE_PG_PORT` (defaults `localhost` / `5433`). `docker-compose.yaml`
     mounts `${HOME}/.dbt/profiles.yml` into the containers.
3. **Start everything:**
   ```bash
   cd healthcare_dbtpipeline/airflow
   echo "AIRFLOW_UID=$(id -u)" > .env
   docker compose up -d --build
   ```
   Airflow UI: http://localhost:8080 (airflow / airflow). The warehouse is on
   `localhost:5433`.
4. **First load:** in the UI, unpause and trigger `healthcare_reset` with the
   confirm switch on. It loads raw, builds every model and the marts.
5. **Simulate activity:** trigger `healthcare_pipeline` with a `scenario` param,
   e.g. `{"scenario": "changed_records", "member_ids": "MBR0000001"}`.

Useful queries for checking a run are in `warehouse/queries/run_checks.sql`.

## Repository layout

```
healthcare_dbtpipeline/
  airflow/              Dockerfile, docker-compose.yaml, dags/
  healthcare_dbt/       dbt project
    models/staging/     7 staging views + audit/dq_duplicate_log
    models/marts/core/  4 dimensions, 3 facts
    models/marts/reporting/  monthly marts
    tests/              3 singular tests
    macros/             bookmark table, run timestamp, hashing, report date
  scripts/ingest/       dlt ingestion, scenarios, validation, idempotency/backfill
  warehouse/            Postgres init SQL, check queries
  docs/data_model.md    data model diagram
  LEARNING_PLAN.md      full build log: every decision, bug and trade-off
```

`healthcare_sqlpipeline/` next to it is the first version of the same pipeline:
plain Postgres stored procedures and a cron job, before dbt and Airflow.

## Known limitations

- **Alerting only logs.** Failure callbacks write a log line; there is no email
  or chat notification, and a run that times out skips its tasks without firing
  their callbacks.
- **Backfill covers `dim_member` only.** The close-and-append dimensions would
  record a fix as a new version dated today rather than correcting history.
- **No dbt seeds or generated docs site.** Valid state codes are a project
  variable; model and column descriptions live in the `schema.yml` files.
- **Synthetic, local-only source.** There is no real daily feed or API, so
  scheduled runs load nothing new.
