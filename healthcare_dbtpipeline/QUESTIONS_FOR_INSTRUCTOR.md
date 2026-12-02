# Questions for Instructor

## 1. A bad value in one batch blocks the whole pipeline. What do production teams do?

### Context

Pipeline: dlt loads parquet into an append-only `raw` schema → dbt staging views → SCD2 dimensions and facts in Postgres, orchestrated by an Airflow DAG:

```
ingest_raw → validate_raw → source_freshness → dbt_staging → test_staging → dbt_core → test_core
```

Each dimension/fact keeps a bookmark (`etl_control.last_load_id`). The staging views only show loads the downstream tables haven't processed yet, and `dbt_core` moves the bookmark forward after it writes.

### What happened

I ran a failure scenario that loads 5 new enrollment rows with `coverage_type = 'INVALID'`:

- The `accepted_values` test on `stg_enrollment.coverage_type` (error severity) failed, so `test_staging` went red.
- `dbt_core` never ran, so no bookmark moved.
- The 5 bad rows stay in staging, and **every later run fails at `test_staging` too**, including runs that bring perfectly good data. One bad batch stops all loading until someone acts.

### Ways out I know of in my setup

1. **Mark `test_staging` as success** in Airflow. `dbt_core` runs and the bad codes are loaded into `fact_enrollment`. Fast, but bad data reaches the reporting layer.
2. **Send a corrected record:** a new load with the same `enrollment_id`s and a valid code. Staging keeps the newest version, so the test passes. Clean, but it depends on the source system fixing and re-sending.
3. **Rebuild from scratch.** Not realistic in production.

### Questions

1. **Block or flow?** In production, does a failed data test usually stop the whole pipeline, or do teams let good rows through and set the bad rows aside? Where is that line drawn: which kinds of failures should stop everything, and which should only warn?
2. **Quarantine.** Is it common to route failing rows into a quarantine / dead-letter table (and exclude them from the facts) so the rest of the batch keeps loading? If so, how do quarantined rows get re-processed once they're fixed? Does that interact badly with a bookmark-based incremental design like mine?
3. **Who fixes it?** When the bad value comes from an upstream source system, what's the usual process? Does the data team ever patch values itself, or is it always sent back to the source to correct and re-send? How is that communicated: a ticket, an alert to the source owner, a data contract?
4. **Forcing it through.** Is "mark as success and load it anyway" ever acceptable in production? If yes, what has to be in place (documentation, a follow-up fix, flagging the rows)?
5. **Unknown codes.** For a field like `coverage_type`, is it better to fail on an unknown value, or map it to an `'Unknown'` bucket and alert? Does the answer change for healthcare / regulated data?
6. **Catching it earlier.** Should this be caught before the warehouse, for example in `validate_raw` or with a schema/contract check at ingestion, rather than by a dbt test after the data has already landed in raw?
7. **On-call.** What does on-call typically look like for a failure like this? How fast is someone expected to respond if the business deadline is, say, data ready by 07:00?

## 2. A change arrives late and backdated. Should it rewrite history, or take effect from when we learn it?

### Example

`dim_member` is an SCD2 dimension with business time (`valid_from` / `valid_to`, from the source's `updated_at`) and system time (`system_valid_from` / `system_valid_to`, when the pipeline wrote the row).

Member `MBR0000940`, in the order the pipeline received the data:

| Load | Source record | Source `updated_at` |
|---|---|---|
| Initial load | 366 Forest Hill Rd, **Akron** | (bootstrapped as valid from 1900-01-01) |
| Nov 17 | Updated 366 Forest Hill Rd, **Newtown** | **Nov 18**, 12:00 |
| Nov 17, later | Corrected 366 Forest Hill Rd, **Rivertown** | **Oct 19**, 12:00 (sent a month late) |

The Rivertown record is a **late, backdated change**. It's older than the Newtown version we already have.

What actually happened in the real world:

```
Akron       1900-01-01 → Oct 19
Rivertown   Oct 19     → Nov 18
Newtown     Nov 18     → (current)
```

What my pipeline produced (it only knows how to close the current row and append a new one):

| Address | valid_from | valid_to | Problem |
|---|---|---|---|
| Akron | 1900-01-01 | Nov 18 | overlaps Rivertown from Oct 19 to Nov 18 |
| Rivertown | Oct 19 | (open) | marked current, but it's the older change |
| Newtown | Nov 18 | **Oct 19** | inverted: ends before it starts |

A fact dated Oct 25 now matches two member versions, and the newer Newtown address is effectively lost.

### Two ways I see to fix it

**A. Rewrite history ("as it really was").** On every run, rebuild each affected member's timeline from all of their raw history (raw is append-only), sorted by `updated_at`. Rows that no longer match are closed in system time (kept for audit), and the corrected versions are inserted. The result is exactly the real-world timeline above. Facts dated in the corrected window have to be re-pointed to the new `member_key`.

- **Pro:** history is accurate, and a report about October says Rivertown.
- **Con:** more complex. Re-running an old report gives a different answer than it did originally, and facts have to be updated after the fact.

**B. Forward-only corrections ("as known at the time").** A correction takes effect from when the pipeline learns about it, and history is never rewritten.

- If the late change is **newer** than the current version, apply it as a normal new version with `valid_from` = load time. Keep the source's date in a separate column (`source_updated_at`, `is_late_arrival`) so the retroactive nature is still visible.
- If the late change is **older** than the current version (the Rivertown case), it's stale. Newer information already exists, so it must not become current. Don't apply it; log it to a late-arrivals table instead.

- **Pro:** simple. Reports are reproducible, and already-loaded facts never change.
- **Con:** the dimension describes what we knew, not what was true. A report about October would say Akron.

### Questions

1. **Was the old row "valid" for downstream users?** Before the correction arrived, reports showed Akron for October. In practice, is that considered correct ("that's what we knew"), or a defect that must be fixed retroactively?
2. **Which do production teams choose,** A or B? Is it decided per table, per attribute, or by who consumes the data?
3. **Reproducibility vs. accuracy.** How do teams handle "re-running last month's report gives a different number" if history is rewritten? Is bitemporal system time (querying "as of" a past date) how that's solved in practice, or is it rarely used?
4. **Healthcare specifically.** My guess is that eligibility (coverage start/end, retro terminations) needs true history because it affects claims and billing, while demographics like address can be forward-only. Is that the usual split?
5. **Stale late arrivals.** For a late change that's older than what we already have (option B's second case), is logging it and not applying it acceptable? Who would review that log?
6. **Fact tables.** If history is rewritten (option A), is it normal to update `member_key` on fact rows that were already loaded? Or are facts usually left pointing at the version that was current when they were loaded?

## 3. Backfills: date-partitioned pipelines vs. my bookmark-driven one

### Example

**How my pipeline picks up work.** Every dbt model keeps a bookmark
(`etl_control.last_load_id`, the newest dlt load it has processed) and
processes *every raw load after it*, whatever dates those rows carry.
Reprocessing = rewind the bookmark and re-run:

```sql
update etl_control set last_load_id = '0' where model_name = 'fact_billing';  -- then re-run dbt
```

Late data of any age is picked up automatically, because selection is by
arrival, not by date. `dim_member` rebuilds each affected member's whole SCD2
timeline from all of their raw history, ordered by business date, so arrival
order doesn't matter. I built an idempotency check (rewind → replay → compare
row counts, hashes and a row-level diff); full, partial and no-op replays all
reproduce every table exactly.

**How a date-semantic pipeline does it** (the kind Airflow's Backfill button
is designed for). Each run owns one day, `data_interval_start` →
`data_interval_end`, and *overwrites* that day's partition:

```python
extract:  --from '{{ data_interval_start }}' --to '{{ data_interval_end }}' --out .../dt={{ ds }}/
load:     overwrite partition dt={{ ds }}
dbt:      --vars '{"run_date": "{{ ds }}"}'   -- model: delete+insert on billing_date = run_date
```

After a bug fix for Nov 1–7: `airflow backfill create --dag-id billing_daily
--from-date 2026-11-01 --to-date 2026-11-07` creates 7 independent runs, each
replacing only its own day.

**Where I noticed the difference.** Airflow's date backfill does nothing
useful in my pipeline: it runs the DAG for past dates, but dbt is driven by
load-id bookmarks, so no data is reprocessed. And in the date-semantic pattern,
a Nov 3 row that arrives on Nov 10 is not in Nov 3 unless something re-runs
Nov 3.

### Questions

1. **Which pattern do your Airflow pipelines use?** Date-partitioned
   (`data_interval` / `{{ ds }}`), a watermark/bookmark like mine, or a mix
   (e.g. partitioned raw and facts, dimensions rebuilt from history)?
2. **Late data with date partitions.** How do you catch rows that arrive after
   their date's run? A lookback window (how many days?), scheduled re-backfills
   of the last N days, event-driven backfills when a late file lands? What
   happens to data later than the window?
3. **SCD2 dimensions in a date-partitioned world.** Built day by day with
   `depends_on_past=True` / `max_active_runs=1` (so a backfill must replay days
   in order), or rebuilt from full history like my `dim_member`? How do you
   handle a backdated change there?
4. **Running a backfill in practice.** Who triggers it and how (UI, CLI, a
   dedicated backfill DAG)? What guardrails: reconciliation of row counts and
   totals before vs. after, an idempotency check, approval? Can backfill runs
   overlap the normal daily runs, and how do you prevent them stepping on each
   other?
5. **Business date vs. `ds`.** `{{ ds }}` is the UTC date by default. Do you
   set the DAG's time zone to the business's (e.g. America/Chicago), or
   convert inside the queries?
6. **Is a bookmark design like mine used in production?** Known pitfalls? One
   I found: dlt load ids are load *start* times, so two overlapping runs could
   let the bookmark move past a slow load that committed later, skipping it
   forever. I added `max_active_runs=1` and a single-slot pool. Is that the
   usual answer, or is the bookmark normally keyed on commit time instead?
