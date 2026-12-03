"""
Healthcare enrollment ELT pipeline.

    ingest_raw -> validate_raw -> source_freshness
      -> dbt_staging -> test_staging -> dbt_core -> test_core

The reporting marts (models/marts/reporting) are NOT built here: they are
rebuilt once a month for complete months by healthcare_marts_monthly.

ingest_raw / validate_raw run the `ingest` package from its own venv
(/home/airflow/ingest_venv, see airflow/Dockerfile); the four dbt tasks run dbt
from /home/airflow/dbt_venv. Both packages are on read-only bind mounts.
ingest_raw runs the `baseline` scenario for now -- it emits no batch and just
surfaces the last committed load_id; Phase B turns the scenario into a DAG param.

Test placement matters:
  - test_staging runs BEFORE dbt_core. The stg_* views are filtered to loads the
    dimensions have not consumed yet; once dbt_core runs, each dim advances its
    etl_control watermark and the views go empty. Testing staging after core would
    assert against zero rows -- a false green.
  - test_core runs AFTER dbt_core. It checks the point-in-time fact->dim joins.
    It currently FAILS on the error-severity member_key / provider_key tests
    (diagnosed 2026-08-25: seeded MBR_ORPHAN_* / PCP_INVALID_* references, plus
    the not-yet-built "Unknown member" placeholder row). That red is the real
    state of the data, and nothing downstream depends on it yet. Flip those two
    tests to severity: warn in models/marts/core/schema.yml if a green run is
    needed before the placeholder work is done.
"""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param

log = logging.getLogger(__name__)

# dbt lives in its own virtualenv (see airflow/Dockerfile) -- never a bare `dbt`.
DBT = "/home/airflow/dbt_venv/bin/dbt"
# Bind-mounted from the host (see airflow/docker-compose.yaml volumes).
DBT_DIRS = (
    "--project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt "
    # One dbt log per task per run, next to Airflow's own logs (airflow/logs on
    # the host): logs/dbt/<run_id>/<task_id>/dbt.log holds every SQL statement
    # that task sent (hooks, temp table, delete, insert, commit). The shared
    # healthcare_dbt/logs/dbt.log mixes every run and rotates at 10 MB.
    "--log-path /opt/airflow/logs/dbt/{{ run_id }}/{{ ti.task_id }}"
)

# The ingest package + its own venv (see airflow/Dockerfile, docker-compose.yaml).
# cwd=/opt/airflow so dlt / postgres_io find /opt/airflow/.dlt/secrets.toml.
# That file names the host's published port; docker-compose.yaml overrides its
# host/port with DESTINATION__POSTGRES__CREDENTIALS__HOST/__PORT (warehouse:5432).
INGEST_PY = "/home/airflow/ingest_venv/bin/python"
INGEST_ENV = "PYTHONPATH=/opt/airflow/ingest_src"
INGEST_CWD = "/opt/airflow"


def alert_on_failure(context: dict) -> None:
    """
    Fires once per task that ends in `failed` -- i.e. only after all retries are
    exhausted (intermediate attempts end in `up_for_retry`, not `failed`).

    Log-only for now. Step 4.3b swaps the body for an INSERT into
    dbt_ssitoula.dbt_run_log once psycopg2 (or an Airflow Postgres connection
    pointed at the warehouse, not at Airflow's own metadata db) is available in
    the scheduler env -- the callback runs in the scheduler process, which
    today has neither.
    """
    ti = context["task_instance"]
    exc = context.get("exception")
    log.error(
        "PIPELINE ALERT | dag=%s task=%s run_id=%s final_try=%s failed_at=%s\n"
        "  exception: %s\n"
        "  log: %s",
        ti.dag_id,
        ti.task_id,
        ti.run_id,
        ti.try_number,
        pendulum.now("UTC").isoformat(),
        exc,
        ti.log_url,
    )


default_args = {
    # Transient failures (warehouse resuming, network blip, lock) self-heal.
    # A real bug still fails 4x then stops -- retries don't fix bad SQL / bad data.
    "retries": 3,
    # Exponential backoff: waits ~1m, then 2m, then 4m between the 3 retries,
    # capped at max_retry_delay. Avoids hammering a system that is already struggling.
    "retry_delay": timedelta(seconds=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    # Fires only when a task has exhausted all retries and is truly `failed`.
    "on_failure_callback": alert_on_failure,
    # Single-slot pool shared with healthcare_idempotency_check: both DAGs move
    # etl_control bookmarks, so their tasks must never interleave.
    "pool": "healthcare_warehouse",
}


# Overridable at trigger time via the UI's "Trigger DAG w/ config" form or
# `airflow dags trigger healthcare_pipeline -c '{"scenario": "..."}'`. Airflow
# validates the supplied conf against these schemas before the run starts.
# A plain scheduled run uses every default -> the baseline no-op.
params = {
    "scenario": Param(
        "baseline", type="string",
        enum=["baseline", "new_rows", "changed_records", "duplicate_records",
              "invalid_status_code", "late_arriving_record", "missing_file"],
        description="Phase 5 scenario the ingest step runs.",
    ),
    "mode": Param(
        "append", type="string", enum=["append", "replace", "merge"],
        description="dlt write disposition. 'replace' ignores --scenario.",
    ),
    "tables": Param("all", type="string",
                    description="'all' or a csv subset, e.g. 'members,enrollment'."),
    "new_rows": Param(20, type="integer", minimum=0),
    "changed_rows": Param(5, type="integer", minimum=0),
    "member_ids": Param(
        "", type="string",
        description="Comma-separated member_ids for changed_records / "
                    "late_arriving_record, e.g. 'MBR0000247,MBR0000940'. Overrides "
                    "changed_rows so two runs can target the SAME members. Base "
                    "members only (not new_rows MBR99...). Empty = sample.",
    ),
    "source": Param("parquet", type="string", enum=["parquet", "api"],
                    description="'api' lands in Phase B (api-mock not built yet)."),
}


with DAG(
    dag_id="healthcare_pipeline",
    description="Healthcare enrollment ELT: ingest raw -> dbt staging -> core, tested per layer",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 8, 27, tz="UTC"),
    catchup=False,
    default_args=default_args,
    params=params,
    # DURATION SLA: no single DagRun may stay `running` longer than 30 min
    # (measured from actual run start, so upstream drift never eats the budget).
    # On breach the run is marked failed -> alert_on_failure fires. This is the
    # runaway guard; the BUSINESS DEADLINE ("ready by 07:00") is a separate,
    # pipeline-independent watcher -- see dags/healthcare_deadline_check.py.
    dagrun_timeout=timedelta(minutes=30),
    # Never two runs at once. Bookmarks compare dlt load ids, which are load
    # START times: if two runs overlapped, a slow load could commit after a
    # faster, later-started one was already consumed, and its lower id would
    # fall behind the bookmark and be skipped forever.
    max_active_runs=1,
    tags=["healthcare", "dbt"],
) as dag:

    # Runs the ingest package with the scenario/mode/etc from the DAG params
    # (all defaults -> the `baseline` no-op: emits no batch, prints the last
    # committed load_id). --emit-load-id makes that the final stdout line;
    # `| tail -n1` + pipefail keep it clean past any library chatter, and
    # BashOperator pushes that line to XCom for validate_raw.
    ingest_raw = BashOperator(
        task_id="ingest_raw",
        cwd=INGEST_CWD,
        bash_command=(
            "set -o pipefail; "
            f"{INGEST_ENV} {INGEST_PY} -m ingest load "
            "--mode {{ params.mode }} --scenario {{ params.scenario }} "
            "--tables {{ params.tables }} --source {{ params.source }} "
            "--new-rows {{ params.new_rows }} --changed-rows {{ params.changed_rows }} "
            "--member-ids '{{ params.member_ids }}' "
            "--run-date {{ ds }} --emit-load-id | tail -n1"
        ),
    )

    # Asserts the load_id from ingest_raw is committed and downstream-visible.
    # --expect replace checks per-table counts vs. the base parquet; --expect
    # batch checks vs. the manifest (or skips + logs a note for baseline, which
    # writes none).
    validate_raw = BashOperator(
        task_id="validate_raw",
        cwd=INGEST_CWD,
        bash_command=(
            f"{INGEST_ENV} {INGEST_PY} -m ingest validate "
            '--load-id {{ ti.xcom_pull(task_ids="ingest_raw") }} '
            "--tables {{ params.tables }} "
            '--expect {{ "replace" if params.mode == "replace" else "batch" }}'
        ),
    )

    # Checks every RAW source table against sources.yml freshness (keyed off the
    # _dlt_load_id epoch): member/enrollment/billing/assignment tables warn at
    # 12h and error at 24h; reference tables (groups, plans, pcp_reference) only
    # warn, after 30 days. dbt exits non-zero when a source is past error_after,
    # so this HARD-STOPS the pipeline on stale data -- no point transforming it.
    #
    # Except on a `baseline` append run: it loads nothing by design, so after
    # ~24h every source is "stale" and a failure would just repeat daily (Nov
    # 19-30 2026). There the result is logged as a WARNING and the run carries
    # on (dbt then finds nothing new and changes nothing). Scenario and replace
    # runs still hard-stop.
    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command=(
            f"{DBT} source freshness {DBT_DIRS}"
            "{% if params.scenario == 'baseline' and params.mode == 'append' %}"
            " || echo 'WARNING: sources are stale, but this is a baseline run "
            "(it loads nothing), so continuing.'"
            "{% endif %}"
        ),
    )

    dbt_staging = BashOperator(
        task_id="dbt_staging",
        bash_command=f"{DBT} run {DBT_DIRS} --select staging",
    )

    test_staging = BashOperator(
        task_id="test_staging",
        bash_command=f"{DBT} test {DBT_DIRS} --select staging",
    )

    dbt_core = BashOperator(
        task_id="dbt_core",
        bash_command=f"{DBT} run {DBT_DIRS} --select marts.core",
    )

    # --indirect-selection cautious: only tests whose inputs are ALL core models.
    # assert_marts_reconcile_to_facts also reads the reporting marts, which are
    # built by the monthly DAG (healthcare_marts_monthly), not here.
    test_core = BashOperator(
        task_id="test_core",
        bash_command=f"{DBT} test {DBT_DIRS} --select marts.core --indirect-selection cautious",
    )

    (
        ingest_raw
        >> validate_raw
        >> source_freshness
        >> dbt_staging
        >> test_staging
        >> dbt_core
        >> test_core
    )
