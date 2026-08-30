"""
Healthcare enrollment ELT pipeline.

    ingest_raw -> validate_raw -> source_freshness
      -> dbt_staging -> test_staging -> dbt_core -> test_core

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

log = logging.getLogger(__name__)

# dbt lives in its own virtualenv (see airflow/Dockerfile) -- never a bare `dbt`.
DBT = "/home/airflow/dbt_venv/bin/dbt"
# Bind-mounted from the host (see airflow/docker-compose.yaml volumes).
DBT_DIRS = "--project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt"

# The ingest package + its own venv (see airflow/Dockerfile, docker-compose.yaml).
# cwd=/opt/airflow so dlt / snowflake_io find /opt/airflow/.dlt/secrets.toml.
INGEST_PY = "/home/airflow/ingest_venv/bin/python"
INGEST_ENV = "PYTHONPATH=/opt/airflow/ingest_src"
INGEST_CWD = "/opt/airflow"


def alert_on_failure(context: dict) -> None:
    """
    Fires once per task that ends in `failed` -- i.e. only after all retries are
    exhausted (intermediate attempts end in `up_for_retry`, not `failed`).

    Log-only for now. Step 4.3b swaps the body for an INSERT into
    HEALTHCARE.MARTS.DBT_RUN_LOG once snowflake-connector-python (or an Airflow
    Snowflake connection) is available in the scheduler env -- the callback runs
    in the scheduler process, which today has neither.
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
}


with DAG(
    dag_id="healthcare_pipeline",
    description="Healthcare enrollment ELT: ingest raw -> dbt staging -> core, tested per layer",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 8, 27, tz="UTC"),
    catchup=False,
    default_args=default_args,
    # DURATION SLA: no single DagRun may stay `running` longer than 30 min
    # (measured from actual run start, so upstream drift never eats the budget).
    # On breach the run is marked failed -> alert_on_failure fires. This is the
    # runaway guard; the BUSINESS DEADLINE ("ready by 07:00") is a separate,
    # pipeline-independent watcher -- see dags/healthcare_deadline_check.py.
    dagrun_timeout=timedelta(minutes=30),
    tags=["healthcare", "dbt"],
) as dag:

    # Runs the ingest package's `baseline` scenario: no batch is emitted, it just
    # prints the last committed load_id. --emit-load-id makes that the final
    # stdout line; `| tail -n1` + pipefail guarantee it survives any library
    # chatter, and BashOperator pushes that line to XCom for validate_raw.
    ingest_raw = BashOperator(
        task_id="ingest_raw",
        cwd=INGEST_CWD,
        bash_command=(
            "set -o pipefail; "
            f"{INGEST_ENV} {INGEST_PY} -m ingest load "
            "--mode append --scenario baseline --tables all "
            "--run-date {{ ds }} --emit-load-id | tail -n1"
        ),
    )

    # Asserts the load_id from ingest_raw is committed and downstream-visible.
    # No manifest exists for a baseline (no batch), so it logs a note and checks
    # only _dlt_loads status + lexical ordering -- exits 0.
    validate_raw = BashOperator(
        task_id="validate_raw",
        cwd=INGEST_CWD,
        bash_command=(
            f"{INGEST_ENV} {INGEST_PY} -m ingest validate "
            '--load-id {{ ti.xcom_pull(task_ids="ingest_raw") }} --tables all'
        ),
    )

    # Checks every RAW source table against sources.yml freshness (warn 12h /
    # error 24h, keyed off the _dlt_load_id epoch). dbt exits non-zero when a
    # source is past error_after, so this HARD-STOPS the pipeline on stale data
    # -- no point transforming it. NOTE: a `baseline` DagRun adds no new load, so
    # after ~24h with no real ingest this task will start failing; trigger a
    # scenario / `replace` load, or append `|| true` here, to keep it green.
    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command=f"{DBT} source freshness {DBT_DIRS}",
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

    test_core = BashOperator(
        task_id="test_core",
        bash_command=f"{DBT} test {DBT_DIRS} --select marts.core",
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
