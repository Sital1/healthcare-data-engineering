"""
Replay (idempotency) check for the healthcare models.

    snapshot_before -> rewind_bookmarks -> dbt_replay -> test_core
      -> compare_after -> cleanup

Proves that re-running models over raw they have already processed leaves
every table exactly as it was (row count, a hash over every row minus
dbt_updated_at, final bookmark, and a row-level diff against a copy). That is
the property a real backfill depends on.

Params (Trigger DAG w/ config):
  mode        full    -> rewind bookmarks to '0', replay all of raw (default)
              partial -> replay only the `loads_back` newest committed loads
                         (proves a replayed slice can't push data backwards)
              none    -> no rewind; an empty batch must change nothing
  loads_back  how many newest loads a partial replay covers (default 3)
  models      'all' (the 7 dims/facts) or a csv, e.g. 'dim_member,fact_billing'

On failure the pre-replay copies stay in schema `idempotency` (one table per
model) for diffing or restoring; results of every check are kept in
idempotency.check_runs. On success the copies are dropped.

Never runs alongside healthcare_pipeline: both move bookmarks, so both DAGs put
their tasks in the single-slot pool `healthcare_warehouse`.
"""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param

log = logging.getLogger(__name__)

DBT = "/home/airflow/dbt_venv/bin/dbt"
DBT_DIRS = (
    "--project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt "
    "--log-path /opt/airflow/logs/dbt/{{ run_id }}/{{ ti.task_id }}"
)
IDEM = ("PYTHONPATH=/opt/airflow/ingest_src /home/airflow/ingest_venv/bin/python "
        "-m ingest idempotency")
CHECK = "--check-id '{{ run_id }}'"
MODELS = "--models '{{ params.models }}'"
# dbt selector for the chosen models ('all' -> the whole core mart layer)
SELECT = ("--select {{ 'marts.core' if params.models == 'all' "
          "else params.models | replace(',', ' ') }}")


def alert_on_failure(context: dict) -> None:
    ti = context["task_instance"]
    log.error("IDEMPOTENCY ALERT | dag=%s task=%s run_id=%s exception: %s | log: %s",
              ti.dag_id, ti.task_id, ti.run_id, context.get("exception"), ti.log_url)


default_args = {
    "retries": 0,                      # a failed check should be looked at, not retried
    "pool": "healthcare_warehouse",    # one writer to the warehouse at a time
    "on_failure_callback": alert_on_failure,
}

params = {
    "mode": Param("full", type="string", enum=["full", "partial", "none"],
                  description="full: replay all of raw. partial: replay the newest "
                              "loads_back loads. none: no rewind."),
    "loads_back": Param(3, type="integer", minimum=1,
                        description="mode=partial: number of newest loads to replay."),
    "models": Param("all", type="string",
                    description="'all' or csv of models, e.g. 'dim_member,fact_billing'."),
}

with DAG(
    dag_id="healthcare_idempotency_check",
    description="Replay check: rewind bookmarks, re-run, prove nothing changed",
    schedule=None,                      # manual for now; weekly once it has proven itself
    start_date=pendulum.datetime(2026, 11, 30, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params=params,
    dagrun_timeout=timedelta(minutes=30),
    tags=["healthcare", "dbt", "quality"],
) as dag:

    snapshot_before = BashOperator(
        task_id="snapshot_before",
        cwd="/opt/airflow",
        bash_command=f"{IDEM} snapshot {CHECK} {MODELS} --mode '{{{{ params.mode }}}}'",
    )

    rewind_bookmarks = BashOperator(
        task_id="rewind_bookmarks",
        cwd="/opt/airflow",
        bash_command=(f"{IDEM} rewind {CHECK} {MODELS} --mode '{{{{ params.mode }}}}' "
                      "--loads-back {{ params.loads_back }}"),
    )

    dbt_replay = BashOperator(
        task_id="dbt_replay",
        bash_command=f"{DBT} run {DBT_DIRS} {SELECT}",
    )

    test_core = BashOperator(
        task_id="test_core",
        # cautious: core-only tests (the mart reconciliation test is not replayed here)
        bash_command=f"{DBT} test {DBT_DIRS} --select marts.core --indirect-selection cautious",
    )

    # Runs even if the replay or the tests failed, so every check records its
    # result and the diff (a failed replay is exactly what this DAG is for).
    compare_after = BashOperator(
        task_id="compare_after",
        cwd="/opt/airflow",
        trigger_rule="all_done",
        bash_command=f"{IDEM} compare {CHECK}",
    )

    cleanup = BashOperator(
        task_id="cleanup",
        cwd="/opt/airflow",
        bash_command=f"{IDEM} cleanup {CHECK}",
    )

    snapshot_before >> rewind_bookmarks >> dbt_replay >> test_core >> compare_after >> cleanup
