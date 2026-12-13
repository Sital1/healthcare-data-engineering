"""
Backfill dim_member after a bug fix, and report what changed.

    snapshot_before -> rewind_dim_member -> dbt_backfill -> test_core -> report

Use after fixing a bug in stg_members / dim_member: rewinds only dim_member's
bookmark, redeploys the stg_members view (so a staging fix takes effect),
rebuilds dim_member from the raw loads it has already processed
(with the fixed logic), and lets the three facts re-point their member_key to
the rebuilt versions. Then reports, per model, rows before/after and how many
rows differ. Unlike the idempotency check, differences are the point here, so
they are reported, not failed on.

Why only dim_member: it rebuilds each member's whole timeline from raw
history, so a backfill corrects past versions too. dim_plan / dim_group /
dim_provider only compare their open version, so a backfill there would add a
version dated today instead of fixing history (needs a --full-refresh).

The facts' bookmarks are NOT rewound: no fact data is reprocessed. They are
run only so their re-point pre-hook moves member_key onto the rebuilt
versions, and they are snapshotted so the report shows those changes.

Pre-backfill copies stay in schema `idempotency` (one table per model) for
review or restore; the next snapshot of either DAG replaces them.

Params:
  mode        full    -> rebuild from all of raw (default)
              partial -> replay only the `loads_back` newest committed loads
  loads_back  mode=partial: how many newest loads to replay

The reporting marts are not rebuilt here: trigger healthcare_marts_monthly
afterwards if the change should show in reports before the 1st.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Param
from airflow.sdk.exceptions import AirflowFailException

log = logging.getLogger(__name__)

DBT = "/home/airflow/dbt_venv/bin/dbt"
DBT_DIRS = (
    "--project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt "
    "--log-path /opt/airflow/logs/dbt/{{ run_id }}/{{ ti.task_id }}"
)
IDEM = ("PYTHONPATH=/opt/airflow/ingest_src /home/airflow/ingest_venv/bin/python "
        "-m ingest idempotency")
CHECK = "--check-id '{{ run_id }}'"
MODE = "--mode '{{ params.mode }}'"
# Snapshotted and reported: dim_member plus the facts whose keys point at it.
REPORTED = "dim_member,fact_enrollment,fact_billing,fact_pcp_assignment"


def alert_on_failure(context: dict) -> None:
    ti = context["task_instance"]
    log.error("BACKFILL ALERT | dag=%s task=%s run_id=%s exception: %s | log: %s",
              ti.dag_id, ti.task_id, ti.run_id, context.get("exception"), ti.log_url)


def _fail_run() -> None:
    raise AirflowFailException("A backfill task failed; see the red task. dim_member's "
                               "bookmark may still be rewound: the next pipeline run "
                               "rebuilds it from raw, which is safe.")


default_args = {
    "retries": 0,                      # a failed backfill needs a person, not a retry
    "pool": "healthcare_warehouse",    # every task writes to the warehouse
    "on_failure_callback": alert_on_failure,
}

params = {
    "mode": Param("full", type="string", enum=["full", "partial"],
                  description="full: rebuild every member from all of raw; use this "
                              "after a bug fix. partial: rebuild only members with rows "
                              "in the newest loads_back loads; everyone else keeps their "
                              "old versions."),
    "loads_back": Param(3, type="integer", minimum=1,
                        description="mode=partial: number of newest loads to replay."),
}

with DAG(
    dag_id="healthcare_backfill_member",
    description="Rebuild dim_member after a bug fix and report what changed",
    schedule=None,                      # manual: run after a fix
    start_date=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params=params,
    dagrun_timeout=timedelta(minutes=30),
    tags=["healthcare", "dbt", "backfill"],
) as dag:

    snapshot_before = BashOperator(
        task_id="snapshot_before",
        cwd="/opt/airflow",
        bash_command=f"{IDEM} snapshot {CHECK} --models {REPORTED} {MODE}",
    )

    # Only dim_member's bookmark moves; the facts keep theirs.
    rewind_dim_member = BashOperator(
        task_id="rewind_dim_member",
        cwd="/opt/airflow",
        bash_command=(f"{IDEM} rewind --models dim_member {MODE} "
                      "--loads-back {{ params.loads_back }}"),
    )

    # stg_members first, so a fix in the staging view is deployed before
    # dim_member reads it (dbt only rebuilds a view when it is selected), then
    # dim_member and everything in marts.core downstream of it (the 3 facts).
    # Space = union, comma = intersection.
    dbt_backfill = BashOperator(
        task_id="dbt_backfill",
        bash_command=f'{DBT} run {DBT_DIRS} --select stg_members "dim_member+,marts.core"',
    )

    test_core = BashOperator(
        task_id="test_core",
        bash_command=f"{DBT} test {DBT_DIRS} --select marts.core --indirect-selection cautious",
    )

    # Runs even if the rebuild or tests failed, so every backfill gets a report.
    report = BashOperator(
        task_id="report",
        cwd="/opt/airflow",
        trigger_rule="all_done",
        bash_command=f"{IDEM} compare {CHECK} --report-only",
    )

    # Airflow sets a run's state from its LAST tasks. report always succeeds
    # (all_done), so without this a run whose rebuild failed would show green.
    # The watcher runs only if some task failed, and then fails itself, which
    # fails the run; otherwise it is skipped and the run succeeds.
    watcher = PythonOperator(
        task_id="watcher",
        trigger_rule="one_failed",
        pool="default_pool",            # touches no warehouse
        python_callable=_fail_run,
    )

    snapshot_before >> rewind_dim_member >> dbt_backfill >> test_core >> report
    [snapshot_before, rewind_dim_member, dbt_backfill, test_core, report] >> watcher
