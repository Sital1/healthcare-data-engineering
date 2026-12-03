"""
Monthly reporting marts.

    dbt_marts -> test_marts

Runs on the 1st of each month (08:00 UTC, after the 06:00 daily pipeline and
the 07:00 deadline check) and rebuilds models/marts/reporting from scratch:
mart_enrollment_monthly, mart_billing_monthly (tables) and the
mart_billing_summary view. Every complete month through the end of the
previous month is recomputed on every run, so late data and corrections to
any past month are picked up with no incremental logic.

The report boundary comes from the run's data interval, not from "today":
report_end = the last day of the month before the interval's end, so the run
at 2027-01-01 08:00 reports through 2026-12-31, and a manual trigger on
2026-12-02 reports through 2026-11-30. It is passed to `dbt run` and `dbt test` as the same
--vars, so the marts and assert_marts_reconcile_to_facts use one boundary,
and re-running or backfilling a month reproduces that month's report.
Override with the `report_end` param (YYYY-MM-DD) for a one-off.

Shares the single-slot pool `healthcare_warehouse` with the other DAGs, so it
never runs alongside the daily pipeline or the idempotency check.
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
# Last day of the reported period: the param if given, else the last day of
# the month BEFORE this run's data_interval_end. Scheduled run 2027-01-01 ->
# 2026-12-31; a manual trigger on 2026-12-02 -> 2026-11-30 (never a partial
# month, whichever cron timetable Airflow uses).
REPORT_END = (
    "{{ params.report_end or "
    "data_interval_end.start_of('month').subtract(days=1).strftime('%Y-%m-%d') }}"
)
VARS = "--vars '{\"report_end\": \"" + REPORT_END + "\"}'"


def alert_on_failure(context: dict) -> None:
    ti = context["task_instance"]
    log.error("MARTS ALERT | dag=%s task=%s run_id=%s exception: %s | log: %s",
              ti.dag_id, ti.task_id, ti.run_id, context.get("exception"), ti.log_url)


default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "pool": "healthcare_warehouse",
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="healthcare_marts_monthly",
    description="Rebuild the reporting marts for all complete months (1st of each month)",
    schedule="0 8 1 * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        # type includes "null" so the trigger form treats it as optional; the
        # pattern only applies when a value is given.
        "report_end": Param(
            None, type=["null", "string"], pattern=r"^\d{4}-\d{2}-\d{2}$",
            description="Optional YYYY-MM-DD override for the last day reported. "
                        "Leave empty = last day of the previous month.",
        ),
    },
    dagrun_timeout=timedelta(minutes=30),
    tags=["healthcare", "dbt", "marts"],
) as dag:

    dbt_marts = BashOperator(
        task_id="dbt_marts",
        bash_command=f"{DBT} run {DBT_DIRS} --select marts.reporting {VARS}",
    )

    # Grain / range tests plus assert_marts_reconcile_to_facts (mart totals
    # must equal fact totals over the same report period).
    test_marts = BashOperator(
        task_id="test_marts",
        bash_command=f"{DBT} test {DBT_DIRS} --select marts.reporting {VARS}",
    )

    dbt_marts >> test_marts
