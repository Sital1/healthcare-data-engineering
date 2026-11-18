"""
healthcare_deadline_check -- business-deadline watcher for healthcare_pipeline.

DEADLINE SLA (this file): downstream consumers need the data by 07:00 America/
Chicago. This DAG is scheduled at 07:00, depends on NOTHING, and just reports
whether the pipeline's latest run actually succeeded:

  - latest run succeeded, recently  -> exit green, nothing to do
  - running / failed / queued / missing -> notify downstream "data not
    available today" and fail this task

It is independent of the pipeline and fires on its own schedule, so it always
reports at 07:00 -- pipeline slow, broken, or never started are all covered. A
trailing task inside the pipeline could not: if the pipeline is stuck, the
trailing task never runs.

Airflow 3 tasks have NO metadata-DB access (Task SDK isolation), so this cannot
shell out to `airflow dags list-runs`. It calls the REST API on the api-server
instead: POST /auth/token for a JWT, then GET .../dagRuns?order_by=-run_after.

DURATION SLA (the other one) is dagrun_timeout=30min on healthcare_pipeline
itself -- a different guarantee (cap run length vs. hit a clock time).
"""

from __future__ import annotations

import logging

import pendulum
import requests

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

log = logging.getLogger(__name__)

WATCHED_DAG = "healthcare_pipeline"
TZ = "America/Chicago"
DEADLINE_LABEL = "07:00 " + TZ
# A success older than this is a stale run from a previous day, not today's load.
FRESH_HOURS = 12

# Internal service name on the compose network. Creds are the compose defaults --
# TODO(4.3b): move to an Airflow Connection / Variable instead of hardcoding.
API_BASE = "http://airflow-apiserver:8080"
API_USER = "airflow"
API_PASS = "airflow"
HTTP_TIMEOUT = 15


def _deadline_missed(detail: str) -> None:
    # TODO(4.3b): real downstream notification -- Slack / email / a
    # "feed_not_ready" flag row in the warehouse the consumers check.
    log.error(
        "DEADLINE MISSED | %s not ready by %s | %s | notifying downstream: "
        "data not available today.",
        WATCHED_DAG,
        DEADLINE_LABEL,
        detail,
    )
    raise RuntimeError(f"{WATCHED_DAG} missed {DEADLINE_LABEL} deadline: {detail}")


def _latest_run() -> dict | None:
    token_resp = requests.post(
        f"{API_BASE}/auth/token",
        json={"username": API_USER, "password": API_PASS},
        timeout=HTTP_TIMEOUT,
    )
    token_resp.raise_for_status()
    token = token_resp.json()["access_token"]

    runs_resp = requests.get(
        f"{API_BASE}/api/v2/dags/{WATCHED_DAG}/dagRuns",
        params={"order_by": "-run_after", "limit": 1},
        headers={"Authorization": f"Bearer {token}"},
        timeout=HTTP_TIMEOUT,
    )
    runs_resp.raise_for_status()
    runs = runs_resp.json().get("dag_runs", [])
    return runs[0] if runs else None


def check_deadline(**_) -> None:
    latest = _latest_run()
    if latest is None:
        _deadline_missed("no DagRuns exist for the pipeline")

    started = pendulum.parse(latest["run_after"])
    age_h = (pendulum.now("UTC") - started).total_seconds() / 3600

    if latest["state"] == "success" and age_h <= FRESH_HOURS:
        log.info(
            "Deadline OK: %s run %s succeeded %.1fh ago.",
            WATCHED_DAG,
            latest["dag_run_id"],
            age_h,
        )
        return

    _deadline_missed(
        f"latest run {latest['dag_run_id']} state={latest['state']} age={age_h:.1f}h"
    )


with DAG(
    dag_id="healthcare_deadline_check",
    description="Business-deadline watcher: is healthcare_pipeline data ready by 07:00?",
    schedule="0 7 * * *",
    start_date=pendulum.datetime(2026, 8, 29, tz=TZ),
    catchup=False,
    # A missed deadline is a fact, not a transient error -- do not retry.
    default_args={"retries": 0},
    tags=["healthcare", "sla"],
) as dag:

    PythonOperator(
        task_id="check_deadline",
        python_callable=check_deadline,
    )
