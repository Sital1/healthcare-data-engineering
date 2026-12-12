"""
Reset the healthcare warehouse and rebuild it from scratch.

    check_confirm -> drop_dbt_schema -> reload_raw -> init_etl_control
      -> unpause_dags -> run_pipeline -> run_marts -> restore_pause

run_pipeline and run_marts trigger the real healthcare_pipeline and
healthcare_marts_monthly DAGs and wait for each run to finish, so the rebuild
always matches what those DAGs do.

Manual only, never scheduled. Trigger with the `confirm` switch turned on;
with it off, check_confirm fails and nothing is touched.

Deletes:
  - the whole dbt schema ($HEALTHCARE_DBT_SCHEMA): every dim, fact and mart,
    etl_control and dq_duplicate_log
  - raw history: raw is dropped and reloaded from the base parquet files only,
    so every scenario load is gone
  - the new_rows id counter (new members start again at MBR9900001)

Leaves alone: Airflow's own metadata, the `idempotency` schema, the base
parquet files.

The tasks that write to the warehouse run in the single-slot pool
`healthcare_warehouse`, so the pipeline and the idempotency check can never
run against it at the same time.
"""

from __future__ import annotations

import logging
from datetime import timedelta

import requests

from airflow import DAG
from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param

log = logging.getLogger(__name__)

DBT = "/home/airflow/dbt_venv/bin/dbt"
DBT_DIRS = (
    "--project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt "
    "--log-path /opt/airflow/logs/dbt/{{ run_id }}/{{ ti.task_id }}"
)
INGEST = ("PYTHONPATH=/opt/airflow/ingest_src /home/airflow/ingest_venv/bin/python "
          "-m ingest")
# Single-slot pool shared with healthcare_pipeline and the idempotency check.
# Set per task, not in default_args: the trigger tasks added later wait on the
# pipeline, and holding this slot while waiting would block the pipeline.
POOL = "healthcare_warehouse"

# Airflow's REST API, used to pause/unpause DAGs (Airflow 3 tasks cannot write
# to the metadata DB directly). Internal service name on the compose network;
# creds are the compose defaults, same as healthcare_deadline_check.py --
# TODO(4.3b): move to an Airflow Connection / Variable instead of hardcoding.
API_BASE = "http://airflow-apiserver:8080"
API_USER = "airflow"
API_PASS = "airflow"
HTTP_TIMEOUT = 15

# The DAGs this reset runs after the warehouse is wiped, in order.
DAGS_TO_RUN = ["healthcare_pipeline", "healthcare_marts_monthly"]


def alert_on_failure(context: dict) -> None:
    ti = context["task_instance"]
    log.error("RESET ALERT | dag=%s task=%s run_id=%s exception: %s | log: %s",
              ti.dag_id, ti.task_id, ti.run_id, context.get("exception"), ti.log_url)


default_args = {
    "retries": 0,                      # a failed reset needs a person, not a retry
    "on_failure_callback": alert_on_failure,
}

params = {
    "confirm": Param(
        False,
        type="boolean",
        title="I understand this deletes all dbt tables and raw history",
        description="Turn on to actually reset. Off (the default) fails the run "
                    "before anything is touched.",
    ),
}


def _check_confirm(params: dict) -> None:
    if params.get("confirm") is not True:
        raise AirflowFailException("Reset not confirmed: turn on 'confirm' to reset the warehouse.")
    log.info("Reset confirmed.")


def _api_token() -> str:
    """Log in to the REST API and return a JWT for the Authorization header."""
    resp = requests.post(
        f"{API_BASE}/auth/token",
        json={"username": API_USER, "password": API_PASS},
        timeout=HTTP_TIMEOUT,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def _is_paused(token: str, dag_id: str) -> bool:
    resp = requests.get(
        f"{API_BASE}/api/v2/dags/{dag_id}",
        headers={"Authorization": f"Bearer {token}"},
        timeout=HTTP_TIMEOUT,
    )
    resp.raise_for_status()
    return bool(resp.json()["is_paused"])


def _set_paused(token: str, dag_id: str, paused: bool) -> None:
    resp = requests.patch(
        f"{API_BASE}/api/v2/dags/{dag_id}",
        json={"is_paused": paused},
        headers={"Authorization": f"Bearer {token}"},
        timeout=HTTP_TIMEOUT,
    )
    resp.raise_for_status()


def _unpause_dags() -> dict[str, bool]:
    """Unpause every DAG in DAGS_TO_RUN so the trigger tasks' runs can execute.

    Returns {dag_id: was_paused}; Airflow stores the return value as this
    task's XCom, and restore_pause reads it to re-pause only the DAGs that
    were paused before the reset.
    """
    token = _api_token()
    was_paused: dict[str, bool] = {}
    for dag_id in DAGS_TO_RUN:
        was_paused[dag_id] = _is_paused(token, dag_id)
        if was_paused[dag_id]:
            _set_paused(token, dag_id, False)
            log.info("unpaused %s", dag_id)
        else:
            log.info("%s was already unpaused; leaving it", dag_id)
    return was_paused


def _restore_pause(ti) -> None:
    """Re-pause only the DAGs that unpause_dags found paused.

    Runs with trigger_rule all_done, so also after a failed pipeline or marts
    run. If unpause_dags never ran (confirm switch off, or an earlier task
    failed), there is no XCom and nothing was unpaused, so nothing to undo.
    """
    was_paused = ti.xcom_pull(task_ids="unpause_dags")
    if not was_paused:
        log.info("unpause_dags left no record (it did not run); nothing to restore")
        return
    to_pause = [dag_id for dag_id, paused in was_paused.items() if paused]
    if not to_pause:
        log.info("no DAG was paused before the reset; leaving all unpaused")
        return
    token = _api_token()
    for dag_id in to_pause:
        _set_paused(token, dag_id, True)
        log.info("re-paused %s", dag_id)


with DAG(
    dag_id="healthcare_reset",
    description="Drop the dbt schema, reload raw from the base files, rebuild from scratch",
    schedule=None,                      # manual only: this deletes everything
    max_active_runs=1,
    default_args=default_args,
    params=params,
    dagrun_timeout=timedelta(minutes=120),
    tags=["healthcare", "dbt", "reset"],
) as dag:

    check_confirm = PythonOperator(
        task_id="check_confirm",
        python_callable=_check_confirm,
    )

    # ON_ERROR_STOP=1: without it psql exits 0 even when the SQL fails, and
    # the task would go green with nothing dropped.
    drop_dbt_schema = BashOperator(
        task_id="drop_dbt_schema",
        pool=POOL,
        bash_command=(
            'PGPASSWORD="$HEALTHCARE_PG_PASSWORD" psql '
            '-h "$HEALTHCARE_PG_HOST" -p "$HEALTHCARE_PG_PORT" '
            '-U "$HEALTHCARE_PG_USER" -d "$HEALTHCARE_PG_DB" '
            "-v ON_ERROR_STOP=1 "
            '-c "DROP SCHEMA IF EXISTS $HEALTHCARE_DBT_SCHEMA CASCADE; '
            'CREATE SCHEMA $HEALTHCARE_DBT_SCHEMA;"'
        ),
    )

    # Replace load with --refresh (drop + recreate the raw tables), then check
    # every table landed with the base parquet's row counts, then restart the
    # new_rows counter. set -e / pipefail: stop at the first failure, so a
    # failed load never reaches validate or the counter reset.
    reload_raw = BashOperator(
        task_id="reload_raw",
        pool=POOL,
        cwd="/opt/airflow",             # dlt finds .dlt/secrets.toml from here
        bash_command=(
            "set -euo pipefail; "
            f"LOAD_ID=$({INGEST} load --mode replace --refresh --emit-load-id | tail -n1); "
            'echo "replace load: $LOAD_ID"; '
            f'{INGEST} validate --load-id "$LOAD_ID" --tables all --expect replace; '
            'rm -f "$INGEST_WORK_DIR/new_rows.seq"'
        ),
    )

    # The staging views read their bookmarks from etl_control, so it must
    # exist before the pipeline creates them.
    init_etl_control = BashOperator(
        task_id="init_etl_control",
        pool=POOL,
        bash_command=f"{DBT} run-operation init_etl_control {DBT_DIRS}",
    )

    # No pool: it only talks to Airflow's API, not the warehouse.
    unpause_dags = PythonOperator(
        task_id="unpause_dags",
        python_callable=_unpause_dags,
    )

    # Trigger the real DAGs and wait for each run to finish. No pool on these:
    # a task waiting on the pipeline while holding the only warehouse slot
    # would block the pipeline's own tasks forever. deferrable=True hands the
    # waiting to the triggerer, so no worker slot sits idle meanwhile.
    # logical_date is left unset, so each run is dated "now": the pipeline's
    # {{ ds }} and the marts DAG's data_interval_end both get a value.
    run_pipeline = TriggerDagRunOperator(
        task_id="run_pipeline",
        trigger_dag_id="healthcare_pipeline",
        # Raw was just reloaded, so load nothing more and only build. Spelled
        # out rather than relying on the pipeline's defaults.
        conf={"scenario": "baseline", "mode": "append"},
        wait_for_completion=True,
        deferrable=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    # Its default report_end: the last day of the month before this run.
    run_marts = TriggerDagRunOperator(
        task_id="run_marts",
        trigger_dag_id="healthcare_marts_monthly",
        wait_for_completion=True,
        deferrable=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    # Put each DAG's pause switch back how unpause_dags found it. all_done: run
    # even when run_pipeline / run_marts failed, so a failed reset never
    # leaves a DAG unpaused that you had paused. No pool: API only.
    restore_pause = PythonOperator(
        task_id="restore_pause",
        python_callable=_restore_pause,
        trigger_rule="all_done",
    )

    (
        check_confirm
        >> drop_dbt_schema
        >> reload_raw
        >> init_etl_control
        >> unpause_dags
        >> run_pipeline
        >> run_marts
        >> restore_pause
    )
