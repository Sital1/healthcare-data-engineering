"""
etl_control watermark helpers.

`show`   -- print every etl_control row.
`rewind` -- move a model's last_load_id BACKWARD so the next dbt run reprocesses
            every load since that point (backfill / reprocess-after-bugfix).
            Refuses a FORWARD move without --force. This is the only non-dbt
            writer of etl_control the design allows.
"""

from __future__ import annotations

import logging

from . import config
from .snowflake_io import execute, query

log = logging.getLogger("ingest.watermark")

_CTL = f"{config.HEALTHCARE_DB}.{config.DBT_SCHEMA}.etl_control"
_LOADS = f"{config.HEALTHCARE_DB}.{config.RAW_SCHEMA}._dlt_loads"


def show() -> int:
    rows = query(
        f"SELECT model_name, last_load_id, last_run_at, rows_processed "
        f"FROM {_CTL} ORDER BY model_name"
    )
    if not rows:
        log.warning("etl_control is empty (run `dbt run-operation init_etl_control`)")
        return 0
    w = max(len(r["MODEL_NAME"]) for r in rows)
    print(f"{'model_name':<{w}}  {'last_load_id':<22}  last_run_at            rows")
    for r in rows:
        print(f"{r['MODEL_NAME']:<{w}}  {str(r['LAST_LOAD_ID']):<22}  "
              f"{str(r['LAST_RUN_AT']):<21}  {r['ROWS_PROCESSED']}")
    return 0


def _resolve_target(to_load_id: str | None, to_timestamp: str | None) -> str:
    if to_load_id:
        return to_load_id
    row = query(
        f"SELECT MIN(load_id) AS m FROM {_LOADS} "
        f"WHERE status = 0 AND CAST(SPLIT_PART(load_id, '.', 1) AS TIMESTAMP) >= %(ts)s",
        ts=to_timestamp,
    )
    m = row[0]["M"] if row else None
    if not m:
        raise ValueError(f"no committed load on/after {to_timestamp}")
    return m


def rewind(model: str, to_load_id: str | None = None, to_timestamp: str | None = None,
           force: bool = False, dry_run: bool = False) -> int:
    if not (to_load_id or to_timestamp):
        raise ValueError("give --to LOAD_ID or --to-timestamp ISO")
    models = config.MODELS if model == "__all__" else [model]
    for m in models:
        if m not in config.MODELS:
            raise ValueError(f"unknown model '{m}'; valid: {config.MODELS + ['__all__']}")

    target = _resolve_target(to_load_id, to_timestamp)
    rc = 0
    for m in models:
        cur_rows = query(f"SELECT last_load_id AS l FROM {_CTL} WHERE model_name = %(m)s", m=m)
        if not cur_rows:
            log.error("FAIL: no etl_control row for %s", m)
            rc = 1
            continue
        current = cur_rows[0]["L"]
        if current is not None and target > current and not force:
            log.error("REFUSED: %s current=%s -> target=%s is a FORWARD move "
                      "(use --force to override)", m, current, target)
            rc = 1
            continue
        if dry_run:
            log.info("DRY-RUN: would set %s.last_load_id %s -> %s", m, current, target)
            continue
        execute(
            f"UPDATE {_CTL} SET last_load_id = %(t)s, last_run_at = current_timestamp() "
            f"WHERE model_name = %(m)s",
            t=target, m=m,
        )
        log.info("rewound %s.last_load_id %s -> %s", m, current, target)
    return rc
