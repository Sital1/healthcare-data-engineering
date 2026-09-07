"""
Post-load validation (the validate_raw task).

Checks, each logged; any failure -> exit 1:
  1. raw._dlt_loads has a row for this load_id with status = 0 (committed).
  2. load_id is lexically greater than the previous committed load_id
     (proves the staging watermark predicate `_dlt_load_id > last_load_id`
     will actually see it).
  3. If a manifest exists for this load_id, per-table
     count(*) WHERE _dlt_load_id = :id  matches the expected count.
     (baseline emits no batch -> no manifest -> this step logs + skips.)
"""

from __future__ import annotations

import json
import logging

from . import config
from .postgres_io import query

log = logging.getLogger("ingest.validate")

# Schema only -- Postgres has no cross-database references, so the database
# name lives in the connection, not in the identifier.
_RAW = config.RAW_SCHEMA


def _manifest(load_id: str) -> dict | None:
    p = config.work_dir() / "loads" / f"{load_id}.json"
    return json.loads(p.read_text()) if p.is_file() else None


def validate(load_id: str, tables: list[str], expect: str = "batch") -> int:
    ok = True

    committed = query(
        f"SELECT status FROM {_RAW}._dlt_loads WHERE load_id = %(lid)s",
        lid=load_id,
    )
    if not committed:
        log.error("FAIL: no _dlt_loads row for load_id=%s", load_id)
        return 1
    status = committed[0]["status"]
    if status == 0:
        log.info("OK: load %s is committed (status=0)", load_id)
    else:
        log.error("FAIL: load %s status=%s (not committed)", load_id, status)
        ok = False

    prev = query(
        f"SELECT MAX(load_id) AS m FROM {_RAW}._dlt_loads "
        f"WHERE status = 0 AND load_id <> %(lid)s",
        lid=load_id,
    )
    prev_max = prev[0]["m"] if prev else None
    if prev_max is None or load_id > prev_max:
        log.info("OK: load_id %s > previous %s (downstream-visible)", load_id, prev_max)
    else:
        log.error("FAIL: load_id %s <= previous %s -- staging watermark will skip it",
                  load_id, prev_max)
        ok = False

    man = _manifest(load_id)
    if man is None:
        log.warning("no manifest for load_id=%s -- skipping per-table row counts "
                    "(expected for the baseline scenario)", load_id)
    else:
        for t in (tables if expect != "replace" else config.TABLES):
            if t not in man["tables"]:
                continue
            expected = man["tables"][t]
            got = query(
                f"SELECT count(*) AS c FROM {_RAW}.{config.RAW_TABLE[t]} "
                f"WHERE _dlt_load_id = %(lid)s",
                lid=load_id,
            )[0]["c"]
            if got == expected:
                log.info("OK: %s landed %s rows for this load", t, got)
            else:
                log.error("FAIL: %s landed %s rows, manifest expected %s", t, got, expected)
                ok = False

    return 0 if ok else 1
