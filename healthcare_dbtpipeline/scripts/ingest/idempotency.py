"""
Replay (idempotency) check: does re-running models over raw they have already
processed leave every table exactly as it was?

Driven by the healthcare_idempotency_check DAG, one subcommand per task:

  snapshot  fingerprint each model (row count + one hash over all rows, minus
            dbt_updated_at), record its bookmark, and copy the table to
            idempotency.<model> so a failure can be diffed and restored
  rewind    move the models' bookmarks back:
              full    -> '0' (replay all of raw)
              partial -> just before the N newest committed loads; a bookmark
                         already older than that is left alone (never moved
                         forward)
              none    -> nothing (an empty batch must change nothing)
  compare   fingerprint again and compare count, fingerprint and final
            bookmark with the snapshot; count differing rows against the copy.
            Exit 1 if anything differs, so the DAG task fails.
  cleanup   drop the copies (only after a clean compare)

Results go to idempotency.check_runs, one row per (check_id, model), so every
check keeps a history.

dbt_updated_at is excluded from fingerprints and diffs: it is the run's
timestamp and changes on every run by design. Everything else must match.
"""

from __future__ import annotations

import logging

from . import config
from .postgres_io import execute, query

log = logging.getLogger(__name__)

SCHEMA = "idempotency"
_CTL = f"{config.DBT_SCHEMA}.etl_control"
_LOADS = f"{config.RAW_SCHEMA}._dlt_loads"

# A row's content without the per-run timestamp.
_ROW = "(to_jsonb({a}) - 'dbt_updated_at')"


def parse_models(models: str) -> list[str]:
    """'all' or a csv of dbt models that own an etl_control bookmark."""
    if (models or "all").strip().lower() == "all":
        return list(config.MODELS)
    out = [m.strip() for m in models.split(",") if m.strip()]
    bad = [m for m in out if m not in config.MODELS]
    if bad:
        raise ValueError(f"unknown model(s) {bad}; valid: {config.MODELS}")
    return out


def _ensure() -> None:
    execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
    execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.check_runs (
            check_id        TEXT        NOT NULL,
            model           TEXT        NOT NULL,
            mode            TEXT        NOT NULL,
            rows_before     BIGINT,
            fp_before       TEXT,
            bookmark_before TEXT,
            rows_after      BIGINT,
            fp_after        TEXT,
            bookmark_after  TEXT,
            diff_rows       BIGINT,
            passed          BOOLEAN,
            started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
            finished_at     TIMESTAMPTZ,
            PRIMARY KEY (check_id, model)
        )""")


def _fingerprint(model: str) -> tuple[int, str]:
    row = _ROW.format(a="t")
    r = query(
        f"SELECT count(*) AS n, "
        f"       md5(coalesce(string_agg(md5({row}::text), '' ORDER BY md5({row}::text)), '')) AS fp "
        f"FROM {config.DBT_SCHEMA}.{model} t"
    )[0]
    return int(r["n"]), r["fp"]


def _bookmark(model: str) -> str | None:
    r = query(f"SELECT last_load_id AS l FROM {_CTL} WHERE model_name = %(m)s", m=model)
    return r[0]["l"] if r else None


def snapshot(check_id: str, models: list[str], mode: str) -> int:
    _ensure()
    execute(f"DELETE FROM {SCHEMA}.check_runs WHERE check_id = %(c)s", c=check_id)
    for m in models:
        n, fp = _fingerprint(m)
        bm = _bookmark(m)
        execute(f"DROP TABLE IF EXISTS {SCHEMA}.{m}")
        execute(f"CREATE TABLE {SCHEMA}.{m} AS SELECT * FROM {config.DBT_SCHEMA}.{m}")
        execute(
            f"INSERT INTO {SCHEMA}.check_runs (check_id, model, mode, rows_before, fp_before, bookmark_before) "
            f"VALUES (%(c)s, %(m)s, %(mode)s, %(n)s, %(fp)s, %(bm)s)",
            c=check_id, m=m, mode=mode, n=n, fp=fp, bm=bm,
        )
        log.info("snapshot %-20s rows=%-6d fp=%s bookmark=%s", m, n, fp, bm)
    return 0


def rewind(models: list[str], mode: str, loads_back: int) -> int:
    if mode == "none":
        log.info("mode=none: bookmarks left as they are (empty batch)")
        return 0
    if mode == "full":
        target = "0"
    elif mode == "partial":
        if loads_back < 1:
            raise ValueError("--loads-back must be >= 1 for mode=partial")
        r = query(
            f"SELECT load_id FROM {_LOADS} WHERE status = 0 "
            f"ORDER BY load_id DESC OFFSET %(k)s LIMIT 1", k=loads_back,
        )
        # the load just before the newest N: everything after it is replayed
        target = r[0]["load_id"] if r else "0"
    else:
        raise ValueError(f"unknown mode '{mode}' (full | partial | none)")

    for m in models:
        cur = _bookmark(m)
        if cur is None:
            log.error("no etl_control row for %s", m)
            return 1
        # dlt load ids are fixed-width text, so string order is time order
        new = min(cur, target)
        execute(f"UPDATE {_CTL} SET last_load_id = %(t)s WHERE model_name = %(m)s", t=new, m=m)
        log.info("rewind %-20s %s -> %s%s", m, cur, new,
                 "" if new != cur else "  (already older, left alone)")
    return 0


def _diff_rows(model: str) -> int:
    a, b = _ROW.format(a="t"), _ROW.format(a="b")
    live, copy = f"{config.DBT_SCHEMA}.{model}", f"{SCHEMA}.{model}"
    r = query(
        f"SELECT count(*) AS n FROM ("
        f"  (SELECT {a} FROM {live} t EXCEPT ALL SELECT {b} FROM {copy} b)"
        f"  UNION ALL"
        f"  (SELECT {b} FROM {copy} b EXCEPT ALL SELECT {a} FROM {live} t)"
        f") d"
    )
    return int(r[0]["n"])


def compare(check_id: str, report_only: bool = False) -> int:
    """Compare each snapshotted model with its state now.

    report_only (backfills): a bug-fix backfill is SUPPOSED to change data, so
    differences are reported, not failed on. passed = unchanged.
    """
    runs = query(
        f"SELECT model, mode, rows_before, fp_before, bookmark_before "
        f"FROM {SCHEMA}.check_runs WHERE check_id = %(c)s ORDER BY model", c=check_id,
    )
    if not runs:
        log.error("no snapshot found for check_id %s (did snapshot_before run?)", check_id)
        return 1
    failed = []
    for r in runs:
        m = r["model"]
        n, fp = _fingerprint(m)
        bm = _bookmark(m)
        diff = _diff_rows(m)
        ok = (n == r["rows_before"] and fp == r["fp_before"]
              and bm == r["bookmark_before"] and diff == 0)
        execute(
            f"UPDATE {SCHEMA}.check_runs SET rows_after = %(n)s, fp_after = %(fp)s, "
            f"bookmark_after = %(bm)s, diff_rows = %(d)s, passed = %(ok)s, finished_at = now() "
            f"WHERE check_id = %(c)s AND model = %(m)s",
            n=n, fp=fp, bm=bm, d=diff, ok=ok, c=check_id, m=m,
        )
        log.info("%s %-20s rows %d -> %d | fingerprint %s | bookmark %s -> %s | differing rows %d",
                 "PASS" if ok else "FAIL", m, r["rows_before"], n,
                 "same" if fp == r["fp_before"] else "CHANGED",
                 r["bookmark_before"], bm, diff)
        if not ok:
            failed.append(m)
    if report_only:
        log.info("BACKFILL REPORT: %d of %d models changed %s. Pre-backfill copies are kept "
                 "in schema %s for review or restore.", len(failed), len(runs), failed, SCHEMA)
        return 0
    if failed:
        log.error("IDEMPOTENCY CHECK FAILED for %s (mode=%s). The pre-replay copies are "
                  "kept in schema %s for diffing / restore.", failed, runs[0]["mode"], SCHEMA)
        return 1
    log.info("IDEMPOTENCY CHECK PASSED: %d models unchanged by a %s replay",
             len(runs), runs[0]["mode"])
    return 0


def cleanup(check_id: str) -> int:
    rows = query(f"SELECT model FROM {SCHEMA}.check_runs WHERE check_id = %(c)s", c=check_id)
    for r in rows:
        execute(f"DROP TABLE IF EXISTS {SCHEMA}.{r['model']}")
    log.info("dropped %d pre-replay copies", len(rows))
    return 0
