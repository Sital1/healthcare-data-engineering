"""
CLI:  python -m ingest <subcommand>

  load             build (optional) + load a batch into the raw schema
  build-batch      write a delta batch to disk without loading (inspection)
  validate         check a load_id landed and is downstream-visible
  watermark show   print etl_control
  rewind-watermark move a model's last_load_id backward (backfill)
  idempotency      replay check: snapshot | rewind | compare | cleanup

Exit codes: 0 ok | 1 validation/assertion failure | 2 operational fault
            (missing file, connection) | 3 bad CLI args.
"""

from __future__ import annotations

import argparse
import logging
import random
import sys
from pathlib import Path

from . import config
from .batch import build_batch, load_base, parse_run_date, write_batch
from .scenarios import Ctx, get as get_scenario

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
log = logging.getLogger("ingest")


def _latest_committed_load_id() -> str | None:
    from .postgres_io import query
    rows = query(
        f"SELECT MAX(load_id) AS m FROM {config.RAW_SCHEMA}._dlt_loads WHERE status = 0"
    )
    return rows[0]["m"] if rows and rows[0]["m"] else None


def _target_member_ids(a: argparse.Namespace, scenario) -> list[str] | None:
    """--member-ids 'MBR1,MBR2' -> ['MBR1', 'MBR2'], or None when not given.
    Only scenarios that change EXISTING rows (changed_records,
    late_arriving_record) use it; anything else logs a warning and ignores it."""
    # Strip stray quotes too: typing "MBR1,MBR2" (with the quotes) into the
    # Airflow trigger form sends the quote characters as part of the value.
    raw = (a.member_ids or "").strip().strip("\"'")
    ids = [m.strip().strip("\"'").strip() for m in raw.split(",")]
    ids = [m for m in ids if m]
    if not ids:
        return None
    if scenario.n_changed_from != "changed_rows":
        log.warning("--member-ids is ignored by scenario '%s' (it does not change "
                    "existing rows)", scenario.name)
        return None
    log.info("targeting member_ids %s instead of sampling --changed-rows", ids)
    return ids


def _batch_keys(frames) -> dict[str, list[str]]:
    return {
        t: sorted(df[config.BUSINESS_KEY[t]].astype(str).unique().tolist())
        for t, df in frames.items()
    }


def _log_batch(scenario: str, mode: str, keys: dict[str, list[str]]) -> None:
    """Log the run type and, per table, the business keys touched + a
    ready-to-paste query so the rows are easy to inspect in the warehouse."""
    log.info("RUN TYPE: scenario=%s mode=%s tables=%s", scenario, mode,
             ",".join(keys) or "-")
    for t, ids in keys.items():
        tgt, kcol = config.INSPECT_TARGET.get(t, (t, config.BUSINESS_KEY[t]))
        preview = ids if len(ids) <= 25 else ids[:12] + ["..."] + ids[-3:]
        log.info("  %-16s %3d ids: %s", t, len(ids), ", ".join(preview))
        in_list = ", ".join(f"'{i}'" for i in ids)
        # Schema-qualified, not database-qualified: Postgres has no
        # cross-database references, so a three-part name would not paste.
        log.info("  QUERY  SELECT * FROM %s.%s WHERE %s IN (%s);",
                 config.DBT_SCHEMA, tgt, kcol, in_list)


def cmd_load(a: argparse.Namespace) -> int:
    from .pipeline import run_load

    if a.mode == "merge" and not a.allow_merge:
        log.error("merge mode is not compatible with this architecture "
                  "(would delete prior raw batches). Pass --allow-merge to force.")
        return 3
    if a.source == "api":
        log.error("--source api lands in Phase B (api-mock service not built yet)")
        return 3

    run_date = parse_run_date(a.run_date)
    tables = config.parse_tables(a.tables)

    # --- full replace (bootstrap / migration): ignores --scenario entirely ---
    if a.mode == "replace":
        res = run_load(config.resolve_data_dir(a.data_dir), tables,
                       mode="replace", refresh=a.refresh)
        log.info("replace load %s: %s", res.load_id, res.rows_by_table)
        if a.emit_load_id:
            print(res.load_id)
        return 0

    scenario = get_scenario(a.scenario)
    rng = random.Random(run_date.toordinal())
    explicit_tables = None if (a.tables or "all").lower() == "all" else tables

    # --- operational scenarios: act at the config layer, no batch ---
    if scenario.name == "missing_file":
        missing = Path("/opt/airflow/data/__missing__")
        log.info("missing_file: loading from absent dir %s", missing)
        try:
            run_load(missing, ["members"], mode="append")
        except FileNotFoundError as e:
            log.error("expected failure: %s", e)
            return 2
        log.error("missing_file scenario did NOT fail -- check the path")
        return 1

    # --- baseline: emit nothing, just surface the last good load ---
    if scenario.name == "baseline":
        lid = _latest_committed_load_id()
        if not lid:
            log.error("no committed load exists yet -- run a real load first")
            return 1
        log.info("baseline: no batch emitted; last committed load_id = %s", lid)
        if a.emit_load_id:
            print(lid)
        return 0

    # --- data scenario: build_batch -> scenario.fn -> write -> append load ---
    base = load_base(config.resolve_data_dir(a.data_dir), list(config.TABLES))
    build_tables = [t for t in scenario.build_tables if t in tables] or scenario.build_tables
    n_new = a.new_rows if scenario.n_new_from == "new_rows" else 0
    n_changed = a.changed_rows if scenario.n_changed_from == "changed_rows" else 0
    member_ids = _target_member_ids(a, scenario)

    frames = build_batch(base, build_tables, n_new, n_changed, run_date, rng,
                         member_ids=member_ids)
    ctx = Ctx(run_date=run_date, rng=rng, explicit_tables=explicit_tables,
              n_changed=a.changed_rows)
    frames = scenario.fn(frames, base, ctx)

    if not frames:
        log.error("scenario '%s' produced an empty batch (check --tables/--new-rows/"
                  "--changed-rows)", scenario.name)
        return 1

    keys = _batch_keys(frames)
    out_dir = config.work_dir() / "batch"
    write_batch(frames, config.resolve_data_dir(a.data_dir), out_dir)
    res = run_load(out_dir, list(frames), mode="append",
                   manifest_extra={"scenario": scenario.name, "keys": keys})
    log.info("scenario=%s load=%s rows=%s", scenario.name, res.load_id, res.rows_by_table)
    _log_batch(scenario.name, "append", keys)
    if a.emit_load_id:
        print(res.load_id)
    return 0


def cmd_build_batch(a: argparse.Namespace) -> int:
    scenario = get_scenario(a.scenario)
    run_date = parse_run_date(a.run_date)
    rng = random.Random(run_date.toordinal())
    tables = config.parse_tables(a.tables)
    explicit_tables = None if (a.tables or "all").lower() == "all" else tables
    base = load_base(config.resolve_data_dir(a.data_dir), list(config.TABLES))
    build_tables = [t for t in scenario.build_tables if t in tables] or scenario.build_tables
    n_new = a.new_rows if scenario.n_new_from == "new_rows" else 0
    n_changed = a.changed_rows if scenario.n_changed_from == "changed_rows" else 0
    frames = build_batch(base, build_tables, n_new, n_changed, run_date, rng,
                         member_ids=_target_member_ids(a, scenario))
    frames = scenario.fn(frames, base,
                         Ctx(run_date=run_date, rng=rng, explicit_tables=explicit_tables,
                             n_changed=a.changed_rows))
    out = Path(a.out) if a.out else config.work_dir() / "batch"
    written = write_batch(frames, config.resolve_data_dir(a.data_dir), out)
    keys = _batch_keys({t: frames[t] for t in written})
    log.info("wrote %s to %s", {t: len(frames[t]) for t in written}, out)
    _log_batch(scenario.name, "build-batch (not loaded)", keys)
    return 0


def cmd_validate(a: argparse.Namespace) -> int:
    from .validate import validate
    return validate(a.load_id, config.parse_tables(a.tables), a.expect)


def cmd_watermark(a: argparse.Namespace) -> int:
    from .watermark import show
    return show()


def cmd_rewind(a: argparse.Namespace) -> int:
    from .watermark import rewind
    return rewind(a.model, a.to, a.to_timestamp, a.force, a.dry_run)


def cmd_idempotency(a: argparse.Namespace) -> int:
    from . import idempotency as idem
    if a.step == "snapshot":
        return idem.snapshot(a.check_id, idem.parse_models(a.models), a.mode)
    if a.step == "rewind":
        return idem.rewind(idem.parse_models(a.models), a.mode, a.loads_back)
    if a.step == "compare":
        return idem.compare(a.check_id, report_only=a.report_only)
    return idem.cleanup(a.check_id)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="ingest", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    def batch_args(sp):
        sp.add_argument("--tables", default="all")
        sp.add_argument("--data-dir")
        sp.add_argument("--scenario", default="baseline")
        sp.add_argument("--new-rows", type=int, default=20)
        sp.add_argument("--changed-rows", type=int, default=5)
        sp.add_argument("--member-ids", default="",
                        help="comma-separated member_ids to change instead of sampling "
                             "--changed-rows (changed_records / late_arriving_record)")
        sp.add_argument("--run-date")

    sp = sub.add_parser("load", help="build (optional) + load a batch")
    batch_args(sp)
    sp.add_argument("--mode", choices=["replace", "append", "merge"], default="append")
    sp.add_argument("--refresh", action="store_true", help="replace mode: drop+recreate raw tables")
    sp.add_argument("--allow-merge", action="store_true")
    sp.add_argument("--source", choices=["parquet", "api"], default="parquet")
    sp.add_argument("--emit-load-id", action="store_true", help="print only the load id as the last line")
    sp.set_defaults(func=cmd_load)

    sp = sub.add_parser("build-batch", help="write a delta batch without loading")
    batch_args(sp)
    sp.add_argument("--out")
    sp.set_defaults(func=cmd_build_batch)

    sp = sub.add_parser("validate", help="check a load landed")
    sp.add_argument("--load-id", required=True)
    sp.add_argument("--tables", default="all")
    sp.add_argument("--expect", choices=["batch", "replace"], default="batch")
    sp.set_defaults(func=cmd_validate)

    sp = sub.add_parser("watermark", help="print etl_control")
    sp.add_argument("action", choices=["show"])
    sp.set_defaults(func=cmd_watermark)

    sp = sub.add_parser("rewind-watermark", help="move a model's last_load_id backward")
    sp.add_argument("--model", required=True)
    sp.add_argument("--to", help="target load_id")
    sp.add_argument("--to-timestamp", help="ISO ts; resolves to MIN committed load_id on/after")
    sp.add_argument("--force", action="store_true")
    sp.add_argument("--dry-run", action="store_true")
    sp.set_defaults(func=cmd_rewind)

    sp = sub.add_parser("idempotency", help="replay check (see ingest/idempotency.py)")
    sp.add_argument("step", choices=["snapshot", "rewind", "compare", "cleanup"])
    sp.add_argument("--check-id", default="manual")
    sp.add_argument("--models", default="all", help="'all' or csv of dbt models")
    sp.add_argument("--mode", choices=["full", "partial", "none"], default="full")
    sp.add_argument("--loads-back", type=int, default=3,
                    help="mode=partial: replay this many newest committed loads")
    sp.add_argument("--report-only", action="store_true",
                    help="compare: report differences but exit 0 (backfills)")
    sp.set_defaults(func=cmd_idempotency)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except FileNotFoundError as e:
        log.error("operational fault: %s", e)
        return 2
    except ValueError as e:
        log.error("bad input: %s", e)
        return 3


if __name__ == "__main__":
    sys.exit(main())
