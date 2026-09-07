"""
Named DQ failure scenarios (Phase 5).

A scenario is either:
  kind="data"        -- a pure transform  fn(frames, base, ctx) -> frames
                        applied after build_batch, before the parquet write.
  kind="operational" -- handled in __main__ at the config layer (missing_file
                        points ingest at an absent dir; api_unavailable points
                        it at a dead host). No frame transform.

`ctx` carries: run_date (date), rng (random.Random), target_tables (list[str]),
n_changed (int).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Callable

import pandas as pd

Frames = dict[str, pd.DataFrame]


@dataclass
class Ctx:
    run_date: object
    rng: object
    explicit_tables: list[str] | None   # None when --tables was "all"
    n_changed: int


@dataclass
class Scenario:
    name: str
    kind: str                      # "data" | "operational"
    help: str
    # tables build_batch should populate, and with how many new/changed rows
    build_tables: list[str]
    n_new_from: str = "zero"       # "new_rows" | "zero"
    n_changed_from: str = "zero"   # "changed_rows" | "zero"
    fn: Callable[[Frames, Frames, Ctx], Frames] | None = None


# --- data scenario transforms ------------------------------------------

def _identity(frames: Frames, base: Frames, ctx: Ctx) -> Frames:
    return frames


def _duplicate_records(frames: Frames, base: Frames, ctx: Ctx) -> Frames:
    """Emit K base rows twice within one load -> dup_count_in_load > 1 ->
    duplicate_<t>_id_in_load flag -> the batch-scoped staging test fails."""
    target = (ctx.explicit_tables or ["premium_billing"])[0]
    k = ctx.n_changed or 50
    rows = base[target].sample(min(k, len(base[target])),
                               random_state=ctx.rng.randint(0, 1 << 30))
    return {target: pd.concat([rows, rows], ignore_index=True)}


def _invalid_status_code(frames: Frames, base: Frames, ctx: Ctx) -> Frames:
    """Set coverage_type='INVALID' on the new enrollment rows -> the existing
    accepted_values(stg_enrollment.coverage_type) test (error) fails."""
    df = frames["enrollment"].copy()
    df["coverage_type"] = "INVALID"
    frames["enrollment"] = df
    return frames


def _changed_records(frames: Frames, base: Frames, ctx: Ctx) -> Frames:
    """Legit 'as of now' updates (updated_at = run_date, NOT backdated):
      members     -> SCD2 contact change  -> a new dim_member version dated today
      enrollments -> set termination_date -> fact_enrollment merge updates in place
    """
    now = pd.Timestamp(ctx.run_date) + pd.Timedelta(hours=12)   # noon UTC = same calendar day everywhere
    if "members" in frames:
        m = frames["members"].copy()
        m["email"] = [f"updated.{i}@example.com" for i in range(len(m))]
        m["phone"] = "555-0100-0001"
        m["address_line1"] = ["Updated " + str(a) for a in m["address_line1"]]
        m["city"] = "Newtown"
        m["zip_code"] = "99001"
        m["updated_at"] = now
        frames["members"] = m
    if "enrollment" in frames:
        e = frames["enrollment"].copy()
        e["termination_date"] = now
        e["updated_at"] = now
        frames["enrollment"] = e
    return frames


def _late_arriving_record(frames: Frames, base: Frames, ctx: Ctx) -> Frames:
    """Mutate an SCD2 attr on sampled members and backdate updated_at 30d, so
    dim_member closes the current version at (run_date-30d) and inserts a new
    version whose business time (valid_from) precedes its system time."""
    df = frames["members"].copy()
    backdated = pd.Timestamp(ctx.run_date) - timedelta(days=30) + timedelta(hours=12)
    df["address_line1"] = ["Corrected " + str(a) for a in df["address_line1"]]
    df["city"] = "Rivertown"
    df["zip_code"] = "54321"
    df["updated_at"] = backdated
    frames["members"] = df
    return frames


SCENARIOS: dict[str, Scenario] = {
    "baseline": Scenario(
        "baseline", "data", "no batch emitted; re-verify the last committed load",
        build_tables=[], fn=_identity,
    ),
    "new_rows": Scenario(
        "new_rows", "data",
        "full new members: member + enrollment + 3mo billing + PCP assignment",
        build_tables=["members", "enrollment", "premium_billing", "pcp_assignment"],
        n_new_from="new_rows", fn=_identity,
    ),
    "changed_records": Scenario(
        "changed_records", "data",
        "legit updates to existing members (SCD2 contact) + enrollments (termination_date)",
        build_tables=["members", "enrollment"], n_changed_from="changed_rows",
        fn=_changed_records,
    ),
    "duplicate_records": Scenario(
        "duplicate_records", "data",
        "duplicate business keys within one load (default table: premium_billing)",
        build_tables=[], fn=_duplicate_records,
    ),
    "invalid_status_code": Scenario(
        "invalid_status_code", "data",
        "new enrollments with coverage_type='INVALID'",
        build_tables=["enrollment"], n_new_from="new_rows", fn=_invalid_status_code,
    ),
    "late_arriving_record": Scenario(
        "late_arriving_record", "data",
        "existing member's address changes; updated_at backdated 30d (bitemporal)",
        build_tables=["members"], n_changed_from="changed_rows", fn=_late_arriving_record,
    ),
    "missing_file": Scenario(
        "missing_file", "operational",
        "point ingest at an absent data dir -> ingest_raw fails, retries, alerts",
        build_tables=[],
    ),
    "api_unavailable": Scenario(
        "api_unavailable", "operational",
        "with --source api: point at a dead host -> ingest_raw fails like missing_file",
        build_tables=[],
    ),
}


def get(name: str) -> Scenario:
    try:
        return SCENARIOS[name]
    except KeyError:
        raise ValueError(f"unknown scenario '{name}'; valid: {sorted(SCENARIOS)}")
