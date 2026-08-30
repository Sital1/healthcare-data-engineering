"""
Delta-batch builder.

The Month 1 generator has no incremental mode -- it regenerates all 7 parquet
files from scratch. For Phase 5 scenarios and backfill practice we need small
batches of NEW rows and/or CHANGED versions of existing rows, written as parquet
with the SAME Arrow schema as the base files (so RAW stays correctly typed).

  build_batch()  -> dict[table -> DataFrame]   (in memory; scenarios transform this)
  write_batch()  -> writes each frame to out_dir/<table>.parquet at base schema
"""

from __future__ import annotations

import random
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# business keys well above anything the generator emits (max real MBR ~0005050,
# ENR ~000008680) so fabricated rows never collide with base data.
_NEW_MEMBER_BASE = 9_900_000
_NEW_ENROLL_BASE = 9_900_000


def load_base(base_dir: str | Path, tables: list[str]) -> dict[str, pd.DataFrame]:
    base_dir = Path(base_dir)
    return {t: pd.read_parquet(base_dir / f"{t}.parquet") for t in tables}


def _ts(d: date) -> pd.Timestamp:
    return pd.Timestamp(d)


def _pick_plan_group(base: dict[str, pd.DataFrame], run_date: date) -> tuple[str, str]:
    """A plan_id / group_id whose validity window covers run_date, so the
    point-in-time joins in fact_enrollment resolve."""
    rd = _ts(run_date)

    def covering(df: pd.DataFrame, key: str) -> str:
        eff = pd.to_datetime(df["effective_date"], errors="coerce")
        term = pd.to_datetime(df["termination_date"], errors="coerce")
        ok = df[(eff <= rd) & (term.isna() | (term >= rd))]
        return str((ok if not ok.empty else df).iloc[0][key])

    return covering(base["plans"], "plan_id"), covering(base["groups"], "group_id")


def _new_members(base: dict[str, pd.DataFrame], n: int, run_date: date,
                 rng: random.Random) -> pd.DataFrame:
    group_ids = base["groups"]["group_id"].tolist()
    rows = []
    for i in range(1, n + 1):
        mid = f"MBR{_NEW_MEMBER_BASE + i:07d}"
        rows.append({
            "member_id": mid,
            "subscriber_id": f"SUB{7000000 + i}",
            "ssn": f"{500 + i % 400:03d}-{10 + i % 80:02d}-{1000 + i:04d}",
            "first_name": "Delta",
            "middle_name": None,
            "last_name": f"Batch{i:04d}",
            "date_of_birth": _ts(date(1985, 6, 15)),
            "gender": "U",
            "race_ethnicity": "Unknown",
            "preferred_language": "English",
            "address_line1": f"{100 + i} Test St",
            "address_line2": None,
            "city": "Springfield",
            "state": "IL",
            "zip_code": f"{60000 + i % 1000:05d}",
            "phone": f"555-{200 + i % 700:03d}-{1000 + i:04d}",
            "email": f"delta.batch{i:04d}@example.com",
            "group_id": rng.choice(group_ids),
            "relationship_code": "18",
            "medicare_beneficiary_id": None,
            "medicaid_id": None,
            "created_at": _ts(run_date),
            "updated_at": _ts(run_date),
        })
    return pd.DataFrame(rows)


def _new_enrollment(base: dict[str, pd.DataFrame], n: int, run_date: date,
                    rng: random.Random, member_ids: list[str] | None = None) -> pd.DataFrame:
    if not member_ids:
        member_ids = base["enrollment"]["member_id"].drop_duplicates().sample(
            min(n, 200), random_state=rng.randint(0, 1 << 30)).tolist()
    plan_id, group_id = _pick_plan_group(base, run_date)
    rows = []
    for i in range(1, n + 1):
        rows.append({
            "enrollment_id": f"ENR{_NEW_ENROLL_BASE + i:09d}",
            "member_id": member_ids[(i - 1) % len(member_ids)],
            "plan_id": plan_id,
            "group_id": group_id,
            "coverage_type": "Commercial",
            "effective_date": _ts(run_date),
            "termination_date": pd.NaT,
            "transaction_date": _ts(run_date),
            "is_retro_enrollment": False,
            "is_cobra": False,
            "cobra_start_date": pd.NaT,
            "cobra_end_date": pd.NaT,
            "dual_eligible": False,
            "aging_out_term_date": pd.NaT,
            "subscriber_relationship": "18",
            "enrollment_source": "Portal",
            "segment_id": "SEG01",
            "created_at": _ts(run_date),
            "updated_at": _ts(run_date),
        })
    return pd.DataFrame(rows)


# per-scenario batch shape: (tables that get a batch, n_new, n_changed source)
def build_batch(
    base: dict[str, pd.DataFrame],
    tables: list[str],
    n_new: int,
    n_changed: int,
    run_date: date,
    rng: random.Random,
) -> dict[str, pd.DataFrame]:
    """Generic builder. `tables` = which tables get NEW/CHANGED rows.
    Scenarios that need something else (duplicate_records) ignore the result and
    build from `base` in their own fn."""
    out: dict[str, pd.DataFrame] = {}
    new_member_ids: list[str] = []

    if n_new and "members" in tables:
        m = _new_members(base, n_new, run_date, rng)
        new_member_ids = m["member_id"].tolist()
        out["members"] = m

    if n_new and "enrollment" in tables:
        out["enrollment"] = _new_enrollment(
            base, n_new, run_date, rng,
            member_ids=new_member_ids or None,
        )

    if n_changed:
        for t in tables:
            sample = base[t].sample(min(n_changed, len(base[t])),
                                    random_state=rng.randint(0, 1 << 30)).copy()
            out[t] = pd.concat([out[t], sample], ignore_index=True) if t in out else sample

    return out


def write_batch(frames: dict[str, pd.DataFrame], base_dir: str | Path,
                out_dir: str | Path) -> list[str]:
    base_dir, out_dir = Path(base_dir), Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for t, df in frames.items():
        schema = pq.read_schema(base_dir / f"{t}.parquet")
        tbl = pa.Table.from_pandas(
            df[[f.name for f in schema]], schema=schema, preserve_index=False,
        )
        pq.write_table(tbl, out_dir / f"{t}.parquet")
        written.append(t)
    return written


def parse_run_date(value: str | None) -> date:
    if not value:
        return date.today()
    return datetime.strptime(value, "%Y-%m-%d").date()
