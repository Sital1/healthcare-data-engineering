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
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from . import config

# business keys well above anything the generator emits so fabricated rows never
# collide with base data (max real: MBR ~0005050, ENR ~000008680, BIL ~0000750k,
# PCPA ~00005521). A persistent counter (new_rows.seq) is added on top so every
# `new_rows` run gets a brand-new block -- it feels like new members enrolling,
# not the same 20 rows re-sent.
_NEW_MEMBER_BASE = 9_900_000
_NEW_ENROLL_BASE = 9_900_000
_NEW_BILL_BASE = 9_900_000_000
_NEW_ASSIGN_BASE = 99_000_000

_FIRST = ["Ava", "Liam", "Noah", "Mia", "Ethan", "Zoe", "Kai", "Luna", "Owen",
          "Isla", "Ezra", "Nora", "Leo", "Ada", "Finn", "Ivy", "Cole", "Remi"]
_LAST = ["Reyes", "Park", "Nguyen", "Cole", "Okafor", "Bauer", "Sato", "Mbeki",
         "Ali", "Flores", "Haas", "Krause", "Diallo", "Yoon", "Rossi", "Novak"]
_STATE_CITY = [("IL", "Chicago"), ("TX", "Austin"), ("CA", "Fresno"),
               ("NY", "Albany"), ("FL", "Tampa"), ("OH", "Akron"),
               ("WA", "Tacoma"), ("GA", "Macon")]
_STREETS = ["Oak", "Elm", "Pine", "Cedar", "Maple", "Birch", "Ash", "Walnut"]


def _reserve_seq(n: int) -> int:
    """Hand out the next `n` synthetic ids and persist the high-water mark.
    Returns the offset BEFORE this block. Delete <work>/new_rows.seq to restart
    synthetic members from 1."""
    p = config.work_dir() / "new_rows.seq"
    p.parent.mkdir(parents=True, exist_ok=True)
    cur = int(p.read_text().strip()) if p.is_file() else 0
    p.write_text(str(cur + n))
    return cur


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
                 rng: random.Random, seq: int) -> pd.DataFrame:
    group_ids = base["groups"]["group_id"].tolist()
    rows = []
    for i in range(1, n + 1):
        num = _NEW_MEMBER_BASE + seq + i
        r = random.Random(num)                       # varied but reproducible per member
        st, city = r.choice(_STATE_CITY)
        fn, ln = r.choice(_FIRST), r.choice(_LAST)
        dob = date(r.randint(1950, 2005), r.randint(1, 12), r.randint(1, 28))
        rows.append({
            "member_id": f"MBR{num:07d}",
            "subscriber_id": f"SUB{num % 10_000_000:07d}",
            "ssn": f"{r.randint(500, 899):03d}-{r.randint(10, 99):02d}-{r.randint(1000, 9999):04d}",
            "first_name": fn,
            "middle_name": None,
            "last_name": ln,
            "date_of_birth": _ts(dob),
            "gender": r.choice(["M", "F", "U"]),
            "race_ethnicity": "Unknown",
            "preferred_language": "English",
            "address_line1": f"{r.randint(100, 9999)} {r.choice(_STREETS)} St",
            "address_line2": None,
            "city": city,
            "state": st,
            "zip_code": f"{r.randint(10000, 99999):05d}",
            "phone": f"{r.randint(200, 999)}-{r.randint(200, 999)}-{r.randint(1000, 9999)}",
            "email": f"{fn.lower()}.{ln.lower()}{num}@example.com",
            "group_id": r.choice(group_ids),
            "relationship_code": "18",
            "medicare_beneficiary_id": None,
            "medicaid_id": None,
            "created_at": _ts(run_date),
            "updated_at": _ts(run_date),
        })
    return pd.DataFrame(rows)


def _new_enrollment(base: dict[str, pd.DataFrame], n: int, run_date: date,
                    rng: random.Random, seq: int,
                    member_ids: list[str] | None = None) -> pd.DataFrame:
    if not member_ids:
        member_ids = base["enrollment"]["member_id"].drop_duplicates().sample(
            min(n, 200), random_state=rng.randint(0, 1 << 30)).tolist()
    plan_id, group_id = _pick_plan_group(base, run_date)
    rows = []
    for i in range(1, n + 1):
        rows.append({
            "enrollment_id": f"ENR{_NEW_ENROLL_BASE + seq + i:09d}",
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


def _new_billing(enr: pd.DataFrame, run_date: date, rng: random.Random,
                 seq: int, months: int = 3) -> pd.DataFrame:
    """`months` monthly rows per new enrollment, starting run_date's month.
    Contributions sum to premium (no contribution_mismatch flag)."""
    rows = []
    bid = _NEW_BILL_BASE + seq * 100
    for _, er in enr.iterrows():
        for k in range(months):
            total = (run_date.month - 1) + k
            y, mo = run_date.year + total // 12, total % 12 + 1
            start = date(y, mo, 1)
            bid += 1
            rows.append({
                "billing_id": f"BIL{bid:010d}",
                "enrollment_id": er["enrollment_id"],
                "member_id": er["member_id"],
                "billing_period_start": start,                 # date32 in base
                "billing_period_end": date(y, mo, 28),
                "premium_amount": 500.0,
                "employer_contribution": 400.0,
                "employee_contribution": 100.0,
                "payment_status": "Paid",
                "payment_date": _ts(start + timedelta(days=5)),
                "invoice_number": f"INV{7000000 + bid % 1000000}",
                "created_at": _ts(start),
            })
    return pd.DataFrame(rows)


def _new_pcp_assignment(base: dict[str, pd.DataFrame], enr: pd.DataFrame,
                        run_date: date, rng: random.Random, seq: int) -> pd.DataFrame:
    """One assignment per new enrollment, to a real pcp_id from the base."""
    pcp_ids = base["pcp_reference"]["pcp_id"].tolist()
    rows = []
    aid = _NEW_ASSIGN_BASE + seq
    for _, er in enr.iterrows():
        aid += 1
        rows.append({
            "assignment_id": f"PCPA{aid:08d}",
            "member_id": er["member_id"],
            "enrollment_id": er["enrollment_id"],
            "pcp_id": rng.choice(pcp_ids),
            "effective_date": _ts(run_date),
            "termination_date": pd.NaT,
            "assignment_source": "Auto-Assigned",
            "is_active": True,
            "created_at": _ts(run_date),
        })
    return pd.DataFrame(rows)


def build_batch(
    base: dict[str, pd.DataFrame],
    tables: list[str],
    n_new: int,
    n_changed: int,
    run_date: date,
    rng: random.Random,
    member_ids: list[str] | None = None,
) -> dict[str, pd.DataFrame]:
    """Generic builder. `tables` = which tables get NEW/CHANGED rows.
    Scenarios that need something else (duplicate_records) ignore the result and
    build from `base` in their own fn.

    CHANGED rows come from `base` in one of two ways:
      member_ids given -> exactly those members' rows (one members row each;
                          every enrollment etc. they have). n_changed is ignored.
                          Lets two scenarios hit the SAME members, e.g.
                          changed_records then late_arriving_record.
      otherwise        -> n_changed rows sampled per table, seeded by run date
                          (same run date + same n_changed = same rows).
    """
    out: dict[str, pd.DataFrame] = {}
    new_member_ids: list[str] = []

    # one fresh id block per run, shared by every table this run builds
    seq = _reserve_seq(n_new) if n_new and ({"members", "enrollment"} & set(tables)) else 0

    if n_new and "members" in tables:
        m = _new_members(base, n_new, run_date, rng, seq)
        new_member_ids = m["member_id"].tolist()
        out["members"] = m

    if n_new and "enrollment" in tables:
        out["enrollment"] = _new_enrollment(
            base, n_new, run_date, rng, seq,
            member_ids=new_member_ids or None,
        )

    # billing + PCP assignment chain off the NEW enrollments, so a `new_rows`
    # member gets the full graph a real member would. Only when enrollment was
    # actually built this run.
    if n_new and "premium_billing" in tables and "enrollment" in out:
        out["premium_billing"] = _new_billing(out["enrollment"], run_date, rng, seq)
    if n_new and "pcp_assignment" in tables and "enrollment" in out:
        out["pcp_assignment"] = _new_pcp_assignment(base, out["enrollment"], run_date, rng, seq)

    if member_ids:
        for t in tables:
            if "member_id" not in base[t].columns:
                raise ValueError(f"--member-ids cannot target table '{t}' (it has no member_id)")
            rows = base[t][base[t]["member_id"].isin(member_ids)]
            if t == "members":
                # base members has seeded exact duplicates; one row per member
                rows = rows.drop_duplicates("member_id", keep="last")
                missing = sorted(set(member_ids) - set(rows["member_id"]))
                if missing:
                    # base = the parquet files, so members created by new_rows
                    # (MBR99...) exist only in raw and cannot be targeted here
                    raise ValueError(f"member_ids not in the base member data: {missing}")
            rows = rows.copy()
            out[t] = pd.concat([out[t], rows], ignore_index=True) if t in out else rows
    elif n_changed:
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
