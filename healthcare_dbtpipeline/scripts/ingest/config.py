"""
Single source of truth for names, keys, paths, and the watermark model map.

Nothing here talks to the warehouse or dlt -- it is pure constants + small
helpers so every other module agrees on the 7 tables, their business keys, and
which dbt model owns each table's etl_control bookmark.
"""

from __future__ import annotations

import os
from pathlib import Path

# repo root = .../healthcare_dbtpipeline  (this file is scripts/ingest/config.py)
REPO_ROOT = Path(__file__).resolve().parents[2]

# --- warehouse identifiers -------------------------------------------------
# All lower case: Postgres folds unquoted identifiers down, and quoting an
# upper-case name everywhere would be pure friction. Postgres also has no
# cross-database references, so HEALTHCARE_DB names the connection's database
# and is NOT used as a prefix in SQL -- qualify with the schema only.
HEALTHCARE_DB = "healthcare"
RAW_SCHEMA = "raw"
# dbt marts + etl_control live here (profiles.yml: profile healthcare_dbt -> schema).
DBT_SCHEMA = os.environ.get("HEALTHCARE_DBT_SCHEMA", "dbt_ssitoula")

# --- the 7 source tables, in load order ---------------------------------
TABLES: list[str] = [
    "members",
    "groups",
    "plans",
    "enrollment",
    "premium_billing",
    "pcp_reference",
    "pcp_assignment",
]

# resource/table name -> raw table name. Identity on Postgres, where dlt
# normalises to lower case; it upper-cased on Snowflake, which is why this
# indirection exists at all.
RAW_TABLE: dict[str, str] = {t: t for t in TABLES}

# natural / business key per table (the dedupe + merge key downstream)
BUSINESS_KEY: dict[str, str] = {
    "members": "member_id",
    "groups": "group_id",
    "plans": "plan_id",
    "enrollment": "enrollment_id",
    "premium_billing": "billing_id",
    "pcp_reference": "pcp_id",
    "pcp_assignment": "assignment_id",
}

# which dbt model owns the etl_control.last_load_id bookmark that the staging
# view for this table filters against (see any models/staging/stg_*.sql).
CONSUMER: dict[str, str] = {
    "members": "dim_member",
    "groups": "dim_group",
    "plans": "dim_plan",
    "pcp_reference": "dim_provider",
    "enrollment": "fact_enrollment",
    "premium_billing": "fact_billing",
    "pcp_assignment": "fact_pcp_assignment",
}

# every model that owns a bookmark (init_etl_control seeds exactly these 7)
MODELS: list[str] = sorted(set(CONSUMER.values()))

# where to look after a batch: (dbt model in DBT_SCHEMA, key column) per source
# table -- used to log a ready-to-paste "SELECT ... WHERE key IN (...)".
INSPECT_TARGET: dict[str, tuple[str, str]] = {
    "members": ("dim_member", "member_id"),
    "groups": ("dim_group", "group_id"),
    "plans": ("dim_plan", "plan_id"),
    "pcp_reference": ("dim_provider", "pcp_id"),
    "enrollment": ("fact_enrollment", "enrollment_id"),
    "premium_billing": ("fact_billing", "billing_id"),
    "pcp_assignment": ("fact_pcp_assignment", "assignment_id"),
}

# SCD2-tracked columns on dim_member (models/marts/core/dim_member.sql) --
# the late_arriving_record scenario mutates one of these to force a new version.
SCD2_COLS_MEMBERS: list[str] = [
    "ssn", "first_name", "last_name", "middle_name",
    "address_line1", "address_line2", "city", "state", "zip_code",
    "phone", "email",
]


def default_data_dir() -> Path:
    """Base parquet location: the Month 1 generator's output."""
    return REPO_ROOT.parent / "healthcare_sqlpipeline" / "data" / "enrollment"


def resolve_data_dir(cli_value: str | None) -> Path:
    """--data-dir  >  env HEALTHCARE_DATA_DIR  >  default."""
    if cli_value:
        return Path(cli_value).expanduser().resolve()
    env = os.environ.get("HEALTHCARE_DATA_DIR")
    if env:
        return Path(env).expanduser().resolve()
    return default_data_dir()


def work_dir() -> Path:
    """Scratch for delta-batch parquet + per-load manifests. Created on use."""
    p = Path(os.environ.get("INGEST_WORK_DIR", str(REPO_ROOT / ".ingest_work")))
    return p.expanduser().resolve()


def parse_tables(value: str) -> list[str]:
    """'all' -> every table; else a csv subset, validated, in canonical order."""
    if not value or value.strip().lower() == "all":
        return list(TABLES)
    wanted = {t.strip() for t in value.split(",") if t.strip()}
    unknown = wanted - set(TABLES)
    if unknown:
        raise ValueError(f"unknown table(s): {sorted(unknown)}; valid: {TABLES}")
    return [t for t in TABLES if t in wanted]
