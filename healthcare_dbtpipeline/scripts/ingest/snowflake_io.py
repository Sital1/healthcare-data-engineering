"""
Thin Snowflake access for the validate / watermark helpers.

dbt owns all transformation writes; this module only READS (_dlt_loads, RAW
counts, etl_control) and does the ONE non-dbt write the design allows -- the
etl_control.last_load_id rewind for backfill practice (see watermark.py).

Credentials: env first, then .dlt/secrets.toml (the same file dlt itself uses).
Key-pair auth only -- no password path.
"""

from __future__ import annotations

import os
import tomllib
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import snowflake.connector

from . import config


def _secrets_path() -> Path | None:
    for cand in (
        os.environ.get("DLT_SECRETS_TOML"),
        Path.cwd() / ".dlt" / "secrets.toml",
        config.REPO_ROOT / ".dlt" / "secrets.toml",
    ):
        if cand and Path(cand).is_file():
            return Path(cand)
    return None


def _creds() -> dict[str, str]:
    """Merge env overrides over .dlt/secrets.toml [destination.snowflake.credentials]."""
    creds: dict[str, str] = {}
    path = _secrets_path()
    if path:
        data = tomllib.loads(path.read_text())
        creds = dict(
            data.get("destination", {}).get("snowflake", {}).get("credentials", {})
        )

    account = os.environ.get("SNOWFLAKE_ACCOUNT") or creds.get("host")
    user = os.environ.get("SNOWFLAKE_USER") or creds.get("username")
    role = os.environ.get("SNOWFLAKE_ROLE") or creds.get("role")
    warehouse = os.environ.get("SNOWFLAKE_WAREHOUSE") or creds.get("warehouse")
    database = os.environ.get("SNOWFLAKE_DATABASE") or creds.get("database") or config.HEALTHCARE_DB
    key_file = (
        os.environ.get("SNOWFLAKE_PRIVATE_KEY_FILE")
        or os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")
        or creds.get("private_key_path")
    )

    missing = [n for n, v in
               {"account": account, "user": user, "private_key_file": key_file}.items() if not v]
    if missing:
        raise RuntimeError(
            f"Snowflake credentials incomplete (missing {missing}). "
            f"Set env SNOWFLAKE_* or provide .dlt/secrets.toml (looked at: {path})."
        )
    return {
        "account": account, "user": user, "role": role, "warehouse": warehouse,
        "database": database, "schema": config.DBT_SCHEMA, "private_key_file": key_file,
    }


# All pipeline timestamps are stored as an absolute instant (TIMESTAMP_TZ);
# this makes the ingest package's own output render in Central time. Override
# with env SNOWFLAKE_TIMEZONE.
SESSION_TZ = os.environ.get("SNOWFLAKE_TIMEZONE", "America/Chicago")


@contextmanager
def connect() -> Iterator[snowflake.connector.SnowflakeConnection]:
    conn = snowflake.connector.connect(
        session_parameters={"TIMEZONE": SESSION_TZ},
        **{k: v for k, v in _creds().items() if v},
    )
    try:
        yield conn
    finally:
        conn.close()


def query(sql: str, **binds: Any) -> list[dict[str, Any]]:
    """SELECT -> list of dict rows. Bind with %(name)s placeholders."""
    with connect() as conn:
        cur = conn.cursor()
        try:
            cur.execute(sql, binds or None)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            cur.close()


def execute(sql: str, **binds: Any) -> int:
    """DML -> affected rowcount."""
    with connect() as conn:
        cur = conn.cursor()
        try:
            cur.execute(sql, binds or None)
            return cur.rowcount or 0
        finally:
            cur.close()
