"""
Thin Postgres access for the validate / watermark helpers.

dbt owns all transformation writes; this module only READS (_dlt_loads, raw
counts, etl_control) and does the ONE non-dbt write the design allows -- the
etl_control.last_load_id rewind for backfill practice (see watermark.py).

Credentials, highest precedence last:
  1. .dlt/secrets.toml [destination.postgres.credentials]  (host default)
  2. DESTINATION__POSTGRES__CREDENTIALS, a libpq DSN       (set by compose)
  3. HEALTHCARE_PG_HOST / _PORT / _DB / _USER / _PASSWORD  (explicit override)

The layering is what lets one secrets.toml serve both places: on the host it
points at the published port (localhost:5433), and inside the Airflow
containers docker-compose.yaml overrides it with a DSN naming warehouse:5432.
Those are the same database.
"""

from __future__ import annotations

import os
import tomllib
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import unquote, urlparse

import psycopg2
import psycopg2.extras

from . import config

DEFAULTS = {
    "host": "localhost",
    "port": "5433",
    "dbname": config.HEALTHCARE_DB,
    "user": "healthcare",
    "password": "healthcare",
}


def _secrets_path() -> Path | None:
    for cand in (
        os.environ.get("DLT_SECRETS_TOML"),
        Path.cwd() / ".dlt" / "secrets.toml",
        config.REPO_ROOT / ".dlt" / "secrets.toml",
    ):
        if cand and Path(cand).is_file():
            return Path(cand)
    return None


def _from_secrets() -> dict[str, str]:
    path = _secrets_path()
    if not path:
        return {}
    data = tomllib.loads(path.read_text())
    creds = data.get("destination", {}).get("postgres", {}).get("credentials", {})
    # dlt spells the user "username"; libpq spells it "user".
    return {
        k: str(v)
        for k, v in {
            "host": creds.get("host"),
            "port": creds.get("port"),
            "dbname": creds.get("database"),
            "user": creds.get("username"),
            "password": creds.get("password"),
        }.items()
        if v is not None
    }


def _from_dsn() -> dict[str, str]:
    dsn = os.environ.get("DESTINATION__POSTGRES__CREDENTIALS")
    if not dsn:
        return {}
    u = urlparse(dsn)
    return {
        k: v
        for k, v in {
            "host": u.hostname,
            "port": str(u.port) if u.port else None,
            "dbname": u.path.lstrip("/") or None,
            "user": unquote(u.username) if u.username else None,
            "password": unquote(u.password) if u.password else None,
        }.items()
        if v is not None
    }


def _from_env() -> dict[str, str]:
    pairs = {
        "host": os.environ.get("HEALTHCARE_PG_HOST"),
        "port": os.environ.get("HEALTHCARE_PG_PORT"),
        "dbname": os.environ.get("HEALTHCARE_PG_DB"),
        "user": os.environ.get("HEALTHCARE_PG_USER"),
        "password": os.environ.get("HEALTHCARE_PG_PASSWORD"),
    }
    return {k: v for k, v in pairs.items() if v}


def _creds() -> dict[str, str]:
    creds = {**DEFAULTS, **_from_secrets(), **_from_dsn(), **_from_env()}
    missing = [k for k in ("host", "dbname", "user") if not creds.get(k)]
    if missing:
        raise RuntimeError(
            f"Postgres credentials incomplete (missing {missing}). "
            f"Set HEALTHCARE_PG_* / DESTINATION__POSTGRES__CREDENTIALS, or "
            f"provide .dlt/secrets.toml (looked at: {_secrets_path()})."
        )
    return creds


# The warehouse stores absolute instants (timestamptz) and the database
# default timezone is pinned in warehouse/init/01_schemas.sql. Setting it per
# session too means this module reports the same wall clock even against a
# database that was created without that init script. Override with env
# HEALTHCARE_PG_TIMEZONE.
SESSION_TZ = os.environ.get("HEALTHCARE_PG_TIMEZONE", "America/Chicago")


@contextmanager
def connect() -> Iterator["psycopg2.extensions.connection"]:
    conn = psycopg2.connect(
        options=f"-c timezone={SESSION_TZ}",
        **_creds(),
    )
    try:
        yield conn
    finally:
        conn.close()


def query(sql: str, **binds: Any) -> list[dict[str, Any]]:
    """SELECT -> list of dict rows. Bind with %(name)s placeholders.

    Keys are Postgres column names, so they come back LOWER case -- the
    Snowflake driver returned them upper case, which is why call sites read
    row["m"] rather than row["M"].
    """
    with connect() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, binds or None)
            return [dict(row) for row in cur.fetchall()]


def execute(sql: str, **binds: Any) -> int:
    """DML -> affected rowcount. Commits; psycopg2 opens a transaction."""
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, binds or None)
            rowcount = cur.rowcount or 0
        conn.commit()
        return rowcount
