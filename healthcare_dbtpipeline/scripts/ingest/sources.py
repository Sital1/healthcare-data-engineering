"""
dlt sources.

`healthcare_raw` is the NaT-safe replacement for the old source. The old code
did `pd.read_parquet(...).to_dict("records")`, which handed dlt `pd.NaT`
objects; dlt stringified them to "NaT" and locked mostly-null date columns as
TEXT / spawned `*__v_text` variant columns (staging then compensated with
TRY_TO_DATE(NULLIF(col,'NaT'))). Reading the parquet as an Arrow table and
handing that straight to dlt preserves `timestamp[ms]` / `date32` / real NULLs,
so RAW lands correctly typed and the staging workarounds can be removed.

`healthcare_api_source` (Phase B) reads the same delta batch over HTTP from the
local api-mock instead of from parquet on disk.
"""

from __future__ import annotations

from pathlib import Path

import dlt
import pyarrow as pa
import pyarrow.parquet as pq

from . import config


def _normalize(table: pa.Table) -> pa.Table:
    """large_string/large_binary -> string/binary (cleaner Snowflake VARCHAR mapping)."""
    fields = []
    for f in table.schema:
        if f.type == pa.large_string():
            fields.append(f.with_type(pa.string()))
        elif f.type == pa.large_binary():
            fields.append(f.with_type(pa.binary()))
        else:
            fields.append(f)
    return table.cast(pa.schema(fields))


@dlt.source(name="healthcare_raw")
def healthcare_raw(
    data_dir: str | Path,
    tables: list[str],
    write_disposition: str = "append",
    use_primary_key: bool = False,
):
    data_dir = Path(data_dir)
    for t in tables:
        path = data_dir / f"{t}.parquet"
        arrow = _normalize(pq.read_table(path))  # raises FileNotFoundError -> missing_file scenario
        yield dlt.resource(
            arrow,
            name=t,
            write_disposition=write_disposition,
            primary_key=config.BUSINESS_KEY[t] if use_primary_key else None,
        )


@dlt.source(name="healthcare_raw")
def healthcare_api_source(base_url: str, tables: list[str], since: str | None = None):
    """
    Phase B: page the delta batch from the api-mock service.
    GET {base_url}/api/<table>?since=<iso>&cursor=<n>&limit=<n>
        -> {"data": [...], "next_cursor": n | null}
    """
    import requests  # dep of the ingest venv; imported lazily so parquet path has no need of it

    def _rows(table: str):
        cursor, limit = 0, 500
        while True:
            params = {"cursor": cursor, "limit": limit}
            if since:
                params["since"] = since
            resp = requests.get(f"{base_url}/api/{table}", params=params, timeout=30)
            resp.raise_for_status()
            body = resp.json()
            yield from body.get("data", [])
            cursor = body.get("next_cursor")
            if cursor is None:
                break

    for t in tables:
        yield dlt.resource(
            _rows(t), name=t, write_disposition="append",
            primary_key=config.BUSINESS_KEY[t],
        )
