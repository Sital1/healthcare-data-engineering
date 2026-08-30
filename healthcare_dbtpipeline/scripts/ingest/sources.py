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
import pyarrow.parquet as pq

from . import config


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
        # Read as Arrow for faithful types, then .to_pylist() so dlt gets Python
        # dicts with real None for nulls (never pandas NaT) AND routes through the
        # normal normalizer, which adds _dlt_load_id / _dlt_id. The pure Arrow-table
        # path skips those bookkeeping columns, and every stg_* view needs them.
        rows = pq.read_table(path).to_pylist()  # FileNotFoundError -> missing_file scenario
        yield dlt.resource(
            rows,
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
