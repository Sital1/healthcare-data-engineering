"""
dlt pipeline runner.

run_load() is the single place that calls dlt. It also writes a per-load
manifest (expected row count per table) that validate.py checks against what
actually landed in the warehouse.

Load modes:
  replace  -- full drop+reload. Bootstrap / the one-time NaT migration only.
  append   -- every incremental delta batch. raw is deliberately append-only
              (the SCD2 dims and backfill replay both need old _dlt_load_id
              batches to stay in raw).
  merge    -- kept for experimentation; NOT compatible with this architecture
              (would delete prior batches). Requires --allow-merge.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import dlt
import pyarrow.parquet as pq

from . import config
from .sources import healthcare_raw

PIPELINE_NAME = "healthcare_raw_load"
# Lower case: dlt normalises the dataset name to lower case on Postgres
# anyway, and spelling it that way here keeps the schema dlt creates
# identical to the one warehouse/init/01_schemas.sql pre-creates. It used to
# read "RAW" and rely on Snowflake's upper-casing.
DATASET = "raw"


@dataclass
class LoadResult:
    load_id: str
    rows_by_table: dict[str, int] = field(default_factory=dict)
    manifest_path: str | None = None


def _expected_rows(data_dir: Path, tables: list[str]) -> dict[str, int]:
    return {t: pq.read_metadata(data_dir / f"{t}.parquet").num_rows for t in tables}


def run_load(
    data_dir: str | Path,
    tables: list[str],
    mode: str = "append",
    refresh: bool = False,
    manifest_extra: dict | None = None,
) -> LoadResult:
    data_dir = Path(data_dir)
    if mode == "merge":
        write_disposition, use_pk = "merge", True
    elif mode == "replace":
        write_disposition, use_pk = "replace", False
    else:
        write_disposition, use_pk = "append", False

    pipeline = dlt.pipeline(
        pipeline_name=PIPELINE_NAME,
        destination="postgres",
        dataset_name=DATASET,
    )

    source = healthcare_raw(
        data_dir=str(data_dir),
        tables=tables,
        write_disposition=write_disposition,
        use_primary_key=use_pk,
    )

    run_kwargs = {}
    if mode == "replace" and refresh:
        # drop the raw tables (and stale *__v_text variant columns) and recreate
        # from the Arrow schema -- used once for the NaT/type migration, and
        # again to bootstrap the empty Postgres warehouse.
        run_kwargs["refresh"] = "drop_resources"

    load_info = pipeline.run(source, **run_kwargs)
    load_id = load_info.loads_ids[0]

    result = LoadResult(load_id=load_id, rows_by_table=_expected_rows(data_dir, tables))

    manifest_dir = config.work_dir() / "loads"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = manifest_dir / f"{load_id}.json"
    manifest = {"load_id": load_id, "mode": mode, "tables": result.rows_by_table}
    if manifest_extra:
        manifest.update(manifest_extra)          # e.g. scenario name, per-table keys
    manifest_path.write_text(json.dumps(manifest, indent=2, default=str))
    result.manifest_path = str(manifest_path)
    return result
