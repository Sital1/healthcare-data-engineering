"""
Loads healthcare parquet files into Snowflake HEALTHCARE.RAW schema using dlt.

Usage:
    python scripts/load_to_snowflake.py

    # Simulate late-arriving data (append mode):
    python scripts/load_to_snowflake.py --late-arriving

Run from healthcare_dbtpipeline/ with venv active.
"""

import argparse
from pathlib import Path

import dlt
import pandas as pd

DATA_DIR = Path("../healthcare_sqlpipeline/data/enrollment")

TABLES = [
    "members",
    "groups",
    "plans",
    "enrollment",
    "premium_billing",
    "pcp_reference",
    "pcp_assignment",
]


@dlt.source
def healthcare_raw(write_disposition: str = "replace"):
    for table_name in TABLES:
        path = DATA_DIR / f"{table_name}.parquet"
        df = pd.read_parquet(path)
        records = df.to_dict(orient="records")
        yield dlt.resource(
            records,
            name=table_name,
            write_disposition=write_disposition,
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--late-arriving",
        action="store_true",
        help="Use append mode to simulate late-arriving records",
    )
    args = parser.parse_args()

    disposition = "append" if args.late_arriving else "replace"

    pipeline = dlt.pipeline(
        pipeline_name="healthcare_raw_load",
        destination="snowflake",
        dataset_name="RAW",
    )

    print(f"Loading tables into HEALTHCARE.RAW (mode={disposition})...")
    load_info = pipeline.run(healthcare_raw(write_disposition=disposition))
    print(load_info)


if __name__ == "__main__":
    main()
