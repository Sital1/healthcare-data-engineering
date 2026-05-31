"""
Reads every parquet file from data/enrollment/ and loads it into Postgres.
Meant to run after generate_enrollment_data.py inside the pipeline container.
"""

import os
import time
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

# --- connection config from docker-compose environment ---
DB_HOST     = os.environ["DB_HOST"]
DB_PORT     = os.environ.get("DB_PORT", "5432")
DB_NAME     = os.environ["DB_NAME"]
DB_USER     = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]

DSN = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

DATA_DIR = Path("data/enrollment")

def wait_for_db(engine, retries=10, delay=3):
    for attempt in range(1, retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            print(f"  connected on attempt {attempt}")
            return
        except Exception:
            print(f"  attempt {attempt}/{retries} failed, retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError("Postgres not reachable after all retries — aborting")


def coerce_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    for col in df.columns:
        if pd.api.types.is_bool_dtype(df[col]):
            df[col] = df[col].astype(object)
        elif df[col].dtype == object:
            if any(kw in col for kw in ("date", "created_at", "updated_at")):
                df[col] = pd.to_datetime(df[col], errors="ignore")
    return df


def load_table(engine, name: str):
    path = DATA_DIR / f"{name}.parquet"
    if not path.exists():
        print(f"  SKIP {name} — file not found")
        return

    df = pd.read_parquet(path)
    df = coerce_dtypes(df)

    with engine.begin() as conn:
        
        df.to_sql(
            name=name,
            con=conn,
            if_exists="replace",
            index=False,
            chunksize=5_000,
            method="multi",
            schema="raw"
        )

    print(f"  {name:<20} {len(df):>8,} rows")


# load order matters: referenced tables before referencing tables
TABLES = [
    "groups",
    "plans",
    "members",
    "enrollment",
    "premium_billing",
    "pcp_reference",
    "pcp_assignment",
]


def main():
    engine = create_engine(DSN, pool_pre_ping=True)

    print("Waiting for Postgres...")
    wait_for_db(engine)

    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw"))

    print("\nLoading tables:")
    for table in TABLES:
        load_table(engine, table)

    print("\nVerifying row counts:")
    with engine.connect() as conn:
        for table in TABLES:
            count = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
            print(f"  {table:<20} {count:>8,}")


if __name__ == "__main__":
    main()
