"""
healthcare ingest package.

Modular replacement for the old single-shot scripts/load_to_postgres.py.
Loads parquet (or an API mock) into the warehouse's raw schema via dlt, builds
small delta batches, injects named DQ failure scenarios, validates a load, and
rewinds the etl_control watermark for backfill practice.

Entry point: `python -m ingest <subcommand>` (see __main__.py).
"""

__version__ = "0.1.0"
