#!/bin/bash
set -euo pipefail

echo "==> Generating mock enrollment data..."
python generate_enrollment_data.py

echo ""
echo "==> Loading parquet files into Postgres..."
python scripts/load_to_postgres.py

echo ""
echo "==> Pipeline complete."
