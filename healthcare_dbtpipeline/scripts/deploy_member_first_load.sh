#!/usr/bin/env bash
#
# First-load deployment for the member pipeline (stg_members -> dim_member).
#
# Run this ONCE to stand the pipeline up from nothing:
#   - creates etl_control and seeds dim_member's bookmark
#   - rebuilds stg_members as the new watermark-aware view
#   - does dim_member's initial bulk load
#
# Order matters and is not safe to change:
#   1. etl_control must exist before stg_members' view can reference it
#   2. stg_members must exist as the new view before dim_member can select from it
#   3. dim_member's first run must be --full-refresh (switching materialization
#      from view to incremental, plus its schema changed: src_loaded_at ->
#      src_load_id, added dbt_updated_at)
#
# Re-running this script later is safe for step 1 (idempotent) but NOT for
# steps 2-3 as written -- --full-refresh wipes and rebuilds those models from
# scratch. This script is for the ONE-TIME first load only.

set -euo pipefail

cd "$(dirname "$0")/../healthcare_dbt"

echo "== 1/3: init etl_control =="
dbt run-operation init_etl_control

echo "== 2/3: build stg_members (view) =="
dbt run --select stg_members --full-refresh

echo "== 3/3: dim_member first load =="
dbt run --select dim_member --full-refresh

echo "== done =="
