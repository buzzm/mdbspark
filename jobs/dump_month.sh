#!/usr/bin/env bash
# Dump one month of ecomm data from MongoDB to a local directory.
# Edit MONTH and OUT_DIR, then run from the project root.
#
# Output: $OUT_DIR/data-YYYYMM.bson
#         $OUT_DIR/data-YYYYMM.bson.jsch
#
# Usage:
#   bash jobs/dump_month.sh

set -euo pipefail

MONTH="2024-01"                             # YYYY-MM
OUT_DIR="/tmp/sparktest1"                   # local staging directory
MONGO_URI="mongodb://localhost:37017/?replicaSet=rs0"

# ── run ──────────────────────────────────────────────────────────────────────
cd "$(dirname "$0")/.."
source mdbspark_env/bin/activate

python utils/dump_month.py \
    --month   "$MONTH"     \
    --uri     "$MONGO_URI" \
    --out     "$OUT_DIR"
