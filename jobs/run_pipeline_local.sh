#!/usr/bin/env bash
# Run the mdbspark pipeline against local BSON files.
# Edit DATA_GLOB, SCHEMA, START, END to match the months you have staged.
#
# Usage:
#   bash jobs/run_pipeline_local.sh

set -euo pipefail

DATA_GLOB="/tmp/sparktest1/data-*.bson"
SCHEMA="/tmp/sparktest1/data-202401.bson.jsch"
START="2024-01-01"
END="2024-07-01"

export SPARK_HOME=/opt/homebrew/opt/apache-spark/libexec

# ── run ──────────────────────────────────────────────────────────────────────
cd "$(dirname "$0")/.."
source mdbspark_env/bin/activate

spark-submit \
    --master local[*] \
    --py-files spark/jsch_to_spark.py \
    spark/pipeline.py \
    --data   "$DATA_GLOB" \
    --schema "$SCHEMA"    \
    --start  "$START"     \
    --end    "$END"
