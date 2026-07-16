#!/usr/bin/env bash
# Run the MongoDB side of the demo: the aggregation pipelines that
# spark/pipeline.py mirrors. Pair with jobs/run_pipeline_local.sh and compare
# the outputs -- agg3's revenue figures should match Spark's digit for digit.
#
# The date ranges are hardcoded inside each .js; edit them there to match the
# START/END in jobs/run_pipeline_local.sh.
#
# Usage:
#   bash jobs/run_queries_mongo.sh          # all three
#   bash jobs/run_queries_mongo.sh agg3     # just the one

set -euo pipefail

MONGO_URI="mongodb://localhost:37017/?replicaSet=rs0"

cd "$(dirname "$0")/.."

if [[ $# -gt 0 ]]; then
    QUERIES=(queries/"$1"*.js)
else
    QUERIES=(queries/agg1_*.js queries/agg2_*.js queries/agg3_*.js)
fi

for q in "${QUERIES[@]}"; do
    echo
    echo "── $q ──────────────────────────────────────────────────────────"
    mongosh --quiet "$MONGO_URI" "$q"
done
