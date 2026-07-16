#!/usr/bin/env bash
# Upload the Spark code that submit_emr.sh runs from S3.
#
# EMR Serverless does not read your working tree -- it reads
# ${S3_BASE}/code/. Any change to pipeline.py or jsch_to_spark.py has no
# effect on an EMR run until it is pushed here. Run this after editing either,
# and before jobs/submit_emr.sh.
#
# The paths below must stay in step with PIPELINE_SCRIPT and JSCH_TO_SPARK in
# jobs/submit_emr.sh.
#
# Not handled here: deps/bson_deps.zip, which submit_emr.sh also passes to
# --py-files. That bundle is built once and only needs rebuilding if the pymongo
# version changes.
#
# Usage:
#   bash jobs/upload_code_to_s3.sh
#   bash jobs/upload_code_to_s3.sh --dry-run

set -euo pipefail

S3_BASE="s3://moschetti-data-lake/demoroot"
S3_CODE="${S3_BASE}/code"

FILES=(
    spark/pipeline.py
    spark/jsch_to_spark.py
)

DRY_RUN="${1:-}"

# ── run ──────────────────────────────────────────────────────────────────────
cd "$(dirname "$0")/.."

for f in "${FILES[@]}"; do
    [[ -f "$f" ]] || { echo "missing: $f" >&2; exit 1; }
done

for f in "${FILES[@]}"; do
    dest="${S3_CODE}/$(basename "$f")"
    if [[ "$DRY_RUN" == "--dry-run" ]]; then
        echo "(dry-run) $f  ->  $dest"
    else
        aws s3 cp "$f" "$dest"
    fi
done

[[ "$DRY_RUN" == "--dry-run" ]] && exit 0

echo
echo "Now in ${S3_CODE}:"
aws s3 ls "${S3_CODE}/"
