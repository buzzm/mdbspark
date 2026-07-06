#!/usr/bin/env bash
# Upload .bson and .bson.jsch files from a local directory to S3.
# Edit SRC_DIR and S3_DEST, then run from the project root.
#
# Usage:
#   bash jobs/upload_to_s3.sh
#   bash jobs/upload_to_s3.sh --dry-run

set -euo pipefail

SRC_DIR="/tmp/sparktest1"
S3_DEST="s3://moschetti-data-lake/demoroot/ecomm"

DRY_RUN="${1:-}"

# ── run ──────────────────────────────────────────────────────────────────────
cd "$(dirname "$0")/.."
source mdbspark_env/bin/activate

python utils/upload_to_s3.py \
    --src  "$SRC_DIR"  \
    --dest "$S3_DEST"  \
    $DRY_RUN
