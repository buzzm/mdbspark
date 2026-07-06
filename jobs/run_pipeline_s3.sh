#!/usr/bin/env bash
# Run the mdbspark pipeline against BSON files on S3 (EMR Serverless).
# Edit DATA_GLOB, SCHEMA, START, END to match the months you have uploaded.
#
# Usage:
#   bash jobs/run_pipeline_s3.sh

set -euo pipefail

DATA_GLOB="s3a://moschetti-data-lake/demoroot/ecomm/data-*.bson"
SCHEMA="s3a://moschetti-data-lake/demoroot/ecomm/data-202401.bson.jsch"
START="2024-01-01"
END="2024-07-01"

export SPARK_HOME=/opt/homebrew/opt/apache-spark/libexec

# ── run ──────────────────────────────────────────────────────────────────────
cd "$(dirname "$0")/.."
source mdbspark_env/bin/activate

spark-submit \
    --master local[*] \
    --packages org.apache.hadoop:hadoop-aws:3.3.4 \
    --conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain \
    --py-files spark/jsch_to_spark.py \
    spark/pipeline.py \
    --data   "$DATA_GLOB" \
    --schema "$SCHEMA"    \
    --start  "$START"     \
    --end    "$END"
