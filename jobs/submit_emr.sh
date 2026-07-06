#!/usr/bin/env bash
# Submit the mdbspark pipeline as an EMR Serverless job.
#
# Prerequisites:
#   - aws CLI configured with credentials that have emr-serverless:StartJobRun
#   - Application and role already created (see jobs/setup_emr.sh)
#   - Code and deps uploaded to S3 (aws s3 cp spark/pipeline.py ...)
#
# Usage:
#   bash jobs/submit_emr.sh
#   bash jobs/submit_emr.sh --wait   # poll until job completes

set -euo pipefail

APP_ID="00g70poltgs3fv0l"
ROLE_ARN="arn:aws:iam::851754695813:role/mdbspark-emr-serverless-role"
REGION="us-west-2"

S3_BASE="s3://moschetti-data-lake/demoroot"
PIPELINE_SCRIPT="${S3_BASE}/code/pipeline.py"
JSCH_TO_SPARK="${S3_BASE}/code/jsch_to_spark.py"
BSON_DEPS="${S3_BASE}/deps/bson_deps.zip"
LOG_URI="${S3_BASE}/logs/"

DATA_GLOB="${S3_BASE}/ecomm/data-*.bson"
SCHEMA="${S3_BASE}/ecomm/data-202401.bson.jsch"
START="2024-01-01"
END="2024-07-01"

WAIT="${1:-}"

# ── submit ────────────────────────────────────────────────────────────────────
JOB_RUN_ID=$(aws emr-serverless start-job-run \
    --application-id "$APP_ID" \
    --execution-role-arn "$ROLE_ARN" \
    --region "$REGION" \
    --name "mdbspark-pipeline" \
    --job-driver "{
        \"sparkSubmit\": {
            \"entryPoint\": \"${PIPELINE_SCRIPT}\",
            \"entryPointArguments\": [
                \"--data\",   \"${DATA_GLOB}\",
                \"--schema\", \"${SCHEMA}\",
                \"--start\",  \"${START}\",
                \"--end\",    \"${END}\"
            ],
            \"sparkSubmitParameters\": \"--py-files ${JSCH_TO_SPARK},${BSON_DEPS} --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem\"
        }
    }" \
    --configuration-overrides "{
        \"monitoringConfiguration\": {
            \"s3MonitoringConfiguration\": {
                \"logUri\": \"${LOG_URI}\"
            }
        }
    }" \
    --query 'jobRunId' --output text)

echo "Submitted job: $JOB_RUN_ID"
echo "Console: https://console.aws.amazon.com/emr/home?region=${REGION}#/serverless/applications/${APP_ID}/jobruns/${JOB_RUN_ID}"

# ── optional wait ─────────────────────────────────────────────────────────────
if [[ "$WAIT" == "--wait" ]]; then
    echo "Waiting for job to complete..."
    while true; do
        STATE=$(aws emr-serverless get-job-run \
            --application-id "$APP_ID" \
            --job-run-id "$JOB_RUN_ID" \
            --region "$REGION" \
            --query 'jobRun.state' --output text)
        echo "  $(date '+%H:%M:%S')  $STATE"
        case "$STATE" in
            SUCCESS)   echo "Job succeeded."; break ;;
            FAILED|CANCELLED) echo "Job ended: $STATE"; exit 1 ;;
        esac
        sleep 15
    done
fi
