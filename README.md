# mdbspark

A self-contained demo of data isomorphism between MongoDB and PySpark: extract
data as BSON, ship it to S3, and run effectively **unchanged** aggregation logic
against it in Spark. ETL minus the T.

The thesis: BSON preserves full type fidelity (ObjectId, Decimal128, datetime,
polymorphic embedded docs). The `.bson.jsch` sidecar (JSON Schema draft 2020-12)
drives Spark's StructType so no schema guessing is needed. Pipeline logic is
identical — only the URI scheme changes between local and EMR runs.


## One-time Setup

```bash
python3 -m venv mdbspark_env
source mdbspark_env/bin/activate
pip install pymongo
```

`SPARK_HOME` must be set (Homebrew install):

```bash
export SPARK_HOME=/opt/homebrew/opt/apache-spark/libexec
```

Add that line to `~/.profile` so it persists.

MongoDB tools (`mongoimport`, `mongodump`, `mongosh`) must be on `PATH`.

**EMR Serverless** — the application and IAM role are already created:
- Application ID: `00g70poltgs3fv0l` (region `us-west-2`)
- Role: `mdbspark-emr-serverless-role`

These are baked into `jobs/submit_emr.sh`. If you ever need to recreate them,
see the IAM and EMR Serverless consoles.


## How to Run

Assume MongoDB is at `mongodb://localhost:37017/?replicaSet=rs0`, database `d3`,
collection `ecomm`. All scripts are run from the project root.

### 1. Generate sample data

All months **must be generated in a single invocation** — splitting across
multiple runs resets the RNG and produces duplicate `_id` values.

```bash
python utils/gen_orders.py \
    --month 2024-01 --month 2024-02 --month 2024-03 \
    --month 2024-04 --month 2024-05 --month 2024-06 \
    --count 500 \
    --emitSchema ecomm.bson.jsch \
    --out orders-2024.ejson
```

`--emitSchema` writes the JSON Schema sidecar once (same schema for every month).

### 2. Import into MongoDB

```bash
mongoimport -d d3 -c ecomm --file orders-2024.ejson
```

### 3. Run queries against MongoDB

```bash
mongosh "mongodb://localhost:37017/?replicaSet=rs0" queries/agg1_category_summary.js
mongosh "mongodb://localhost:37017/?replicaSet=rs0" queries/agg2_highspend_no_electronics.js
```

Note the category item counts — Spark should match them exactly.

### 4. Dump one month to local staging

Edit `MONTH` inside `jobs/dump_month.sh`, then:

```bash
bash jobs/dump_month.sh
```

Repeat for each month. Output lands in `/tmp/sparktest1/` as
`data-YYYYMM.bson` + `data-YYYYMM.bson.jsch`.

### 5. Run Spark locally against local BSON

```bash
bash jobs/run_pipeline_local.sh
```

Numbers should match MongoDB exactly.

### 6. Upload BSON files to S3

```bash
bash jobs/upload_to_s3.sh
```

Uploads all `.bson` and `.bson.jsch` files from `/tmp/sparktest1/` to
`s3://moschetti-data-lake/demoroot/ecomm/`. Edit `SRC_DIR` or `S3_DEST`
inside the script if needed. Pass `--dry-run` to preview.

### 7. Run Spark locally against S3 data

```bash
bash jobs/run_pipeline_s3.sh
```

Same pipeline, same numbers — URI scheme is the only difference. This script
adds `--packages org.apache.hadoop:hadoop-aws:3.3.4` so local Spark can reach
S3 via the `s3a://` filesystem.

### 8. Run on EMR Serverless

```bash
bash jobs/submit_emr.sh
```

Add `--wait` to poll until completion and print the final state. Logs (including
pipeline output) land in `s3://moschetti-data-lake/demoroot/logs/`.

To retrieve the driver stdout after a run:

```bash
aws s3 cp "s3://moschetti-data-lake/demoroot/logs/applications/<APP_ID>/jobs/<JOB_RUN_ID>/SPARK_DRIVER/stdout.gz" - | gunzip
```
