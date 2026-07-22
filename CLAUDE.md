# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

`mdbspark` — demo of data isomorphism between MongoDB aggregation pipelines and
PySpark. The thesis: ETL can be reduced to EL. Data flows MongoDB → BSON dump →
S3 → PySpark on EMR Serverless with the same pipeline logic producing identical
results. Only the URI scheme changes between local and remote runs.

## Architecture

```
utils/gen_orders.py       synthetic e-commerce data generator (EJSON for mongoimport)
utils/dump_month.py       mongodump one month → local .bson + .bson.jsch sidecar
utils/upload_to_s3.py     upload .bson/.bson.jsch files to S3 (no MongoDB dependency)

spark/jsch_to_spark.py    JSON Schema (draft 2020-12) → PySpark StructType converter
spark/pipeline.py         main Spark job; reads BSON via binaryFiles(), runs two aggs

queries/agg1_category_summary.js       MongoDB equivalent of Spark pipeline 1
queries/agg2_highspend_no_electronics.js  MongoDB equivalent of Spark pipeline 2
queries/agg3_revenue_by_state.js       MongoDB equivalent of Spark pipeline 3
                                       (the exact-decimal-$sum comparison)

jobs/run_queries_mongo.sh runs the MongoDB side (agg1/2/3) via mongosh
jobs/dump_month.sh        wrapper: edit MONTH= inside, then bash jobs/dump_month.sh
jobs/upload_to_s3.sh      wrapper: uploads /tmp/sparktest1/ → S3
jobs/upload_code_to_s3.sh pushes pipeline.py + jsch_to_spark.py → S3 code/
                          (EMR runs code from S3; edits are inert until pushed)
jobs/run_pipeline_local.sh  spark-submit against local BSON in /tmp/sparktest1/
jobs/run_pipeline_s3.sh     spark-submit against s3a:// BSON (adds hadoop-aws package)
jobs/submit_emr.sh          EMR Serverless job submission + optional --wait polling
```

## Key Design Decisions

**BSON as archive format** — preserves polymorphism (clothing/electronics/food/books
all have different `details` shapes). Parquet would flatten discriminated unions to
a wide sparse struct.

**`.bson.jsch` sidecar** — JSON Schema draft 2020-12, generated once by
`gen_orders.py --emitSchema`. BSON-specific types use `"type":"string"` +
`"format"` annotations: `objectid`, `date-time`, `decimal128`, `binary`.
`jsch_to_spark.py` converts this to a Spark StructType; `required` array drives
`nullable=False`.

**Decimal128 scale is per-value, so it is observed, never assumed** — Decimal128
stores an exponent per value, so a field has only a *maximum* scale, knowable
only by looking at every value. `decimal128` fields carry `x-precision`/`x-scale`;
`jsch_to_spark.py` and `jsch_to_arrow.py` read them, falling back to (38,10) with
an INFO log when absent. `gen_orders.py` derives them from `PRODUCTS`. The
standalone tool that *observes* them from arbitrary BSON — accumulating during
its polymorphism traversal, failing when max_int+max_scale exceeds 38 (the digits
can come from different documents), and withholding them under any sampling mode
where a maximum is only a lower bound — now lives in the peer `bsonutils` repo
(`../bsonutils`: `bson2schema.py` plus its `gen_decimal_test.py` edge-case
harness). gen_orders data is uniformly scale 2 and cannot exercise that path.

**No Java connector** — BSON is read via `spark.sparkContext.binaryFiles()` +
Python `bson.decode_all()`. Works identically local and on EMR. No `--packages`
needed beyond `hadoop-aws` for S3 access.

**Location-agnostic pipeline** — `pipeline.py` takes `--data` and `--schema`
as URIs. Same code, same results whether paths are `/tmp/...` or `s3a://...`.

**gen_orders emits no `_id`** — MongoDB assigns a fresh `ObjectId` at import, so
the generator can be run (and re-imported) repeatedly without `_id` collisions.
The `_id` entry in `SCHEMA` is documentation-only and never written to output.
The only reason to prefer a single invocation is `--seed`: re-running with the
same seed restarts the RNG and reproduces byte-identical order content — product
type, quantity, price, and the day/time within the month (distinct `_id`s, but
duplicated data). The `year-month` is fixed by `--month`, not the RNG. No seed,
or a different seed, avoids the duplication.

## Runtime Environment

- Python venv: `mdbspark_env/` (activate before any spark-submit or util script)
- Spark: Homebrew, `SPARK_HOME=/opt/homebrew/opt/apache-spark/libexec` (set in `~/.profile`)
- Spark version: 3.5.1, Hadoop: 3.3.4, Java: 17
- MongoDB: `localhost:37017`, replicaSet=rs0, database `d3`, collection `ecomm`
- S3 bucket: `moschetti-data-lake`, prefix `demoroot/ecomm/`
- EMR Serverless app: `<EMR_APP_ID>` (us-west-2), release `emr-7.1.0`
- EMR execution role: `arn:aws:iam::<AWS_ACCOUNT_ID>:role/mdbspark-emr-serverless-role`
  (real values live in env vars — `EMR_APP_ID`, `AWS_ACCOUNT_ID` — read by `jobs/submit_emr.sh`)

## BSON Type Handling

| BSON type  | `decode_bson` conversion  | `jsch_to_spark` mapping         |
|------------|---------------------------|---------------------------------|
| ObjectId   | → `str`                   | `format:objectid` → StringType  |
| Decimal128 | → `decimal.Decimal`       | `format:decimal128` → DecimalType(`x-precision`,`x-scale`) |
| datetime   | pass-through              | `format:date-time` → TimestampType |
| Binary     | pass-through (bytes)      | `format:binary` → BinaryType    |
| bool/int/float/str | pass-through      | standard JSON Schema types      |

## anyOf Resolution in jsch_to_spark

- Tier 1: `[T, null]` → resolved type, `nullable=True` (silent)
- Tier 2: all numeric → widen to broadest (warns)
- Tier 3: incompatible types → `ValueError` (fail loudly)
