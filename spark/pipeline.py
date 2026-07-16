"""
mdbspark demo pipeline.

Reads monthly BSON dumps (local or S3) via Spark's binaryFiles, decodes them
with Python's bson library, and runs two aggregation pipelines that mirror
the MongoDB equivalents in queries/agg1_category_summary.js and
queries/agg2_highspend_no_electronics.js.

No Spark-MongoDB connector is needed; the bson library (bundled with pymongo)
does the decoding on each worker. The same spark-submit command works locally
and on EMR — only the URI scheme in --data and --schema changes.

Usage (local):
    spark-submit spark/pipeline.py \\
        --data   /tmp/sparktest1/data-*.bson \\
        --schema /tmp/sparktest1/data-202401.bson.jsch \\
        --start  2024-01-01 \\
        --end    2024-04-01

Usage (EMR / S3):
    spark-submit spark/pipeline.py \\
        --data   s3://moschetti-data-lake/demoroot/ecomm/data-*.bson \\
        --schema s3://moschetti-data-lake/demoroot/ecomm/data-202401.bson.jsch \\
        --start  2024-01-01 \\
        --end    2024-04-01
"""

import argparse
import decimal
import json
import sys
from datetime import datetime

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from jsch_to_spark import to_spark


def decode_bson(path_content_pair):
    """
    Decode one BSON file's raw bytes into a list of type-converted dicts.
    Runs on Spark workers; imports are intentionally inside the function.

    Here are the required conversions of BSON types not known natively
    to pyspark:
        BSON → Python type conversions:
        ObjectId   → str
        Decimal128 → decimal.Decimal  (maps to Spark DecimalType)

    In particular, 'datetime' already has a conversion pathway.

    BSON datetimes are UTC instants. We decode them tz-aware (tzinfo=UTC) so
    PySpark serializes via the UTC path (calendar.timegm) rather than treating
    a naive datetime as worker-local wall-clock (time.mktime) — the latter
    would silently shift instants by the worker's OS timezone offset.
    """
    import bson
    from bson import Decimal128, ObjectId
    from bson.codec_options import CodecOptions
    from datetime import timezone

    _, content = path_content_pair  # path unused; content is raw bytes
    opts = CodecOptions(tz_aware=True, tzinfo=timezone.utc)

    def convert(value):
        if isinstance(value, ObjectId):   return str(value)
        if isinstance(value, Decimal128): return decimal.Decimal(str(value))
        if isinstance(value, list):       return [convert(v) for v in value]
        if isinstance(value, dict):       return {k: convert(v) for k, v in value.items()}
        return value

    return [convert(doc) for doc in bson.decode_all(content, opts)]


def parse_date(s):
    try:
        datetime.strptime(s, "%Y-%m-%d")
        return s
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {s!r}")


def parse_args(argv):
    p = argparse.ArgumentParser(description="mdbspark demo pipeline")
    p.add_argument("--data",   required=True, help="BSON glob (local path or s3://)")
    p.add_argument("--schema", required=True, help=".bson.jsch path (local or s3://)")
    p.add_argument("--start",  required=True, type=parse_date, help="Start date YYYY-MM-DD (inclusive)")
    p.add_argument("--end",    required=True, type=parse_date, help="End date   YYYY-MM-DD (exclusive)")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv or sys.argv[1:])

    # UTC session TZ so the --start/--end string literals in the date filter
    # are parsed as UTC, matching the tz-aware (UTC) datetimes from decode_bson
    # and MongoDB's ISODate semantics. Without this, boundary orders near
    # midnight can land on different sides on a non-UTC cluster.
    spark = (SparkSession.builder
             .appName("mdbspark")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # ── Schema ────────────────────────────────────────────────────────────────
    # wholeTextFiles works for both local paths and s3:// URIs.
    schema_json  = spark.sparkContext.wholeTextFiles(args.schema).values().first()
    struct_type  = to_spark(json.loads(schema_json))

    # ── Data ──────────────────────────────────────────────────────────────────
    # binaryFiles also works for both local and s3://.
    # Each worker decodes its own BSON file; no Java connector required.
    rows_rdd = spark.sparkContext.binaryFiles(args.data).flatMap(decode_bson)
    df = spark.createDataFrame(rows_rdd, schema=struct_type)

    # Date filter shared by both pipelines
    # MongoDB: { $match: { order_date: { $gte: ISODate(...), $lt: ISODate(...) } } }
    df_window = df.filter(
        (F.col("order_date") >= args.start) &
        (F.col("order_date") <  args.end)
    )

    # ── Pipeline 1: category summary ──────────────────────────────────────────
    # MongoDB                            Spark
    # $unwind: "$line_items"          →  F.explode("line_items")
    # $group _id: category            →  .groupBy("item.category")
    #   item_count: {$sum: quantity}  →  F.sum("item.quantity")
    #   avg_unit_price: {$avg: ...}   →  F.avg("item.unit_price")
    # $sort: { item_count: -1 }       →  .orderBy(F.desc("item_count"))

    print(f"\n── Pipeline 1: item count and avg unit price by category"
          f"  [{args.start}, {args.end}) ──")
    df_window \
        .select(F.explode("line_items").alias("item")) \
        .groupBy(F.col("item.category")) \
        .agg(
            F.sum("item.quantity").alias("item_count"),
            F.avg("item.unit_price").alias("avg_unit_price"),
        ) \
        .orderBy(F.col("item_count").desc()) \
        .show(truncate=False)

    # ── Pipeline 2: high-spend orders, no electronics ─────────────────────────
    # MongoDB                                       Spark
    # $match: {total_amount: {$gt: 1000}}        →  .filter(total_amount > 1000)
    # $match: {"line_items.category":{$ne:...}}  →  .filter(~array_contains(...))
    # $limit: 100                                →  .limit(100)
    #
    # Both MongoDB's {$ne} on an array field and Spark's ~array_contains()
    # express "no element in this array equals X" — same semantics, different syntax.

    print(f"\n── Pipeline 2: high-spend orders with no electronics"
          f"  [{args.start}, {args.end}) ──")
    df_window \
        .filter(F.col("total_amount") > 1000) \
        .filter(~F.array_contains(F.col("line_items.category"), "electronics")) \
        .limit(100) \
        .show(truncate=False)

    # ── Pipeline 3: revenue by shipping state ─────────────────────────────────
    # MongoDB                                  Spark
    # $group _id: "$shipping_address.state" →  .groupBy("shipping_address.state")
    #   revenue: {$sum: "$total_amount"}    →  F.sum("total_amount")
    #   order_count: {$sum: 1}              →  F.count("*")
    # $sort: { revenue: -1 }                →  .orderBy(F.desc("revenue"))
    #
    # This one is the arithmetic claim. total_amount is Decimal128 at cent scale,
    # which the sidecar reports as x-scale 2; Spark's sum over DecimalType(p,2)
    # yields DecimalType(p+10, 2) -- scale preserved, ten digits of headroom
    # added -- and MongoDB's $sum over Decimal128 keeps exponent -2 per IEEE
    # 754-2008. Both are exact cents, and both print the same digits.
    #
    # No explode here, unlike Pipeline 1: total_amount is order-level, so summing
    # it after exploding line_items would multiply each order's total by its
    # line-item count.

    print(f"\n── Pipeline 3: revenue and order count by shipping state"
          f"  [{args.start}, {args.end}) ──")
    df_window \
        .groupBy(F.col("shipping_address.state")) \
        .agg(
            F.sum("total_amount").alias("revenue"),
            F.count("*").alias("order_count"),
        ) \
        .orderBy(F.col("revenue").desc()) \
        .show(truncate=False)


if __name__ == "__main__":
    main()
