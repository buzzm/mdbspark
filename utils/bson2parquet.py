"""
Convert BSON files to Parquet using a .bson.jsch schema sidecar.

Pure Python — no Spark, no JVM. Uses bson (pymongo) and pyarrow.

The polymorphic 'details' field (or any type:object field with no required
array) becomes a wide sparse struct: all subfields unioned into one Arrow
struct type, NULL for fields that don't apply to a given document.

Type conflicts across documents are resolved in the .bson.jsch schema via
anyOf widening (see jsch_to_arrow.py).

Usage:
    python utils/bson2parquet.py \\
        --src    /tmp/sparktest1/data-202401.bson \\
        --schema /tmp/sparktest1/data-202401.bson.jsch \\
        --dest   /tmp/parquettest/data-202401.parquet

    # glob for multiple months
    python utils/bson2parquet.py \\
        --src    "/tmp/sparktest1/data-*.bson" \\
        --schema /tmp/sparktest1/data-202401.bson.jsch \\
        --dest   /tmp/parquettest/ecomm.parquet
"""

import argparse
import datetime
import decimal
import glob
import json
import sys

import bson
from bson import Decimal128, ObjectId
import pyarrow as pa
import pyarrow.parquet as pq

from jsch_to_arrow import to_arrow


def convert_value(value):
    """Recursively convert BSON types to Arrow-compatible Python types."""
    if isinstance(value, ObjectId):        return str(value)
    if isinstance(value, Decimal128):      return decimal.Decimal(str(value))
    if isinstance(value, datetime.datetime): return value
    if isinstance(value, list):            return [convert_value(v) for v in value]
    if isinstance(value, dict):            return {k: convert_value(v) for k, v in value.items()}
    return value


def read_bson_file(path: str) -> list[dict]:
    with open(path, "rb") as f:
        raw = bson.decode_all(f.read())
    return [convert_value(doc) for doc in raw]


def parse_args(argv):
    p = argparse.ArgumentParser(description="Convert BSON to Parquet via .bson.jsch schema")
    p.add_argument("--src",    required=True, help="BSON file or glob pattern")
    p.add_argument("--schema", required=True, help=".bson.jsch file path")
    p.add_argument("--dest",   required=True, help="Output .parquet file path")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv or sys.argv[1:])

    # ── Schema ────────────────────────────────────────────────────────────────
    with open(args.schema) as f:
        arrow_schema = to_arrow(json.load(f))

    print(f"\n── Arrow schema (from {args.schema}):")
    print(arrow_schema)

    # ── Read ──────────────────────────────────────────────────────────────────
    paths = sorted(glob.glob(args.src))
    if not paths:
        sys.exit(f"No files matched: {args.src}")

    print(f"\n── Reading {len(paths)} BSON file(s):")
    docs = []
    for path in paths:
        batch = read_bson_file(path)
        print(f"   {path}  ({len(batch)} docs)")
        docs.extend(batch)

    print(f"── Total: {len(docs)} documents")

    # ── Convert ───────────────────────────────────────────────────────────────
    table = pa.Table.from_pylist(docs, schema=arrow_schema)

    # ── Write ─────────────────────────────────────────────────────────────────
    pq.write_table(table, args.dest)

    size_mb = __import__("os").path.getsize(args.dest) / 1_048_576
    bson_mb  = sum(__import__("os").path.getsize(p) for p in paths) / 1_048_576
    print(f"\n── Written: {args.dest}")
    print(f"   BSON input:     {bson_mb:.2f} MB")
    print(f"   Parquet output: {size_mb:.2f} MB")
    print(f"   Reduction X:    {bson_mb/size_mb:.2f}x")


if __name__ == "__main__":
    main()
