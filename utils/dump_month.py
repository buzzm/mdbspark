#!/usr/bin/env python3
"""
Dump one month of ecomm orders from MongoDB to a local directory as:
    data-YYYYMM.bson
    data-YYYYMM.bson.jsch

Usage:
    dump_month.py --month 2024-01 --out /tmp/sparktest1
    dump_month.py --month 2024-01  # --out defaults to current directory
"""

import argparse
import calendar
import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime

sys.path.insert(0, os.path.dirname(__file__))
from gen_orders import SCHEMA


def month_date_range(year: int, month: int) -> tuple[str, str]:
    gte = f"{year:04d}-{month:02d}-01T00:00:00.000Z"
    if month == 12:
        lt = f"{year+1:04d}-01-01T00:00:00.000Z"
    else:
        lt = f"{year:04d}-{month+1:02d}-01T00:00:00.000Z"
    return gte, lt


def parse_month(s: str) -> tuple[int, int]:
    try:
        dt = datetime.strptime(s, "%Y-%m")
        return dt.year, dt.month
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {s!r}")


def main():
    parser = argparse.ArgumentParser(
        description="Dump one month of MongoDB data to BSON + .jsch sidecar."
    )
    parser.add_argument("--month", metavar="YYYY-MM", type=parse_month,
                        required=True, help="Month to dump")
    parser.add_argument("--uri", default="mongodb://localhost:27017/",
                        help="MongoDB connection URI")
    parser.add_argument("-d", "--db", default="d3",    help="Database   (default: d3)")
    parser.add_argument("-c", "--collection", default="ecomm", help="Collection (default: ecomm)")
    parser.add_argument("--out", default=".", metavar="DIR",
                        help="Output directory (default: current directory)")
    args = parser.parse_args()

    year, month = args.month
    tag       = f"{year:04d}{month:02d}"
    bson_name = f"data-{tag}.bson"
    jsch_name = f"data-{tag}.bson.jsch"

    os.makedirs(args.out, exist_ok=True)

    gte, lt = month_date_range(year, month)
    query = json.dumps({
        "order_date": {"$gte": {"$date": gte}, "$lt": {"$date": lt}}
    })

    with tempfile.TemporaryDirectory() as tmp:
        print(f"Dumping {args.db}.{args.collection} for {year:04d}-{month:02d} ...", flush=True)
        subprocess.run(
            ["mongodump", "--uri", args.uri,
             "-d", args.db, "-c", args.collection,
             "--query", query, "--out", tmp],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

        raw_bson = os.path.join(tmp, args.db, f"{args.collection}.bson")
        if not os.path.exists(raw_bson) or os.path.getsize(raw_bson) == 0:
            raise RuntimeError(f"mongodump produced no data for {year:04d}-{month:02d}")

        dest_bson = os.path.join(args.out, bson_name)
        os.rename(raw_bson, dest_bson)
        print(f"  {dest_bson}  ({os.path.getsize(dest_bson):,} bytes)")

    dest_jsch = os.path.join(args.out, jsch_name)
    with open(dest_jsch, "w") as f:
        json.dump(SCHEMA, f, indent=2)
        f.write("\n")
    print(f"  {dest_jsch}")

    print("Done.")


if __name__ == "__main__":
    main()
