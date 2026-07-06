#!/usr/bin/env python3
"""
Upload .bson and .bson.jsch files from a local directory to an S3 prefix.
No MongoDB knowledge; pairs with dump_month.py.

Usage:
    upload_to_s3.py --src /tmp/sparktest1 --dest s3://moschetti-data-lake/demoroot/ecomm
    upload_to_s3.py --src /tmp/sparktest1 --dest s3://moschetti-data-lake/demoroot/ecomm --dry-run
"""

import argparse
import os
import subprocess


UPLOAD_EXTENSIONS = (".bson", ".jsch")


def upload(local_path: str, dest_prefix: str, dry_run: bool):
    filename = os.path.basename(local_path)
    target = dest_prefix.rstrip("/") + "/" + filename
    cmd = ["aws", "s3", "cp", local_path, target]
    print(("DRY-RUN  " if dry_run else "") + " ".join(cmd))
    if not dry_run:
        subprocess.run(cmd, check=True)


def main():
    parser = argparse.ArgumentParser(
        description="Upload BSON + .jsch files from a local directory to S3."
    )
    parser.add_argument("--src", required=True, metavar="DIR",
                        help="Local directory containing files to upload")
    parser.add_argument("--dest", required=True, metavar="S3_PREFIX",
                        help="S3 destination prefix (s3://bucket/path)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print commands without executing")
    args = parser.parse_args()

    if not args.dest.startswith("s3://"):
        raise SystemExit(f"--dest must be an s3:// URI, got: {args.dest!r}")

    candidates = sorted(
        f for f in os.listdir(args.src)
        if any(f.endswith(ext) for ext in UPLOAD_EXTENSIONS)
    )

    if not candidates:
        raise SystemExit(f"No .bson or .jsch files found in {args.src}")

    for filename in candidates:
        upload(os.path.join(args.src, filename), args.dest, args.dry_run)

    print("Done." if not args.dry_run else "Dry-run complete.")


if __name__ == "__main__":
    main()
