"""Положить фиксированные пакеты sample_data/batch_*.csv в MinIO."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src.etl import BUCKET_NAME, s3_client

SAMPLE_DIR = ROOT / "sample_data"
MISSING = {"404", "NoSuchBucket", "NoSuchKey", "NotFound"}


def _code(exc: ClientError) -> str:
    return str(exc.response.get("Error", {}).get("Code", ""))


def ensure_bucket(s3) -> None:
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
    except ClientError as exc:
        if _code(exc) not in MISSING:
            raise
        s3.create_bucket(Bucket=BUCKET_NAME)


def object_exists(s3, key: str) -> bool:
    try:
        s3.head_object(Bucket=BUCKET_NAME, Key=key)
    except ClientError as exc:
        if _code(exc) in MISSING:
            return False
        raise
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description="Залить учебные пакеты в MinIO")
    parser.add_argument(
        "--if-missing",
        action="store_true",
        help="не перезаписывать объект, если он уже есть",
    )
    args = parser.parse_args()

    files = sorted(SAMPLE_DIR.glob("batch_*.csv"))
    if not files:
        raise SystemExit(f"В {SAMPLE_DIR} нет batch_*.csv")

    s3 = s3_client()
    ensure_bucket(s3)
    for path in files:
        key = f"raw/batches/{path.name}"
        uri = f"s3://{BUCKET_NAME}/{key}"
        if args.if_missing and object_exists(s3, key):
            print(f"Уже есть: {uri}")
            continue
        s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=path.read_bytes())
        print(f"OK: {uri}")


if __name__ == "__main__":
    main()
