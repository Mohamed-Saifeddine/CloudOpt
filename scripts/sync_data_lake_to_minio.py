#!/usr/bin/env python3
"""Synchronize CloudOpt's Raw, Silver and Gold layers to local MinIO."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.client import Config


ROOT = Path(__file__).resolve().parents[1]
ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://127.0.0.1:9100")
ACCESS_KEY = os.environ.get("MINIO_ROOT_USER", "cloudopt")
SECRET_KEY = os.environ.get("MINIO_ROOT_PASSWORD", "cloudopt-secret")

LAYERS = {
    "cloudopt-bronze": ROOT / "data/raw/extracted",
    "cloudopt-silver": ROOT / "data/silver",
    "cloudopt-gold": ROOT / "data/gold",
}

TRANSFER = TransferConfig(
    multipart_threshold=64 * 1024 * 1024,
    multipart_chunksize=64 * 1024 * 1024,
    max_concurrency=2,
    use_threads=True,
)


def client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(signature_version="s3v4", max_pool_connections=16),
        region_name="us-east-1",
    )


def upload_one(bucket: str, root: Path, path: Path) -> tuple[str, int]:
    key = path.relative_to(root).as_posix()
    client().upload_file(str(path), bucket, key, Config=TRANSFER)
    return f"s3://{bucket}/{key}", path.stat().st_size


def main() -> None:
    jobs: list[tuple[str, Path, Path]] = []
    for bucket, root in LAYERS.items():
        if not root.exists():
            raise FileNotFoundError(f"Layer missing: {root}")
        jobs.extend((bucket, root, path) for path in root.rglob("*") if path.is_file())

    total_bytes = sum(path.stat().st_size for _, _, path in jobs)
    print(f"Uploading {len(jobs)} objects ({total_bytes / 1024**3:.2f} GiB) to {ENDPOINT}")
    uploaded_bytes = 0
    completed = 0
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(upload_one, *job) for job in jobs]
        for future in as_completed(futures):
            _, size = future.result()
            uploaded_bytes += size
            completed += 1
            if completed % 100 == 0 or completed == len(jobs):
                print(
                    f"{completed}/{len(jobs)} objects; "
                    f"{uploaded_bytes / 1024**3:.2f}/{total_bytes / 1024**3:.2f} GiB"
                )

    s3 = client()
    for bucket in LAYERS:
        paginator = s3.get_paginator("list_objects_v2")
        count = 0
        size = 0
        for page in paginator.paginate(Bucket=bucket):
            for item in page.get("Contents", []):
                count += 1
                size += item["Size"]
        print(f"{bucket}: {count} objects, {size / 1024**3:.2f} GiB")


if __name__ == "__main__":
    main()
