#!/usr/bin/env python3
"""Create CloudOpt's local MinIO buckets idempotently."""

from __future__ import annotations

import os
import time
import urllib.request

import boto3
from botocore.client import Config


ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://127.0.0.1:9100")
ACCESS_KEY = os.environ.get("MINIO_ROOT_USER", "cloudopt")
SECRET_KEY = os.environ.get("MINIO_ROOT_PASSWORD", "cloudopt-secret")
BUCKETS = ("cloudopt-bronze", "cloudopt-silver", "cloudopt-gold", "cloudopt-mlflow")


def wait_until_ready() -> None:
    health_url = f"{ENDPOINT}/minio/health/live"
    for _ in range(30):
        try:
            with urllib.request.urlopen(health_url, timeout=2) as response:
                if response.status == 200:
                    return
        except Exception:
            time.sleep(1)
    raise TimeoutError(f"MinIO did not become ready at {ENDPOINT}")


def main() -> None:
    wait_until_ready()
    client = boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    existing = {bucket["Name"] for bucket in client.list_buckets().get("Buckets", [])}
    for bucket in BUCKETS:
        if bucket not in existing:
            client.create_bucket(Bucket=bucket)
            print(f"created: {bucket}")
        else:
            print(f"exists: {bucket}")


if __name__ == "__main__":
    main()
