#!/usr/bin/env python3
"""Check that Spark writes and reads a Delta table in MinIO through s3a://.

Run inside the stack, either in local mode (notebook container) or on the cluster:
    docker compose exec notebook python scripts/smoke_test_lakehouse.py
    docker compose exec notebook python scripts/smoke_test_lakehouse.py spark://spark-master:7077
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession

TABLE = "s3a://cloudopt-bronze/_smoke/delta_check"


def main() -> None:
    master = sys.argv[1] if len(sys.argv) > 1 else "local[2]"
    spark = (
        SparkSession.builder.appName("cloudopt-smoke-lakehouse")
        .master(master)
        .config("spark.executor.memory", "1g")
        .getOrCreate()
    )
    rows = spark.range(1000).selectExpr("id AS machine_id", "rand(42) * 100 AS cpu_util_percent")
    rows.write.format("delta").mode("overwrite").save(TABLE)
    rows.limit(10).write.format("delta").mode("append").save(TABLE)

    count = spark.read.format("delta").load(TABLE).count()
    last_ops = [row.operation for row in spark.sql(f"DESCRIBE HISTORY delta.`{TABLE}` LIMIT 2").collect()]
    print(f"master={master} rows={count} last_operations={last_ops}")
    if count != 1010 or last_ops != ["WRITE", "WRITE"]:
        raise SystemExit("smoke test failed")
    print("OK: Delta table written to and read from MinIO via s3a://")
    spark.stop()


if __name__ == "__main__":
    main()
