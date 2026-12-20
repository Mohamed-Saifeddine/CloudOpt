#!/usr/bin/env python3
"""Build CloudOpt's Silver layer (Delta) from the Bronze Delta tables.

Run it inside the stack, where Delta and s3a:// are configured:
    docker compose exec notebook python src/pipelines/03_build_silver.py

Reads   s3a://cloudopt-bronze/machine_meta   and s3a://cloudopt-bronze/machine_usage
Writes  s3a://cloudopt-silver/machine_meta   and s3a://cloudopt-silver/machine_usage (partitioned by trace_day)

The cleaning rules are in ``cloudopt.silver`` and did not change. Every figure of the
report is computed from the data: the Bronze row count, the rows removed by each
filter, and the Silver row count read back from Delta. The script stops if they do
not add up.

The quality checks are not run here: run 03b_check_silver_quality.py afterwards.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.silver import (  # noqa: E402
    USAGE_PARTITIONS,
    build_meta_silver,
    build_usage_silver,
    latest_delta_version,
    machine_batch,
    read_delta,
    usage_removal_counts,
    write_delta,
)
from cloudopt.spark import build_spark_session  # noqa: E402

DEFAULT_BRONZE_ROOT = os.environ.get("CLOUDOPT_BRONZE_ROOT", "s3a://cloudopt-bronze")
DEFAULT_SILVER_ROOT = os.environ.get("CLOUDOPT_SILVER_ROOT", "s3a://cloudopt-silver")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT, help="default: %(default)s")
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT, help="default: %(default)s")
    parser.add_argument(
        "--report",
        type=Path,
        default=PROJECT_ROOT / "reports/validation/03_silver_build.json",
    )
    parser.add_argument(
        "--machine-batches",
        type=int,
        default=int(os.environ.get("CLOUDOPT_SILVER_MACHINE_BATCHES", "8")),
        help="build machine_usage in N batches of machines to limit memory (default: %(default)s)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    bronze_root = args.bronze_root.rstrip("/")
    silver_root = args.silver_root.rstrip("/")
    run_id = uuid.uuid4().hex

    spark = build_spark_session("cloudopt-build-silver")
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version}; run_id={run_id}; {bronze_root} -> {silver_root}")

    # Pin the Bronze versions so that the counts and the Silver tables come from the
    # same snapshot, even if Bronze is reloaded while this job runs.
    bronze = {name: f"{bronze_root}/{name}" for name in ("machine_meta", "machine_usage")}
    bronze_versions = {name: latest_delta_version(spark, path) for name, path in bronze.items()}
    meta_bronze = read_delta(spark, bronze["machine_meta"], bronze_versions["machine_meta"])
    usage_bronze = read_delta(spark, bronze["machine_usage"], bronze_versions["machine_usage"])
    lineage = (
        f"silver_build run_id={run_id} "
        f"bronze.machine_meta@v{bronze_versions['machine_meta']} "
        f"bronze.machine_usage@v{bronze_versions['machine_usage']}"
    )

    meta_target = f"{silver_root}/machine_meta"
    usage_target = f"{silver_root}/machine_usage"

    print(f"[machine_meta] -> {meta_target}")
    write_delta(build_meta_silver(meta_bronze), meta_target, lineage)

    print("[machine_usage] counting Bronze rows and filtered rows")
    usage_counts = usage_removal_counts(usage_bronze)
    print(json.dumps(usage_counts, indent=2))

    # Machine batches keep the memory low: the first one replaces the table, the
    # next ones are appended. The row-count check below covers the whole table.
    batches = max(args.machine_batches, 1)
    partitions = max(USAGE_PARTITIONS // batches, 8)
    for batch in range(batches):
        print(f"[machine_usage] batch {batch + 1}/{batches} -> {usage_target}")
        write_delta(
            build_usage_silver(machine_batch(usage_bronze, batch, batches))
            .repartition(partitions, "trace_day", "machine_id"),
            usage_target,
            f"{lineage} batch={batch + 1}/{batches}",
            partition_by=["trace_day"],
            mode="overwrite" if batch == 0 else "append",
        )

    # Figures read back from what was written, not from the lazy plan.
    meta_silver = read_delta(spark, meta_target)
    usage_silver = read_delta(spark, usage_target)
    meta_bronze_stats = meta_bronze.agg(
        F.count(F.lit(1)).alias("bronze_rows"),
        F.countDistinct("machine_id").alias("bronze_machines"),
    ).first()
    usage_silver_stats = usage_silver.agg(
        F.count(F.lit(1)).alias("silver_rows"),
        F.countDistinct("machine_id").alias("silver_machines"),
        F.sum(F.col("disk_io_was_invalid").cast("long")).alias("disk_set_to_null"),
    ).first()

    removed_total = sum(value for key, value in usage_counts.items() if key.startswith("removed_"))
    silver_rows = int(usage_silver_stats["silver_rows"])
    expected_rows = usage_counts["bronze_rows"] - removed_total
    if silver_rows != expected_rows:
        raise SystemExit(
            f"Row counts do not add up: Bronze {usage_counts['bronze_rows']:,} - removed {removed_total:,} "
            f"= {expected_rows:,}, but Silver has {silver_rows:,}"
        )

    report = {
        "run_id": run_id,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "bronze_root": bronze_root,
        "silver_root": silver_root,
        "tables": {
            "machine_meta": {
                "source": bronze["machine_meta"],
                "source_delta_version": bronze_versions["machine_meta"],
                "bronze_rows": int(meta_bronze_stats["bronze_rows"]),
                "bronze_machines": int(meta_bronze_stats["bronze_machines"]),
                "silver_rows": meta_silver.count(),
                "target": meta_target,
                "target_delta_version": latest_delta_version(spark, meta_target),
            },
            "machine_usage": {
                "source": bronze["machine_usage"],
                "source_delta_version": bronze_versions["machine_usage"],
                "bronze_rows": usage_counts["bronze_rows"],
                "removed_rows": {
                    key.removeprefix("removed_"): value
                    for key, value in usage_counts.items()
                    if key.startswith("removed_")
                },
                "removed_rows_total": removed_total,
                "removed_rows_percent": round(100 * removed_total / max(usage_counts["bronze_rows"], 1), 6),
                "disk_set_to_null": int(usage_silver_stats["disk_set_to_null"] or 0),
                "silver_rows": silver_rows,
                "silver_machines": int(usage_silver_stats["silver_machines"]),
                "target": usage_target,
                "target_delta_version": latest_delta_version(spark, usage_target),
                "machine_batches": batches,
            },
        },
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"Report: {args.report}")
    spark.stop()


if __name__ == "__main__":
    main()
