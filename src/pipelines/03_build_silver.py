#!/usr/bin/env python3
"""Build CloudOpt's validated Silver layer from the immutable raw CSV files."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Window, functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.schemas import MACHINE_META_SCHEMA, MACHINE_USAGE_SCHEMA  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=PROJECT_ROOT / "data/raw/extracted")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "data/silver")
    parser.add_argument(
        "--validation-report",
        type=Path,
        default=PROJECT_ROOT / "reports/validation/03_silver_validation.json",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    meta_path = args.raw_dir / "machine_meta.csv"
    usage_path = args.raw_dir / "machine_usage.csv"
    if not meta_path.exists() or not usage_path.exists():
        raise FileNotFoundError(f"Raw files missing under {args.raw_dir}")

    spark = build_spark_session("cloudopt-build-silver")
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version}; Java {spark.sparkContext._jvm.java.lang.System.getProperty('java.version')}")

    meta_raw = spark.read.schema(MACHINE_META_SCHEMA).csv(str(meta_path))
    usage_raw = spark.read.schema(MACHINE_USAGE_SCHEMA).csv(str(usage_path))

    # The exploration proved that these attributes do not vary for a machine.
    # Collapse the event log to one stable dimension row per machine.
    meta_silver = (
        meta_raw.filter(F.col("machine_id").isNotNull())
        .groupBy("machine_id")
        .agg(
            F.min("time_stamp").alias("meta_first_seen_s"),
            F.max("time_stamp").alias("meta_last_seen_s"),
            F.count("*").alias("meta_event_count"),
            F.first("failure_domain_1", ignorenulls=True).alias("failure_domain_1"),
            F.first("failure_domain_2", ignorenulls=True).alias("failure_domain_2"),
            F.first("cpu_num", ignorenulls=True).alias("cpu_num"),
            F.first("mem_size", ignorenulls=True).alias("mem_size"),
            F.first("status", ignorenulls=True).alias("status"),
        )
        .fillna({"failure_domain_2": "unknown"})
    )

    invalid_disk = (F.col("disk_io_percent") < 0) | (F.col("disk_io_percent") > 100)
    machine_time_window = Window.partitionBy("machine_id").orderBy("event_time_s")
    cumulative_window = machine_time_window.rowsBetween(Window.unboundedPreceding, 0)

    usage_silver = (
        usage_raw
        .withColumn("event_time_s", F.col("time_stamp").cast("long"))
        .filter(F.col("machine_id").isNotNull())
        .filter(F.col("event_time_s").isNotNull())
        .filter(F.col("cpu_util_percent").between(0, 100))
        .filter(F.col("mem_util_percent").between(0, 100))
        .withColumn("disk_io_was_invalid", invalid_disk)
        .withColumn(
            "disk_io_percent",
            F.when(invalid_disk, F.lit(None).cast("double")).otherwise(F.col("disk_io_percent")),
        )
        .withColumn("mem_gps_is_missing", F.col("mem_gps").isNull())
        .withColumn("mkpi_is_missing", F.col("mkpi").isNull())
        .withColumn("trace_day", F.floor(F.col("event_time_s") / 86400).cast("int"))
        .withColumn("previous_event_time_s", F.lag("event_time_s").over(machine_time_window))
        .withColumn("gap_seconds", F.col("event_time_s") - F.col("previous_event_time_s"))
        .withColumn(
            "is_regular_interval",
            F.col("previous_event_time_s").isNull() | (F.col("gap_seconds") == 10),
        )
        .withColumn(
            "continuity_break",
            F.col("previous_event_time_s").isNull() | (F.col("gap_seconds") > 30) | (F.col("gap_seconds") <= 0),
        )
        .withColumn(
            "continuity_segment_id",
            F.sum(F.col("continuity_break").cast("long")).over(cumulative_window),
        )
        .drop("time_stamp", "previous_event_time_s")
    )

    args.output_dir.mkdir(parents=True, exist_ok=True)
    meta_output = args.output_dir / "machine_meta"
    usage_output = args.output_dir / "machine_usage"

    meta_silver.write.mode("overwrite").parquet(str(meta_output))
    (
        usage_silver
        .repartition(96, "trace_day", "machine_id")
        .write.mode("overwrite")
        .partitionBy("trace_day")
        .parquet(str(usage_output))
    )

    # Validate persisted data, not only the lazy transformation plan.
    persisted_usage = spark.read.parquet(str(usage_output))
    persisted_meta = spark.read.parquet(str(meta_output))
    validation = persisted_usage.agg(
        F.count("*").alias("silver_row_count"),
        F.countDistinct("machine_id").alias("silver_machine_count"),
        F.sum(F.col("cpu_util_percent").isNull().cast("long")).alias("cpu_null_count"),
        F.sum(F.col("mem_util_percent").isNull().cast("long")).alias("mem_null_count"),
        F.sum(F.col("disk_io_was_invalid").cast("long")).alias("disk_invalid_flag_count"),
        F.sum(F.col("disk_io_percent").isNull().cast("long")).alias("disk_null_count"),
        F.sum((~F.col("is_regular_interval")).cast("long")).alias("non_regular_interval_count"),
        F.min("cpu_util_percent").alias("cpu_min"),
        F.max("cpu_util_percent").alias("cpu_max"),
        F.min("mem_util_percent").alias("mem_min"),
        F.max("mem_util_percent").alias("mem_max"),
    ).first().asDict()

    duplicate_key_count = (
        persisted_usage.groupBy("machine_id", "event_time_s")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    validation.update(
        {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "raw_usage_row_count": 246_934_820,
            "expected_removed_cpu_null_rows": 6,
            "meta_machine_count": persisted_meta.count(),
            "duplicate_key_count": duplicate_key_count,
            "usage_output": str(usage_output),
            "meta_output": str(meta_output),
        }
    )
    args.validation_report.parent.mkdir(parents=True, exist_ok=True)
    args.validation_report.write_text(json.dumps(validation, indent=2, sort_keys=True) + "\n")
    print(json.dumps(validation, indent=2, sort_keys=True))
    spark.stop()


if __name__ == "__main__":
    main()
