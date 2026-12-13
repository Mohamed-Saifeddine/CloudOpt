#!/usr/bin/env python3
"""Build leakage-safe temporal features and the future CPU-overload target."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Window, functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.spark import build_spark_session  # noqa: E402

OVERLOAD_THRESHOLD = 80
HISTORY_SECONDS = 30 * 60
FUTURE_SECONDS = 5 * 60
MIN_HISTORY_COVERAGE = 0.90
MIN_FUTURE_COVERAGE = 0.90


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-dir", type=Path, default=PROJECT_ROOT / "data/silver")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "data/gold/overload_features")
    parser.add_argument(
        "--validation-report",
        type=Path,
        default=PROJECT_ROOT / "reports/validation/04_feature_validation.json",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    usage_path = args.silver_dir / "machine_usage"
    meta_path = args.silver_dir / "machine_meta"
    if not usage_path.exists() or not meta_path.exists():
        raise FileNotFoundError("Silver layer missing. Run 03_build_silver.py first.")

    spark = build_spark_session("cloudopt-build-overload-features")
    spark.sparkContext.setLogLevel("WARN")
    usage = spark.read.parquet(str(usage_path))
    meta = spark.read.parquet(str(meta_path))

    base_window = Window.partitionBy("machine_id", "continuity_segment_id").orderBy("event_time_s")
    window_1m = base_window.rangeBetween(-60, 0)
    window_5m = base_window.rangeBetween(-300, 0)
    window_10m = base_window.rangeBetween(-600, 0)
    window_30m = base_window.rangeBetween(-HISTORY_SECONDS, 0)
    future_5m = base_window.rangeBetween(10, FUTURE_SECONDS)

    features = (
        usage
        # Point-in-time lags. A value is retained only when its timestamp is exact,
        # preventing a row lag from silently spanning a missing interval.
        .withColumn("lag_time_10s", F.lag("event_time_s", 1).over(base_window))
        .withColumn("lag_cpu_10s_raw", F.lag("cpu_util_percent", 1).over(base_window))
        .withColumn("cpu_lag_10s", F.when(F.col("event_time_s") - F.col("lag_time_10s") == 10, F.col("lag_cpu_10s_raw")))
        .withColumn("lag_time_1m", F.lag("event_time_s", 6).over(base_window))
        .withColumn("lag_cpu_1m_raw", F.lag("cpu_util_percent", 6).over(base_window))
        .withColumn("cpu_lag_1m", F.when(F.col("event_time_s") - F.col("lag_time_1m") == 60, F.col("lag_cpu_1m_raw")))
        .withColumn("lag_time_5m", F.lag("event_time_s", 30).over(base_window))
        .withColumn("lag_cpu_5m_raw", F.lag("cpu_util_percent", 30).over(base_window))
        .withColumn("cpu_lag_5m", F.when(F.col("event_time_s") - F.col("lag_time_5m") == 300, F.col("lag_cpu_5m_raw")))
        .withColumn("cpu_delta_5m", F.col("cpu_util_percent") - F.col("cpu_lag_5m"))
        .withColumn("cpu_mean_1m", F.avg("cpu_util_percent").over(window_1m))
        .withColumn("cpu_mean_5m", F.avg("cpu_util_percent").over(window_5m))
        .withColumn("cpu_max_5m", F.max("cpu_util_percent").over(window_5m))
        .withColumn("cpu_stddev_5m", F.stddev_pop("cpu_util_percent").over(window_5m))
        .withColumn("cpu_mean_10m", F.avg("cpu_util_percent").over(window_10m))
        .withColumn("cpu_max_10m", F.max("cpu_util_percent").over(window_10m))
        .withColumn("cpu_mean_30m", F.avg("cpu_util_percent").over(window_30m))
        .withColumn("cpu_max_30m", F.max("cpu_util_percent").over(window_30m))
        .withColumn("cpu_stddev_30m", F.stddev_pop("cpu_util_percent").over(window_30m))
        .withColumn("mem_mean_5m", F.avg("mem_util_percent").over(window_5m))
        .withColumn("mem_max_5m", F.max("mem_util_percent").over(window_5m))
        .withColumn("mem_mean_30m", F.avg("mem_util_percent").over(window_30m))
        .withColumn("net_in_mean_5m", F.avg("net_in").over(window_5m))
        .withColumn("net_out_mean_5m", F.avg("net_out").over(window_5m))
        .withColumn("net_in_max_5m", F.max("net_in").over(window_5m))
        .withColumn("net_out_max_5m", F.max("net_out").over(window_5m))
        .withColumn("disk_io_mean_5m", F.avg("disk_io_percent").over(window_5m))
        .withColumn("disk_valid_observation_count_5m", F.count("disk_io_percent").over(window_5m))
        .withColumn("history_observation_count_30m", F.count("*").over(window_30m))
        .withColumn("future_observation_count_5m", F.count("*").over(future_5m))
        .withColumn("future_cpu_max_5m", F.max("cpu_util_percent").over(future_5m))
        .withColumn(
            "history_coverage_rate",
            F.col("history_observation_count_30m") / F.lit(HISTORY_SECONDS // 10 + 1),
        )
        .withColumn(
            "future_coverage_rate",
            F.col("future_observation_count_5m") / F.lit(FUTURE_SECONDS // 10),
        )
        .withColumn(
            "will_cpu_overload_next_5m",
            (F.col("future_cpu_max_5m") >= OVERLOAD_THRESHOLD).cast("int"),
        )
        .withColumn(
            "dataset_split",
            F.when(F.col("trace_day") <= 5, F.lit("train"))
            .when(F.col("trace_day") == 6, F.lit("validation"))
            .when(F.col("trace_day") == 7, F.lit("test"))
            .otherwise(F.lit("excluded")),
        )
        .filter(F.col("history_coverage_rate") >= MIN_HISTORY_COVERAGE)
        .filter(F.col("future_coverage_rate") >= MIN_FUTURE_COVERAGE)
        .filter(F.col("dataset_split") != "excluded")
        .join(meta, "machine_id", "inner")
        .drop(
            "lag_time_10s", "lag_cpu_10s_raw", "lag_time_1m", "lag_cpu_1m_raw",
            "lag_time_5m", "lag_cpu_5m_raw", "future_cpu_max_5m",
        )
    )

    args.output_dir.parent.mkdir(parents=True, exist_ok=True)
    (
        features
        .repartition(96, "dataset_split", "trace_day", "machine_id")
        .write.mode("overwrite")
        .partitionBy("dataset_split", "trace_day")
        .parquet(str(args.output_dir))
    )

    persisted = spark.read.parquet(str(args.output_dir))
    split_rows = [row.asDict() for row in (
        persisted.groupBy("dataset_split")
        .agg(
            F.count("*").alias("row_count"),
            F.sum("will_cpu_overload_next_5m").alias("positive_count"),
            (100 * F.avg("will_cpu_overload_next_5m")).alias("positive_rate_pct"),
            F.avg("history_coverage_rate").alias("mean_history_coverage"),
            F.avg("future_coverage_rate").alias("mean_future_coverage"),
        )
        .orderBy("dataset_split")
        .collect()
    )]
    validation = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "overload_threshold_pct": OVERLOAD_THRESHOLD,
        "history_seconds": HISTORY_SECONDS,
        "future_seconds": FUTURE_SECONDS,
        "minimum_history_coverage": MIN_HISTORY_COVERAGE,
        "minimum_future_coverage": MIN_FUTURE_COVERAGE,
        "feature_row_count": persisted.count(),
        "feature_column_count": len(persisted.columns),
        "duplicate_key_count": (
            persisted.groupBy("machine_id", "event_time_s")
            .count().filter(F.col("count") > 1).count()
        ),
        "splits": split_rows,
        "output": str(args.output_dir),
    }
    args.validation_report.parent.mkdir(parents=True, exist_ok=True)
    args.validation_report.write_text(json.dumps(validation, indent=2, sort_keys=True) + "\n")
    print(json.dumps(validation, indent=2, sort_keys=True))
    spark.stop()


if __name__ == "__main__":
    main()
