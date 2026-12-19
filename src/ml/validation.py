"""Reusable Silver/Gold data-contract checks for tests and preflight validation."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, functions as F


def silver_quality_violations(df: DataFrame) -> dict[str, int]:
    required = {
        "machine_id", "event_time_s", "cpu_util_percent", "mem_util_percent",
        "disk_io_percent", "disk_io_was_invalid",
    }
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Silver columns missing: {sorted(missing)}")
    row = df.agg(
        F.sum(F.col("machine_id").isNull().cast("long")).alias("null_machine_id"),
        F.sum(F.col("event_time_s").isNull().cast("long")).alias("null_event_time"),
        F.sum((~F.col("cpu_util_percent").between(0, 100)).cast("long")).alias("invalid_cpu"),
        F.sum((~F.col("mem_util_percent").between(0, 100)).cast("long")).alias("invalid_memory"),
        F.sum(
            (F.col("disk_io_percent").isNotNull() & ~F.col("disk_io_percent").between(0, 100)).cast("long")
        ).alias("invalid_disk_domain"),
        F.sum((F.col("disk_io_was_invalid") & F.col("disk_io_percent").isNotNull()).cast("long"))
        .alias("invalid_disk_not_null"),
    ).first().asDict()
    row["duplicate_keys"] = (
        df.groupBy("machine_id", "event_time_s").count().filter(F.col("count") > 1).count()
    )
    return {key: int(value or 0) for key, value in row.items()}


def gold_quality_violations(df: DataFrame, config: dict[str, Any]) -> dict[str, int]:
    target = config["prediction"]["target"]
    split_column = config["splits"]["column"]
    min_history = config["prediction"]["minimum_history_coverage"]
    min_future = config["prediction"]["minimum_future_coverage"]
    row = df.agg(
        F.sum((~F.col(target).isin(0, 1)).cast("long")).alias("non_binary_target"),
        F.sum((F.col("history_coverage_rate") < min_history).cast("long")).alias("low_history_coverage"),
        F.sum((F.col("future_coverage_rate") < min_future).cast("long")).alias("low_future_coverage"),
        F.sum((~F.col(split_column).isin("train", "validation", "test")).cast("long"))
        .alias("invalid_split"),
        F.sum(
            (
                ((F.col(split_column) == "train") & ~F.col("trace_day").isin(0, 1, 2, 3, 4, 5))
                | ((F.col(split_column) == "validation") & (F.col("trace_day") != 6))
                | ((F.col(split_column) == "test") & (F.col("trace_day") != 7))
            ).cast("long")
        ).alias("temporal_split_mismatch"),
    ).first().asDict()
    row["duplicate_keys"] = (
        df.groupBy("machine_id", "event_time_s").count().filter(F.col("count") > 1).count()
    )
    return {key: int(value or 0) for key, value in row.items()}


def assert_zero_violations(violations: dict[str, int]) -> None:
    failures = {key: value for key, value in violations.items() if value != 0}
    if failures:
        raise AssertionError(f"Data-contract violations: {failures}")
