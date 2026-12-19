"""Rule-based CloudOpt baselines that require no model training."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, functions as F

from ml.config import load_modeling_config


def add_baseline_predictions(df: DataFrame, config: dict) -> DataFrame:
    thresholds = config["baselines"]
    return (
        df
        .withColumn(
            "baseline_cpu_current",
            (F.col("cpu_util_percent") >= thresholds["cpu_current_threshold"]).cast("int"),
        )
        .withColumn(
            "baseline_recent_max",
            (F.col("cpu_max_5m") >= thresholds["cpu_recent_max_threshold"]).cast("int"),
        )
        .withColumn(
            "baseline_cpu_trend",
            (
                (F.col("cpu_util_percent") >= thresholds["cpu_trend_min_current"])
                & (F.col("cpu_delta_5m") >= thresholds["cpu_trend_min_delta_5m"])
            ).cast("int"),
        )
    )


def load_config(path: str | Path | None = None) -> dict:
    """Convenience entry point for notebooks; no data action is triggered."""
    return load_modeling_config(path)
