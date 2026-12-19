"""Binary evaluation and threshold selection utilities for future experiments."""

from __future__ import annotations

from typing import Iterable

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, functions as F


def with_positive_probability(
    df: DataFrame, probability_column: str = "probability", output_column: str = "positive_probability"
) -> DataFrame:
    return df.withColumn(output_column, vector_to_array(F.col(probability_column))[1])


def confusion_metrics(
    df: DataFrame, *, label_column: str, score_column: str, threshold: float
) -> dict[str, float]:
    predicted = F.col(score_column) >= F.lit(float(threshold))
    positive = F.col(label_column) == 1
    row = df.agg(
        F.sum((predicted & positive).cast("long")).alias("tp"),
        F.sum((predicted & ~positive).cast("long")).alias("fp"),
        F.sum((~predicted & positive).cast("long")).alias("fn"),
        F.sum((~predicted & ~positive).cast("long")).alias("tn"),
    ).first().asDict()
    tp, fp, fn, tn = (float(row[key] or 0) for key in ("tp", "fp", "fn", "tn"))
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {
        "threshold": float(threshold), "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": precision, "recall": recall, "f1": f1,
    }


def threshold_sweep(
    df: DataFrame, *, label_column: str, score_column: str, thresholds: Iterable[float]
) -> list[dict[str, float]]:
    return [
        confusion_metrics(df, label_column=label_column, score_column=score_column, threshold=threshold)
        for threshold in thresholds
    ]


def select_threshold(results: list[dict[str, float]], metric: str = "f1") -> dict[str, float]:
    if metric not in {"f1", "precision", "recall"}:
        raise ValueError(f"Unsupported threshold metric: {metric}")
    return max(results, key=lambda result: (result[metric], result["recall"], -result["threshold"]))


def auc_metrics(df: DataFrame, *, label_column: str = "label") -> dict[str, float]:
    common = {"labelCol": label_column, "rawPredictionCol": "rawPrediction"}
    return {
        "pr_auc": BinaryClassificationEvaluator(metricName="areaUnderPR", **common).evaluate(df),
        "roc_auc": BinaryClassificationEvaluator(metricName="areaUnderROC", **common).evaluate(df),
    }


def false_alerts_per_machine_hour(
    df: DataFrame, *, label_column: str, score_column: str, threshold: float
) -> float:
    false_positives = df.filter(
        (F.col(score_column) >= threshold) & (F.col(label_column) == 0)
    ).count()
    seconds = (
        df.groupBy("machine_id")
        .agg((F.max("event_time_s") - F.min("event_time_s")).alias("observed_seconds"))
        .agg(F.sum("observed_seconds").alias("total_seconds"))
        .first()["total_seconds"]
        or 0
    )
    machine_hours = seconds / 3600.0
    return false_positives / machine_hours if machine_hours else 0.0
