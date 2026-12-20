"""Binary metrics from a score histogram: one Spark pass per model and split.

Validation (day 6) and test (day 7) hold 30 to 32 M eligible rows. Spark has 2 GB, so
the scores are never collected or cached: one job groups them into ``SCORE_BINS`` bins
per label, a table of at most 2 x 1000 rows, and every metric below (each threshold of
the sweep, PR-AUC, ROC-AUC, false alerts) is computed from that table in Python.

The probability thresholds of ``config/modeling.yaml`` are multiples of 1/SCORE_BINS, so
``score >= threshold`` is exactly ``bin >= threshold * SCORE_BINS``: the threshold
metrics are exact. PR-AUC (average precision) and ROC-AUC treat the scores of one bin
as ties, i.e. they are computed on scores rounded down to 0.001.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from pyspark.sql import Column, DataFrame, functions as F

SCORE_BINS = 1000

Histogram = Mapping[tuple[int, int], int]


def score_bin(score: Column) -> Column:
    """Bin of a score in [0, 1]: floor(score * SCORE_BINS), 1.0 in the last bin."""
    return F.least(F.floor(score * SCORE_BINS), F.lit(SCORE_BINS - 1)).cast("int")


def threshold_bin(threshold: float) -> int:
    value = round(float(threshold) * SCORE_BINS)
    if abs(value - float(threshold) * SCORE_BINS) > 1e-6 or not 0 <= value <= SCORE_BINS:
        raise ValueError(f"Threshold {threshold} is not a multiple of 1/{SCORE_BINS} in [0, 1]")
    return value


def score_histogram(df: DataFrame, *, score_column: str, label_column: str) -> dict[tuple[int, int], int]:
    """{(bin, label): rows}. One aggregation; nothing is cached or collected but the table."""
    rows = (
        df.select(score_bin(F.col(score_column)).alias("bin"), F.col(label_column).cast("int").alias("label"))
        .groupBy("bin", "label")
        .count()
        .collect()
    )
    histogram = {(int(row["bin"]), int(row["label"])): int(row["count"]) for row in rows}
    unknown = {label for _, label in histogram} - {0, 1}
    if unknown:
        raise ValueError(f"Labels must be 0 or 1, found {sorted(unknown)}")
    return histogram


def binary_histogram(positive_alerts: int, negative_alerts: int, positives: int, negatives: int) -> dict:
    """Histogram of a 0/1 rule: alerts in the last bin, the rest in bin 0."""
    return {
        (SCORE_BINS - 1, 1): int(positive_alerts),
        (SCORE_BINS - 1, 0): int(negative_alerts),
        (0, 1): int(positives - positive_alerts),
        (0, 0): int(negatives - negative_alerts),
    }


def _label_counts(histogram: Histogram) -> tuple[int, int]:
    positives = sum(count for (_, label), count in histogram.items() if label == 1)
    negatives = sum(count for (_, label), count in histogram.items() if label == 0)
    return positives, negatives


def confusion_at(histogram: Histogram, threshold: float, *, seconds_per_row: float) -> dict[str, float]:
    """Confusion counts and rates when an alert is raised for ``score >= threshold``."""
    cut = threshold_bin(threshold)
    tp = sum(count for (b, label), count in histogram.items() if label == 1 and b >= cut)
    fp = sum(count for (b, label), count in histogram.items() if label == 0 and b >= cut)
    positives, negatives = _label_counts(histogram)
    fn, tn = positives - tp, negatives - fp
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / positives if positives else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    rows = positives + negatives
    machine_hours = rows * seconds_per_row / 3600.0
    return {
        "threshold": float(threshold),
        "tp": float(tp), "fp": float(fp), "fn": float(fn), "tn": float(tn),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "alert_rate": (tp + fp) / rows if rows else 0.0,
        "false_positive_rate": fp / negatives if negatives else 0.0,
        # Each row is one 10 s prediction for one machine: false alerts per machine-hour.
        "false_alerts_per_machine_hour": fp / machine_hours if machine_hours else 0.0,
    }


def threshold_sweep(histogram: Histogram, thresholds: Iterable[float], *, seconds_per_row: float) -> list[dict]:
    return [confusion_at(histogram, t, seconds_per_row=seconds_per_row) for t in thresholds]


def select_threshold(sweep: list[dict], metric: str = "f1") -> dict:
    """Best threshold on validation; ties go to the higher recall, then the lower threshold."""
    if metric not in {"f1", "precision", "recall"}:
        raise ValueError(f"Unsupported threshold metric: {metric}")
    return max(sweep, key=lambda r: (r[metric], r["recall"], -r["threshold"]))


def curves(histogram: Histogram) -> dict:
    """PR-AUC (average precision), ROC-AUC and the PR curve, scores tied within a bin."""
    positives, negatives = _label_counts(histogram)
    if not positives or not negatives:
        raise ValueError(f"Need both classes, found {positives} positives and {negatives} negatives")
    bins = sorted({b for b, _ in histogram}, reverse=True)
    tp = fp = 0
    average_precision = roc_auc = 0.0
    previous_recall = previous_fpr = previous_tpr = 0.0
    pr_curve = []
    for b in bins:
        tp += histogram.get((b, 1), 0)
        fp += histogram.get((b, 0), 0)
        recall = tp / positives
        precision = tp / (tp + fp)
        fpr = fp / negatives
        average_precision += (recall - previous_recall) * precision
        roc_auc += (fpr - previous_fpr) * (recall + previous_tpr) / 2.0
        previous_recall, previous_fpr, previous_tpr = recall, fpr, recall
        pr_curve.append({"threshold": b / SCORE_BINS, "recall": recall, "precision": precision})
    roc_auc += (1.0 - previous_fpr) * (1.0 + previous_tpr) / 2.0
    return {
        "pr_auc": average_precision,
        "roc_auc": roc_auc,
        "positive_rate": positives / (positives + negatives),
        "rows": float(positives + negatives),
        "positives": float(positives),
        "pr_curve": pr_curve,
    }


def evaluate_histogram(
    histogram: Histogram, thresholds: Iterable[float], *, seconds_per_row: float, threshold_metric: str = "f1",
    fixed_threshold: float | None = None,
) -> dict:
    """All metrics of one split. ``fixed_threshold`` (test) is used as is, never re-chosen."""
    summary = curves(histogram)
    sweep = threshold_sweep(histogram, thresholds, seconds_per_row=seconds_per_row)
    if fixed_threshold is None:
        chosen = select_threshold(sweep, threshold_metric)
    else:
        chosen = confusion_at(histogram, fixed_threshold, seconds_per_row=seconds_per_row)
    return {"summary": summary, "sweep": sweep, "chosen": chosen}


def budget_threshold(histogram: Histogram, max_false_alerts_per_machine_hour: float, *,
                     seconds_per_row: float) -> dict:
    """Lowest threshold (multiple of 1/SCORE_BINS) whose false alerts stay within the budget.

    False alerts only fall when the threshold rises, so the lowest threshold that keeps
    them within the budget is the one with the highest recall under that budget.
    """
    for cut in range(SCORE_BINS + 1):
        point = confusion_at(histogram, cut / SCORE_BINS, seconds_per_row=seconds_per_row)
        if point["false_alerts_per_machine_hour"] <= max_false_alerts_per_machine_hour:
            return point
    return confusion_at(histogram, 1.0, seconds_per_row=seconds_per_row)
