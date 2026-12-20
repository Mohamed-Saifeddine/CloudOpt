"""Phase 5 building blocks: candidates, scoring and MLflow logging.

The pipelines ``src/pipelines/05a_prepare_training_sample.py``,
``05_train_compare_models.py`` and ``05b_evaluate_test.py`` call these functions.
Importing this module starts nothing.
"""

from __future__ import annotations

import json
from typing import Any

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, functions as F

from ml.baselines import add_baseline_predictions
from ml.feature_pipeline import build_preprocessing_pipeline, prepare_ml_frame
from ml.score_histogram import binary_histogram, score_histogram

SCORE_COLUMN = "positive_probability"

# Spark settings of the phase 5 jobs (2 GB heap, local[2]). Gold is a wide table: the
# Parquet reader allocates column-chunk buffers of several MB, which G1 (1 MB regions on a
# 2 GB heap) stores as "humongous" objects and fails to place in a fragmented heap long
# before the heap is full. The parallel collector has no such limit. Less memory is
# reserved for Spark's execution pool, more is left for these buffers.
ML_SPARK_CONF = {
    "spark.driver.extraJavaOptions": "-XX:+UseParallelGC",
    "spark.memory.fraction": "0.4",
    "spark.sql.parquet.columnarReaderBatchSize": "1024",
    "spark.sql.files.maxPartitionBytes": "32m",
    "spark.sql.shuffle.partitions": "16",
}

ESTIMATORS = {
    "logistic_regression": LogisticRegression,
    "random_forest": RandomForestClassifier,
    "gbt": GBTClassifier,
}

# Rule baselines of ml.baselines, with the run name shown in MLflow.
RULES = {
    "baseline_cpu_current": "regle-cpu-actuel",
    "baseline_recent_max": "regle-cpu-max-5min",
    "baseline_cpu_trend": "regle-cpu-tendance",
}


def rule_description(rule: str, config: dict[str, Any]) -> str:
    b = config["baselines"]
    return {
        "baseline_cpu_current": f"cpu_util_percent >= {b['cpu_current_threshold']}",
        "baseline_recent_max": f"cpu_max_5m >= {b['cpu_recent_max_threshold']}",
        "baseline_cpu_trend": (
            f"cpu_util_percent >= {b['cpu_trend_min_current']} et cpu_delta_5m >= {b['cpu_trend_min_delta_5m']}"
        ),
    }[rule]


def eligible_split(gold: DataFrame, config: dict[str, Any], split: str) -> DataFrame:
    """Eligible rows of one split (partition pruning on ``dataset_split``)."""
    split_column = config["splits"]["column"]
    eligibility = config["project"].get("eligibility_column", "is_model_eligible")
    return gold.filter((F.col(split_column) == config["splits"][split]) & F.col(eligibility))


def sample_rows(df: DataFrame, fraction: float, seed: int) -> DataFrame:
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0, 1]")
    return df if fraction == 1 else df.sample(withReplacement=False, fraction=fraction, seed=seed)


def build_candidate_pipeline(
    name: str, config: dict[str, Any], seed: int, spec: dict[str, Any] | None = None
) -> Pipeline:
    """Preprocessing (fitted on train only) followed by the weighted classifier.

    ``spec`` (algorithm, scale_features, params) defaults to ``training.models.<name>``.
    """
    if spec is None:
        spec = {**config["training"]["models"][name], "algorithm": name}
    algorithm = spec["algorithm"]
    if algorithm not in ESTIMATORS:
        raise ValueError(f"Unknown algorithm {algorithm}; expected one of {sorted(ESTIMATORS)}")
    params = dict(spec.get("params", {}))
    if algorithm != "logistic_regression":
        params.setdefault("seed", seed)
    estimator = ESTIMATORS[algorithm](
        featuresCol="features",
        labelCol=config["prediction"]["label_column"],
        weightCol=config["class_weighting"]["output_column"],
        **params,
    )
    preprocessing = build_preprocessing_pipeline(config, scale_features=bool(spec.get("scale_features")))
    return Pipeline(stages=preprocessing.getStages() + [estimator])


def model_histogram(model: PipelineModel, frame: DataFrame, config: dict[str, Any]) -> dict:
    """Score a prepared frame with a fitted pipeline and return its score histogram."""
    scored = model.transform(frame).withColumn(SCORE_COLUMN, vector_to_array(F.col("probability"))[1])
    return score_histogram(scored, score_column=SCORE_COLUMN, label_column=config["prediction"]["label_column"])


def rule_histograms(frame: DataFrame, config: dict[str, Any], rules: list[str] | None = None) -> dict[str, dict]:
    """Every rule baseline in a single pass over the frame."""
    rules = rules or list(RULES)
    label = F.col(config["prediction"]["label_column"]) == 1.0
    with_rules = add_baseline_predictions(frame, config)
    aggregations = [
        F.sum(label.cast("long")).alias("positives"),
        F.sum((~label).cast("long")).alias("negatives"),
    ]
    for rule in rules:
        alert = F.coalesce(F.col(rule), F.lit(0)) == 1
        aggregations.append(F.sum((alert & label).cast("long")).alias(f"{rule}__tp"))
        aggregations.append(F.sum((alert & ~label).cast("long")).alias(f"{rule}__fp"))
    row = with_rules.agg(*aggregations).first().asDict()
    positives, negatives = int(row["positives"] or 0), int(row["negatives"] or 0)
    return {
        rule: binary_histogram(int(row[f"{rule}__tp"] or 0), int(row[f"{rule}__fp"] or 0), positives, negatives)
        for rule in rules
    }


def feature_names(model: PipelineModel, frame: DataFrame) -> list[str]:
    """Names of the slots of the ``features`` vector, from the assembler's metadata."""
    estimator_input = model.stages[-1].getFeaturesCol()
    schema = model.transform(frame.limit(1)).schema
    attrs = schema[estimator_input].metadata.get("ml_attr", {}).get("attrs", {})
    if not attrs and "assembled_features" in schema.names:
        # StandardScaler drops the slot names: read them before scaling.
        attrs = schema["assembled_features"].metadata.get("ml_attr", {}).get("attrs", {})
    slots = sorted((a["idx"], a["name"]) for group in attrs.values() for a in group)
    return [name.replace("__imputed", "").replace("__ohe", "") for _, name in slots]


def feature_weights(model: PipelineModel, names: list[str]) -> dict[str, float]:
    """Tree importances, or absolute coefficients (scaled features) for the regression."""
    classifier = model.stages[-1]
    if hasattr(classifier, "featureImportances"):
        values = classifier.featureImportances.toArray()
    else:
        values = [abs(v) for v in classifier.coefficients.toArray()]
    if len(values) != len(names):
        names = [f"f{i}" for i in range(len(values))]
    pairs = sorted(zip(names, map(float, values)), key=lambda item: item[1], reverse=True)
    return dict(pairs)


def prepared_split(gold: DataFrame, config: dict[str, Any], split: str, fraction: float, seed: int) -> DataFrame:
    return prepare_ml_frame(sample_rows(eligible_split(gold, config, split), fraction, seed), config)


def json_safe(value: Any) -> Any:
    return json.loads(json.dumps(value, default=str))


def log_series(client, run_id: str, series: dict[str, list[tuple[int, float]]]) -> None:
    """Log metric series (step, value) in batches: charts of the MLflow UI."""
    import time

    from mlflow.entities import Metric

    timestamp = int(time.time() * 1000)
    metrics = [
        Metric(key=key, value=float(value), timestamp=timestamp, step=int(step))
        for key, points in series.items()
        for step, value in points
    ]
    for start in range(0, len(metrics), 900):
        client.log_batch(run_id, metrics=metrics[start:start + 900])


def split_metrics(prefix: str, evaluation: dict) -> dict[str, float]:
    """Flat metrics of one split for ``mlflow.log_metrics`` (e.g. ``val_f1``)."""
    chosen, summary = evaluation["chosen"], evaluation["summary"]
    metrics = {
        f"{prefix}_pr_auc": summary["pr_auc"],
        f"{prefix}_roc_auc": summary["roc_auc"],
        f"{prefix}_positive_rate": summary["positive_rate"],
        f"{prefix}_rows": summary["rows"],
    }
    for key in ("precision", "recall", "f1", "false_alerts_per_machine_hour", "alert_rate",
                "false_positive_rate", "tp", "fp", "fn", "tn"):
        metrics[f"{prefix}_{key}"] = chosen[key]
    metrics[f"{prefix}_threshold"] = chosen["threshold"]
    return metrics


def curve_series(prefix: str, evaluation: dict, *, sweep: bool) -> dict[str, list[tuple[int, float]]]:
    """PR curve (step = recall x 1000) and, for models, metrics by threshold (step = threshold x 100)."""
    series: dict[str, list[tuple[int, float]]] = {f"{prefix}_pr_curve_precision": []}
    seen = set()
    for point in reversed(evaluation["summary"]["pr_curve"]):
        step = int(round(point["recall"] * 1000))
        if step not in seen:
            seen.add(step)
            series[f"{prefix}_pr_curve_precision"].append((step, point["precision"]))
    if sweep:
        for key in ("precision", "recall", "f1", "false_alerts_per_machine_hour"):
            series[f"{prefix}_{key}_by_threshold"] = [
                (int(round(r["threshold"] * 100)), r[key]) for r in evaluation["sweep"]
            ]
    return series
