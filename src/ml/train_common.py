"""Shared future-training workflow. Importing this module never starts training."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pyspark.ml import Pipeline
from pyspark.ml.classification import Classifier
from pyspark.sql import DataFrame

from cloudopt.spark import build_spark_session
from ml.config import PROJECT_ROOT, load_modeling_config
from ml.evaluation import auc_metrics, select_threshold, threshold_sweep, with_positive_probability
from ml.feature_pipeline import add_balanced_class_weights, build_preprocessing_pipeline, prepare_ml_frame


EstimatorFactory = Callable[[dict[str, Any]], Classifier]


def training_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config/modeling.yaml")
    parser.add_argument("--gold-path", type=Path, default=None)
    parser.add_argument("--sample-fraction", type=float, default=1.0)
    parser.add_argument("--seed", type=int, default=42)
    return parser


def load_train_and_validation(
    gold: DataFrame, config: dict[str, Any], sample_fraction: float, seed: int
) -> tuple[DataFrame, DataFrame]:
    if not 0 < sample_fraction <= 1:
        raise ValueError("sample_fraction must be in (0, 1]")
    split_column = config["splits"]["column"]
    train = gold.filter(gold[split_column] == config["splits"]["train"])
    validation = gold.filter(gold[split_column] == config["splits"]["validation"])
    if sample_fraction < 1:
        train = train.sample(withReplacement=False, fraction=sample_fraction, seed=seed)
    return prepare_ml_frame(train, config), prepare_ml_frame(validation, config)


def run_training(
    *,
    model_name: str,
    estimator_factory: EstimatorFactory,
    scale_features: bool,
    args: argparse.Namespace,
) -> None:
    """Train only when explicitly called by a train_*.py command."""
    try:
        import mlflow
        import mlflow.spark
    except ImportError as exc:
        raise RuntimeError("Install requirements-ml.txt before training") from exc

    config = load_modeling_config(args.config)
    gold_path = args.gold_path or PROJECT_ROOT / config["project"]["gold_path"]
    if not gold_path.exists():
        raise FileNotFoundError(f"Gold dataset not found: {gold_path}")

    spark = build_spark_session(f"cloudopt-train-{model_name}")
    spark.sparkContext.setLogLevel("WARN")
    gold = spark.read.parquet(str(gold_path))
    train, validation = load_train_and_validation(gold, config, args.sample_fraction, args.seed)
    if config["class_weighting"]["enabled"]:
        train = add_balanced_class_weights(train, config)

    preprocessing = build_preprocessing_pipeline(config, scale_features=scale_features)
    estimator = estimator_factory(config)
    pipeline = Pipeline(stages=preprocessing.getStages() + [estimator])

    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI", config["mlflow"]["tracking_uri"])
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(config["project"]["experiment_name"])
    mlflow.spark.autolog(log_models=True, silent=False)

    with mlflow.start_run(run_name=model_name):
        mlflow.log_params(
            {
                "model_name": model_name,
                "config_path": config["_config_path"],
                "sample_fraction": args.sample_fraction,
                "seed": args.seed,
                "feature_count": len(config["numeric_features"])
                + len(config["boolean_features"])
                + len(config["categorical_features"]),
            }
        )
        model = pipeline.fit(train)
        predictions = with_positive_probability(model.transform(validation))
        metrics = auc_metrics(predictions, label_column=config["prediction"]["label_column"])
        sweep = threshold_sweep(
            predictions,
            label_column=config["prediction"]["label_column"],
            score_column="positive_probability",
            thresholds=config["evaluation"]["probability_thresholds"],
        )
        best = select_threshold(sweep, config["evaluation"]["threshold_metric"])
        metrics.update({f"validation_{key}": value for key, value in best.items() if key != "threshold"})
        metrics["selected_threshold"] = best["threshold"]
        mlflow.log_metrics(metrics)
        mlflow.log_dict(sweep, "validation/threshold_sweep.json")

        output_path = PROJECT_ROOT / config["project"]["model_output_dir"] / model_name
        model.write().overwrite().save(str(output_path))
        mlflow.log_dict(json.loads(json.dumps(config, default=str)), "configuration/modeling.json")

    spark.stop()
