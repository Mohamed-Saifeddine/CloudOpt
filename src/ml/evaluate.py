#!/usr/bin/env python3
"""Evaluate a saved CloudOpt Spark model; never called automatically."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from pyspark.ml import PipelineModel  # noqa: E402

from cloudopt.spark import build_spark_session  # noqa: E402
from ml.config import load_modeling_config  # noqa: E402
from ml.evaluation import (  # noqa: E402
    auc_metrics,
    false_alerts_per_machine_hour,
    select_threshold,
    threshold_sweep,
    with_positive_probability,
)
from ml.feature_pipeline import prepare_ml_frame  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-path", type=Path, required=True)
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config/modeling.yaml")
    parser.add_argument("--gold-path", type=Path, default=PROJECT_ROOT / "data/gold/overload_features")
    parser.add_argument("--output", type=Path, default=PROJECT_ROOT / "reports/model_evaluation.json")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = load_modeling_config(args.config)
    spark = build_spark_session("cloudopt-evaluate-model")
    gold = spark.read.parquet(str(args.gold_path))
    split = config["splits"]["column"]
    validation = prepare_ml_frame(
        gold.filter(gold[split] == config["splits"]["validation"]), config
    )
    test = prepare_ml_frame(gold.filter(gold[split] == config["splits"]["test"]), config)
    model = PipelineModel.load(str(args.model_path))

    validation_predictions = with_positive_probability(model.transform(validation))
    sweep = threshold_sweep(
        validation_predictions,
        label_column=config["prediction"]["label_column"],
        score_column="positive_probability",
        thresholds=config["evaluation"]["probability_thresholds"],
    )
    selected = select_threshold(sweep, config["evaluation"]["threshold_metric"])

    # Test is touched only after the validation threshold has been fixed.
    test_predictions = with_positive_probability(model.transform(test))
    test_metrics = auc_metrics(test_predictions, label_column=config["prediction"]["label_column"])
    test_metrics.update(
        threshold_sweep(
            test_predictions,
            label_column=config["prediction"]["label_column"],
            score_column="positive_probability",
            thresholds=[selected["threshold"]],
        )[0]
    )
    test_metrics["false_alerts_per_machine_hour"] = false_alerts_per_machine_hour(
        test_predictions,
        label_column=config["prediction"]["label_column"],
        score_column="positive_probability",
        threshold=selected["threshold"],
    )
    result = {
        "selected_on": "validation",
        "selected_threshold": selected["threshold"],
        "validation_threshold_sweep": sweep,
        "test_metrics": test_metrics,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, indent=2, sort_keys=True))
    spark.stop()


if __name__ == "__main__":
    main()
