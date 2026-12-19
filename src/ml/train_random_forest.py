#!/usr/bin/env python3
"""Train the CloudOpt Random Forest when explicitly executed."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from pyspark.ml.classification import RandomForestClassifier  # noqa: E402

from ml.train_common import run_training, training_parser  # noqa: E402


def estimator(config):
    return RandomForestClassifier(
        featuresCol="features",
        labelCol=config["prediction"]["label_column"],
        weightCol=config["class_weighting"]["output_column"],
        numTrees=200,
        maxDepth=12,
        featureSubsetStrategy="sqrt",
        seed=42,
    )


def main() -> None:
    args = training_parser(__doc__).parse_args()
    run_training(
        model_name="random-forest",
        estimator_factory=estimator,
        scale_features=False,
        args=args,
    )


if __name__ == "__main__":
    main()
