"""Leakage-safe Spark ML feature preparation; this module does not train models."""

from __future__ import annotations

from typing import Any

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, functions as F

from ml.config import forbidden_feature_matches, model_feature_columns


def require_columns(df: DataFrame, columns: list[str]) -> None:
    missing = sorted(set(columns) - set(df.columns))
    if missing:
        raise ValueError(f"Gold dataset is missing required columns: {missing}")


def assert_no_target_leakage(config: dict[str, Any]) -> None:
    matches = forbidden_feature_matches(config)
    if matches:
        raise ValueError(f"Target leakage or forbidden features detected: {matches}")


def prepare_ml_frame(df: DataFrame, config: dict[str, Any]) -> DataFrame:
    """Select and cast model inputs while retaining identifiers for evaluation."""
    assert_no_target_leakage(config)
    target = config["prediction"]["target"]
    split_column = config["splits"]["column"]
    required = model_feature_columns(config) + config["identifiers"] + [target, split_column]
    require_columns(df, required)

    prepared = df
    for column in config["numeric_features"]:
        prepared = prepared.withColumn(column, F.col(column).cast("double"))
    # A missing flag means the condition was not observed: 0, never NaN in the vector.
    for column in config["boolean_features"]:
        prepared = prepared.withColumn(column, F.coalesce(F.col(column).cast("double"), F.lit(0.0)))
    for column in config["categorical_features"]:
        prepared = prepared.withColumn(column, F.coalesce(F.col(column).cast("string"), F.lit("unknown")))
    prepared = prepared.withColumn(config["prediction"]["label_column"], F.col(target).cast("double"))

    selected = (
        config["identifiers"]
        + [split_column, target, config["prediction"]["label_column"]]
        + model_feature_columns(config)
    )
    return prepared.select(*dict.fromkeys(selected))


def cast_model_inputs(df: DataFrame, config: dict[str, Any]) -> DataFrame:
    """The casts of ``prepare_ml_frame`` without the target: used to score live rows.

    Every other column is kept, so the caller can carry identifiers and context along.
    """
    assert_no_target_leakage(config)
    require_columns(df, model_feature_columns(config))
    prepared = df
    for column in config["numeric_features"]:
        prepared = prepared.withColumn(column, F.col(column).cast("double"))
    for column in config["boolean_features"]:
        prepared = prepared.withColumn(column, F.coalesce(F.col(column).cast("double"), F.lit(0.0)))
    for column in config["categorical_features"]:
        prepared = prepared.withColumn(column, F.coalesce(F.col(column).cast("string"), F.lit("unknown")))
    return prepared


def add_balanced_class_weights(df: DataFrame, config: dict[str, Any]) -> DataFrame:
    """Add inverse-frequency binary class weights; called only during future training."""
    label = config["prediction"]["label_column"]
    weight_column = config["class_weighting"]["output_column"]
    counts = {int(row[label]): int(row["count"]) for row in df.groupBy(label).count().collect()}
    if set(counts) != {0, 1}:
        raise ValueError(f"Training labels must contain 0 and 1, found {counts}")
    total = counts[0] + counts[1]
    negative_weight = total / (2.0 * counts[0])
    positive_weight = total / (2.0 * counts[1])
    return df.withColumn(
        weight_column,
        F.when(F.col(label) == 1.0, F.lit(positive_weight)).otherwise(F.lit(negative_weight)),
    )


def build_preprocessing_pipeline(config: dict[str, Any], *, scale_features: bool) -> Pipeline:
    """Build unfitted Spark preprocessing stages for later model training."""
    assert_no_target_leakage(config)
    numeric = config["numeric_features"]
    booleans = config["boolean_features"]
    categoricals = config["categorical_features"]

    imputed = [f"{column}__imputed" for column in numeric]
    indexed = [f"{column}__index" for column in categoricals]
    encoded = [f"{column}__ohe" for column in categoricals]

    stages = [Imputer(strategy="median", inputCols=numeric, outputCols=imputed)]
    stages.extend(
        StringIndexer(inputCol=column, outputCol=index, handleInvalid="keep")
        for column, index in zip(categoricals, indexed)
    )
    if categoricals:
        stages.append(OneHotEncoder(inputCols=indexed, outputCols=encoded, handleInvalid="keep"))

    assembler_output = "assembled_features" if scale_features else "features"
    stages.append(
        VectorAssembler(
            inputCols=imputed + booleans + encoded,
            outputCol=assembler_output,
            handleInvalid="keep",
        )
    )
    if scale_features:
        stages.append(
            StandardScaler(
                inputCol="assembled_features", outputCol="features", withMean=False, withStd=True
            )
        )
    return Pipeline(stages=stages)
