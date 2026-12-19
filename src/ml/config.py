"""Load and validate the central CloudOpt modeling configuration."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config/modeling.yaml"


def load_modeling_config(path: str | Path | None = None) -> dict[str, Any]:
    config_path = Path(path) if path else DEFAULT_CONFIG_PATH
    config = yaml.safe_load(config_path.read_text())
    validate_modeling_config(config)
    config["_config_path"] = str(config_path.resolve())
    return config


def model_feature_columns(config: dict[str, Any]) -> list[str]:
    return (
        list(config["numeric_features"])
        + list(config["boolean_features"])
        + list(config["categorical_features"])
    )


def forbidden_feature_matches(config: dict[str, Any]) -> dict[str, list[str]]:
    features = model_feature_columns(config)
    explicit = set(config["excluded_features"])
    patterns = [re.compile(pattern, re.IGNORECASE) for pattern in config["forbidden_feature_patterns"]]
    matches: dict[str, list[str]] = {}
    for feature in features:
        reasons = []
        if feature in explicit:
            reasons.append("explicitly excluded")
        reasons.extend(f"matches {pattern.pattern}" for pattern in patterns if pattern.search(feature))
        if reasons:
            matches[feature] = reasons
    return matches


def validate_modeling_config(config: dict[str, Any]) -> None:
    required_sections = {
        "project", "prediction", "splits", "identifiers", "numeric_features",
        "boolean_features", "categorical_features", "excluded_features",
        "forbidden_feature_patterns", "evaluation", "mlflow",
    }
    missing = required_sections - set(config)
    if missing:
        raise ValueError(f"Missing modeling config sections: {sorted(missing)}")

    feature_groups = [
        config["numeric_features"], config["boolean_features"], config["categorical_features"]
    ]
    flattened = [column for group in feature_groups for column in group]
    duplicates = sorted({column for column in flattened if flattened.count(column) > 1})
    if duplicates:
        raise ValueError(f"Features present in multiple groups: {duplicates}")

    forbidden = forbidden_feature_matches(config)
    if forbidden:
        raise ValueError(f"Forbidden model features detected: {forbidden}")

    if config["prediction"]["target"] in flattened:
        raise ValueError("Target cannot be a model feature")
    if not 0 < config["prediction"]["minimum_history_coverage"] <= 1:
        raise ValueError("minimum_history_coverage must be in (0, 1]")
    if not 0 < config["prediction"]["minimum_future_coverage"] <= 1:
        raise ValueError("minimum_future_coverage must be in (0, 1]")
