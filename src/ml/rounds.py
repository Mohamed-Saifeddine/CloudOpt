"""Training rounds of phase 5: each one has its own sample, reports, models and MLflow names.

The default round, ``baseline``, is the first comparison (``training.models``, sample
``training.sample_table``, reports in reports/ml, models in models/phase5, alias
``@champion``). A named round (``training.rounds.<name>`` in config/modeling.yaml) never
overwrites it: sample ``<sample_table>_<name>``, reports in reports/ml/<name>, models in
models/phase5/<name>, MLflow runs named ``<run>-<name>`` and tagged ``round=<name>``,
registered with the alias ``@<name>``.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ml.config import PROJECT_ROOT

BASELINE = "baseline"
ALGORITHMS = ("logistic_regression", "random_forest", "gbt")


@dataclass(frozen=True)
class Round:
    name: str
    report_dir: Path
    model_dir: Path
    sample_table: str
    train_sample_fraction: float
    models: dict[str, dict[str, Any]]
    run_suffix: str
    alias: str


def resolve_round(config: dict[str, Any], name: str | None) -> Round:
    training = config["training"]
    if not name or name == BASELINE:
        models = {key: {**spec, "algorithm": key} for key, spec in training["models"].items()}
        return Round(
            name=BASELINE,
            report_dir=PROJECT_ROOT / "reports/ml",
            model_dir=PROJECT_ROOT / "models/phase5",
            sample_table=training["sample_table"],
            train_sample_fraction=training["train_sample_fraction"],
            models=_checked(models),
            run_suffix="",
            alias=config["mlflow"]["champion_alias"],
        )
    rounds = training.get("rounds", {})
    if name not in rounds:
        raise ValueError(f"Unknown round {name!r}; config/modeling.yaml defines {sorted(rounds) + [BASELINE]}")
    spec = rounds[name]
    return Round(
        name=name,
        report_dir=PROJECT_ROOT / "reports/ml" / name,
        model_dir=PROJECT_ROOT / "models/phase5" / name,
        sample_table=f"{training['sample_table']}_{name}",
        train_sample_fraction=spec.get("train_sample_fraction", training["train_sample_fraction"]),
        models=_checked(spec["models"]),
        run_suffix=f"-{name}",
        alias=name,
    )


def _checked(models: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    for key, spec in models.items():
        if key == "rules":
            raise ValueError("'rules' is reserved for the rule baselines")
        if spec.get("algorithm") not in ALGORITHMS:
            raise ValueError(f"Model {key}: algorithm must be one of {ALGORITHMS}, got {spec.get('algorithm')!r}")
    return models
