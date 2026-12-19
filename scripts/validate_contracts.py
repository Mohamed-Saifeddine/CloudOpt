#!/usr/bin/env python3
"""Validate the structure and cross-references of CloudOpt YAML contracts."""

from __future__ import annotations

import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ml.config import load_modeling_config, model_feature_columns  # noqa: E402


def main() -> None:
    contract_paths = sorted((ROOT / "contracts").glob("*.yaml"))
    if not contract_paths:
        raise ValueError("No data contracts found")
    contracts = []
    for path in contract_paths:
        contract = yaml.safe_load(path.read_text())
        for field in ("name", "version", "description", "storage"):
            if field not in contract:
                raise ValueError(f"{path}: missing {field}")
        contracts.append(contract)

    config = load_modeling_config(ROOT / "config/modeling.yaml")
    gold = next(contract for contract in contracts if contract["name"] == "gold_overload_features")
    forbidden = set(gold["forbidden_model_features"])
    overlap = forbidden & set(model_feature_columns(config))
    if overlap:
        raise ValueError(f"Gold forbidden features configured as model inputs: {sorted(overlap)}")
    if gold["target"]["name"] != config["prediction"]["target"]:
        raise ValueError("Gold target differs from modeling target")
    print(f"Validated {len(contracts)} contracts and modeling cross-references")


if __name__ == "__main__":
    main()
