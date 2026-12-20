#!/usr/bin/env python3
"""Phase 5, step 4: give @champion to a round's model if it beats the current champion.

    docker compose exec notebook python src/pipelines/05c_promote_champion.py --round r2

Compares, in the MLflow Model Registry, the version holding the round's alias (``@r2``)
with the version holding ``@champion``, on the validation metric used to choose models
(``training.selection_metric``, F1 at each model's own threshold, then PR-AUC). Every
round is validated on the same full day 6, so the comparison is fair; the test day is
shown, never used to decide. The alias moves only if the candidate is strictly better.

Writes reports/ml/05c_promotion.json (both versions, their metrics and the decision).
No Spark here.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from ml.config import load_modeling_config  # noqa: E402
from ml.rounds import resolve_round  # noqa: E402

SHOWN = ("val_f1", "val_pr_auc", "val_precision", "val_recall", "val_false_alerts_per_machine_hour",
         "test_f1", "test_pr_auc", "test_precision", "test_recall", "test_false_alerts_per_machine_hour")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config/modeling.yaml")
    parser.add_argument("--round", required=True, help="named round whose @alias is the candidate")
    parser.add_argument("--dry-run", action="store_true", help="compare only, move no alias")
    parser.add_argument("--report", type=Path, default=PROJECT_ROOT / "reports/ml/05c_promotion.json")
    return parser.parse_args()


def describe(client, name: str, alias: str | None = None, number: str | None = None) -> dict:
    version = (client.get_model_version_by_alias(name, alias) if alias
               else client.get_model_version(name, number))
    metrics = client.get_run(version.run_id).data.metrics
    return {
        "version": int(version.version),
        "run_id": version.run_id,
        "round": version.tags.get("round"),
        "promoted_at": version.tags.get("promoted_at"),
        "replaced_version": version.tags.get("replaced_version"),
        "threshold": float(version.tags["threshold"]),
        "metrics": {k: metrics.get(k) for k in SHOWN},
    }


def main() -> int:
    args = parse_args()
    config = load_modeling_config(args.config)
    layout = resolve_round(config, args.round)
    champion_alias = config["mlflow"]["champion_alias"]
    if layout.alias == champion_alias:
        raise SystemExit("--round must name a round other than the baseline")
    metric = f"val_{config['training']['selection_metric']}"

    import mlflow
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", config["mlflow"]["tracking_uri"]))
    client = MlflowClient()
    name = config["mlflow"]["registered_model_name"]
    champion = describe(client, name, champion_alias)
    candidate = describe(client, name, layout.alias)

    key = lambda d: (d["metrics"][metric] or 0.0, d["metrics"]["val_pr_auc"] or 0.0)  # noqa: E731
    if candidate["version"] == champion["version"]:
        decision = "already_champion"
    elif key(candidate) > key(champion):
        decision = "promoted"
    else:
        decision = "kept_champion"

    if decision == "promoted" and not args.dry_run:
        client.set_registered_model_alias(name, champion_alias, str(candidate["version"]))
        client.set_model_version_tag(name, str(candidate["version"]), "promoted_at",
                                     datetime.now(timezone.utc).isoformat())
        client.set_model_version_tag(name, str(candidate["version"]), "replaced_version", str(champion["version"]))
        # Keep the previous champion reachable.
        client.set_registered_model_alias(name, "previous_champion", str(champion["version"]))

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "registered_model": name,
        "selection_metric": metric,
        "champion_before": champion,
        "candidate": {**candidate, "alias": layout.alias},
        "decision": decision if not args.dry_run else f"{decision} (dry run)",
        "champion_after": candidate["version"] if decision == "promoted" and not args.dry_run else champion["version"],
    }
    # The last promotion, read back from the registry tags: a later run that keeps the
    # champion still reports which version it replaced and with which metrics.
    current = describe(client, name, champion_alias)
    if current["replaced_version"]:
        report["last_promotion"] = {
            "promoted_at": current["promoted_at"],
            "from": describe(client, name, number=current["replaced_version"]),
            "to": current,
        }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    fmt = lambda v: "n/a" if v is None else f"{v:.4f}"  # noqa: E731
    for label, d in (("@champion", champion), (f"@{layout.alias}", candidate)):
        m = d["metrics"]
        print(f"[05c] {label:<12} v{d['version']} ({d['round']})  val F1 {fmt(m['val_f1'])}  val PR-AUC "
              f"{fmt(m['val_pr_auc'])}  test F1 {fmt(m['test_f1'])}  test PR-AUC {fmt(m['test_pr_auc'])}", flush=True)
    print(f"[05c] decision: {report['decision']}; @{champion_alias} -> v{report['champion_after']}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
