#!/usr/bin/env python3
"""Phase 5, step 3: final evaluation on the test day (7), once, and model registration.

    docker compose exec -d notebook sh -c "python src/pipelines/05b_evaluate_test.py > reports/ml/05b_test.log 2>&1"

Reads reports/ml/05_validation_results.json and keeps, without looking at the test:
  * the best model on validation (``training.selection_metric``, F1, then PR-AUC);
  * the best rule baseline on validation, the reference to beat.
Both are scored on day 7 at the threshold frozen on validation. The test metrics
(``test_*``) are added to their own MLflow runs, so the MLflow comparison shows validation
and test side by side. The model is then logged to MLflow and registered as
``mlflow.registered_model_name`` with the alias ``mlflow.champion_alias``.

The test is evaluated once per comparison: if reports/ml/05b_test_evaluation.json already
holds this comparison, the script stops (``--force`` to override, knowingly).

``--round r2`` evaluates the round r2 (reports/ml/r2/). Its model is registered under the
same name with the alias ``@r2``; ``--promote`` also moves ``@champion`` to it. Every MLflow
run of the comparison is tagged with its round.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import PipelineModel

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.silver import read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402
from ml.config import load_modeling_config  # noqa: E402
from ml.rounds import resolve_round  # noqa: E402
from ml.score_histogram import evaluate_histogram  # noqa: E402
from ml.training import (  # noqa: E402
    ML_SPARK_CONF,
    curve_series,
    json_safe,
    log_series,
    model_histogram,
    prepared_split,
    rule_histograms,
    split_metrics,
)



def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config/modeling.yaml")
    parser.add_argument("--round", default=None, help="named round of training.rounds (default: baseline)")
    parser.add_argument("--promote", action="store_true", help="also give this round's model the @champion alias")
    parser.add_argument("--force", action="store_true", help="evaluate the test again for this comparison")
    parser.add_argument("--no-register", action="store_true", help="do not register the model in MLflow")
    parser.add_argument("--if-needed", action="store_true",
                        help="exit 0 (instead of 1) when the test was already evaluated: for Airflow re-runs")
    return parser.parse_args()


def best(candidates: dict, candidate_type: str, metric: str) -> tuple[str, dict]:
    pool = {k: v for k, v in candidates.items() if v["candidate_type"] == candidate_type}
    if not pool:
        raise SystemExit(f"[05b] no {candidate_type} in the validation results: run 05 first")
    return max(pool.items(), key=lambda kv: (kv[1]["validation"][metric], kv[1]["validation"]["pr_auc"]))


def main() -> None:
    args = parse_args()
    config = load_modeling_config(args.config)
    layout = resolve_round(config, args.round)
    REPORT_DIR = layout.report_dir
    results = json.loads((REPORT_DIR / "05_validation_results.json").read_text())
    sample = results["sample"]
    output = REPORT_DIR / "05b_test_evaluation.json"
    if output.exists() and not args.force:
        previous = json.loads(output.read_text())
        if previous.get("comparison_id") == results["comparison_id"]:
            if args.if_needed:
                print(f"[05b] test already evaluated for {results['comparison_id']}: nothing to do", flush=True)
                return
            raise SystemExit(f"[05b] the test was already evaluated for {results['comparison_id']}: see {output}")

    metric = config["training"]["selection_metric"]
    model_name, model_entry = best(results["candidates"], "model", metric)
    rule_name, rule_entry = best(results["candidates"], "rule", metric)
    print(f"[05b] chosen on validation: model {model_name} (threshold {model_entry['threshold']}), "
          f"reference rule {rule_name}", flush=True)

    import mlflow
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", config["mlflow"]["tracking_uri"]))
    mlflow.set_experiment(config["project"]["experiment_name"])
    client = MlflowClient()
    experiment = mlflow.get_experiment_by_name(config["project"]["experiment_name"])
    for run in client.search_runs([experiment.experiment_id],
                                  f"tags.comparison_id = '{results['comparison_id']}'", max_results=500):
        client.set_tag(run.info.run_id, "round", layout.name)

    spark = build_spark_session("cloudopt-05b-evaluate-test", ML_SPARK_CONF)
    spark.sparkContext.setLogLevel("WARN")
    gold = read_delta(spark, sample["gold_table"], sample["gold_version"])
    test = prepared_split(gold, config, "test", 1.0, sample["seed"])
    seconds_per_row = config["training"]["seconds_per_row"]

    started = time.time()
    rule_eval = evaluate_histogram(
        rule_histograms(test, config, [rule_name])[rule_name], [0.5],
        seconds_per_row=seconds_per_row, fixed_threshold=0.5,
    )
    print(f"[05b] rule scored on test in {time.time() - started:.0f} s", flush=True)

    model = PipelineModel.load(f"file://{PROJECT_ROOT / model_entry['model_path']}")
    started = time.time()
    model_eval = evaluate_histogram(
        model_histogram(model, test, config), [model_entry["threshold"]],
        seconds_per_row=seconds_per_row, fixed_threshold=model_entry["threshold"],
    )
    print(f"[05b] model scored on test in {time.time() - started:.0f} s", flush=True)

    for entry, evaluation in ((rule_entry, rule_eval), (model_entry, model_eval)):
        with mlflow.start_run(run_id=entry["run_id"]):
            mlflow.log_metrics(split_metrics("test", evaluation))
            log_series(client, entry["run_id"], curve_series("test", evaluation, sweep=False))
            mlflow.log_dict(json_safe(evaluation["summary"]["pr_curve"]), "test/pr_curve.json")
            mlflow.set_tags({"evaluated_on_test": "true",
                             "selected": "champion" if entry is model_entry else "reference_rule"})

    registered = None
    if not args.no_register:
        import mlflow.spark

        name = config["mlflow"]["registered_model_name"]
        with mlflow.start_run(run_id=model_entry["run_id"]):
            info = mlflow.spark.log_model(
                model, "model", registered_model_name=name,
                pip_requirements=["pyspark==4.2.0"],
            )
        version = info.registered_model_version
        aliases = [layout.alias]
        if args.promote and layout.alias != config["mlflow"]["champion_alias"]:
            aliases.append(config["mlflow"]["champion_alias"])
        for alias in aliases:
            client.set_registered_model_alias(name, alias, str(version))
        client.set_model_version_tag(name, str(version), "threshold", str(model_entry["threshold"]))
        client.set_model_version_tag(name, str(version), "comparison_id", results["comparison_id"])
        client.set_model_version_tag(name, str(version), "round", layout.name)
        registered = {"name": name, "version": version, "aliases": aliases}
        print(f"[05b] registered {name} version {version} as " + ", ".join(f"@{a}" for a in aliases), flush=True)

    def flat(e):
        return {**e["chosen"], **{k: v for k, v in e["summary"].items() if k != "pr_curve"}}

    report = {
        "comparison_id": results["comparison_id"],
        "round": layout.name,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "selection_metric": metric,
        "model": {"name": model_name, "run_id": model_entry["run_id"], "threshold": model_entry["threshold"],
                  "validation": model_entry["validation"], "test": flat(model_eval)},
        "reference_rule": {"name": rule_name, "rule": rule_entry.get("rule"), "run_id": rule_entry["run_id"],
                           "validation": rule_entry["validation"], "test": flat(rule_eval)},
        "registered_model": registered,
    }
    output.write_text(json.dumps(json_safe(report), indent=2) + "\n")

    lines = ["| Candidat | Split | PR-AUC | Précision | Rappel | F1 | Fausses alertes / machine-heure |",
             "|---|---|---:|---:|---:|---:|---:|"]
    for label, part in (("modèle " + model_name, report["model"]), ("règle " + rule_name, report["reference_rule"])):
        for split in ("validation", "test"):
            v = part[split]
            lines.append(f"| {label} | {split} | {v['pr_auc']:.4f} | {v['precision']:.4f} | {v['recall']:.4f} | "
                         f"{v['f1']:.4f} | {v['false_alerts_per_machine_hour']:.2f} |")
    (REPORT_DIR / "05b_test_evaluation.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
