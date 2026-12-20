#!/usr/bin/env python3
"""Phase 5, step 2: train the candidates and compare them on validation (day 6).

Run 05a_prepare_training_sample.py first, then, detached, with the log in a file:
    docker compose exec -d notebook sh -c "python src/pipelines/05_train_compare_models.py > reports/ml/05_train.log 2>&1"

Candidates, all on the same split and the same metrics:
  rules                3 rule baselines of config/modeling.yaml (no training): the score to beat
  logistic_regression  Spark MLlib, standardized features
  random_forest        Spark MLlib
  gbt                  Spark MLlib gradient-boosted trees

Each model is fitted on the training sample of 05a (days 0-5) with inverse-frequency class
weights (about 3 % of the rows are overloads). Its probability threshold is chosen on
validation (config ``evaluation.threshold_metric``, F1). Day 7 (test) is never read here:
05b_evaluate_test.py evaluates the selected model on it, once.

Every candidate is one MLflow run of the experiment ``project.experiment_name``, tagged with
the comparison id of 05a: parameters, validation metrics (``val_*``), metrics by threshold and
the PR curve as charts, threshold sweep, feature importances. The fitted pipelines are saved
to models/phase5/<model> for 05b.

A candidate already in reports/ml/05_validation_results.json for the same comparison is
skipped: after a crash, run the same command again. ``--force`` retrains.

``--round r2`` trains the models of ``training.rounds.r2`` on the sample of
``05a --round r2``; reports go to reports/ml/r2/, models to models/phase5/r2/, and the
MLflow runs are named ``<run>-r2`` and tagged ``round=r2``. The baseline is untouched.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.silver import read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402
from ml.config import load_modeling_config, model_feature_columns  # noqa: E402
from ml.feature_pipeline import add_balanced_class_weights  # noqa: E402
from ml.rounds import resolve_round  # noqa: E402
from ml.score_histogram import evaluate_histogram  # noqa: E402
from ml.training import (  # noqa: E402
    ML_SPARK_CONF,
    ESTIMATORS,
    RULES,
    build_candidate_pipeline,
    curve_series,
    feature_names,
    feature_weights,
    json_safe,
    log_series,
    model_histogram,
    prepared_split,
    rule_description,
    rule_histograms,
    split_metrics,
)

# Set by main() from the round.
REPORT_DIR = PROJECT_ROOT / "reports/ml"
MODEL_DIR = PROJECT_ROOT / "models/phase5"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config/modeling.yaml")
    parser.add_argument("--round", default=None, help="named round of training.rounds (default: baseline)")
    parser.add_argument("--candidates", default=None,
                        help="comma-separated subset of 'rules' and the round's models (default: all)")
    parser.add_argument("--eval-fraction", type=float, default=None,
                        help="share of the validation rows scored (default: training.eval_fraction)")
    parser.add_argument("--force", action="store_true", help="retrain candidates already in the results")
    args = parser.parse_args()
    if args.candidates is not None:
        args.candidates = [c.strip() for c in args.candidates.split(",") if c.strip()]
    return args


def setup_mlflow(config: dict):
    import mlflow
    from mlflow.tracking import MlflowClient

    uri = os.environ.get("MLFLOW_TRACKING_URI", config["mlflow"]["tracking_uri"])
    mlflow.set_tracking_uri(uri)
    experiment = mlflow.set_experiment(config["project"]["experiment_name"])  # fails early if MLflow is down
    print(f"[05] MLflow {uri}, experiment {experiment.name} (id {experiment.experiment_id})", flush=True)
    return mlflow, MlflowClient()


def load_results(path: Path, comparison_id: str) -> dict:
    if path.exists():
        results = json.loads(path.read_text())
        if results.get("comparison_id") == comparison_id:
            return results
        print(f"[05] {path.name} belongs to comparison {results.get('comparison_id')}: starting a new one", flush=True)
    return {"comparison_id": comparison_id, "candidates": {}}


def save_results(path: Path, results: dict) -> None:
    results["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
    path.write_text(json.dumps(json_safe(results), indent=2) + "\n")


def common_tags(sample: dict, candidate_type: str) -> dict:
    return {
        "phase": "5",
        "round": sample.get("round", "baseline"),
        "comparison_id": sample["comparison_id"],
        "candidate_type": candidate_type,
        "target": "will_cpu_overload_next_5m",
    }


def common_params(config: dict, sample: dict, eval_fraction: float) -> dict:
    return {
        "gold_table": sample["gold_table"],
        "gold_version": sample["gold_version"],
        "train_sample_table": sample["sample_table"],
        "train_sample_version": sample["sample_version"],
        "train_sample_fraction": sample["fraction"],
        "train_rows": sample["rows"],
        "train_positive_rate_pct": sample["positive_rate_pct"],
        "validation_eval_fraction": eval_fraction,
        "threshold_metric": config["evaluation"]["threshold_metric"],
        "seed": sample["seed"],
    }


def log_artifacts(mlflow, evaluation: dict, histogram: dict, extra: dict | None = None) -> None:
    mlflow.log_dict(json_safe(evaluation["sweep"]), "validation/threshold_sweep.json")
    mlflow.log_dict(json_safe(evaluation["summary"]["pr_curve"]), "validation/pr_curve.json")
    mlflow.log_dict({f"{b}:{label}": n for (b, label), n in sorted(histogram.items())},
                    "validation/score_histogram.json")
    for name, payload in (extra or {}).items():
        mlflow.log_dict(json_safe(payload), name)


def result_entry(run_id: str, run_name: str, candidate_type: str, evaluation: dict, **extra) -> dict:
    return {
        "run_id": run_id,
        "run_name": run_name,
        "candidate_type": candidate_type,
        "threshold": evaluation["chosen"]["threshold"],
        "validation": {**evaluation["chosen"], **{k: v for k, v in evaluation["summary"].items() if k != "pr_curve"}},
        **extra,
    }


def run_rules(spark_frame, config, sample, eval_fraction, mlflow, client, results) -> None:
    started = time.time()
    histograms = rule_histograms(spark_frame, config)
    seconds = time.time() - started
    print(f"[05] rules scored on validation in {seconds:.0f} s", flush=True)
    for rule, rule_run_name in RULES.items():
        run_name = rule_run_name + suffix(sample)
        # A rule is a 0/1 alert: its only threshold is 0.5, nothing is tuned.
        evaluation = evaluate_histogram(
            histograms[rule], [0.5], seconds_per_row=config["training"]["seconds_per_row"], fixed_threshold=0.5
        )
        with mlflow.start_run(run_name=run_name, tags=common_tags(sample, "rule")) as run:
            mlflow.log_params({**common_params(config, sample, eval_fraction),
                               "model_name": rule, "rule": rule_description(rule, config)})
            mlflow.log_metrics({**split_metrics("val", evaluation), "score_seconds": seconds})
            log_series(client, run.info.run_id, curve_series("val", evaluation, sweep=False))
            log_artifacts(mlflow, evaluation, histograms[rule])
        results["candidates"][rule] = result_entry(
            run.info.run_id, run_name, "rule", evaluation, rule=rule_description(rule, config)
        )
        print_line(rule, results["candidates"][rule])


def suffix(sample: dict) -> str:
    name = sample.get("round", "baseline")
    return "" if name == "baseline" else f"-{name}"


def run_model(name, spec, train, validation, config, sample, eval_fraction, mlflow, client, results) -> None:
    run_name = spec.get("run_name", name) + suffix(sample)
    pipeline = build_candidate_pipeline(name, config, sample["seed"], spec)
    with mlflow.start_run(run_name=run_name, tags=common_tags(sample, "model")) as run:
        mlflow.log_params({
            **common_params(config, sample, eval_fraction),
            "model_name": name,
            "algorithm": ESTIMATORS[spec["algorithm"]].__name__,
            "scale_features": bool(spec.get("scale_features")),
            "class_weighting": config["class_weighting"]["enabled"],
            "feature_count": len(model_feature_columns(config)),
            **{f"hp_{key}": value for key, value in spec.get("params", {}).items()},
        })
        print(f"[05] {name}: fitting on {sample['rows']:,} rows", flush=True)
        started = time.time()
        model = pipeline.fit(train)
        train_seconds = time.time() - started
        print(f"[05] {name}: fitted in {train_seconds:.0f} s, scoring validation", flush=True)

        model_path = MODEL_DIR / name
        model.write().overwrite().save(f"file://{model_path}")

        started = time.time()
        histogram = model_histogram(model, validation, config)
        score_seconds = time.time() - started
        evaluation = evaluate_histogram(
            histogram,
            config["evaluation"]["probability_thresholds"],
            seconds_per_row=config["training"]["seconds_per_row"],
            threshold_metric=config["evaluation"]["threshold_metric"],
        )
        importances = feature_weights(model, feature_names(model, train))
        mlflow.log_metrics({**split_metrics("val", evaluation),
                            "train_seconds": train_seconds, "score_seconds": score_seconds})
        log_series(client, run.info.run_id, curve_series("val", evaluation, sweep=True))
        log_artifacts(mlflow, evaluation, histogram, {"model/feature_importances.json": importances})
        mlflow.set_tag("model_path", str(model_path.relative_to(PROJECT_ROOT)))

    results["candidates"][name] = result_entry(
        run.info.run_id, run_name, "model", evaluation,
        model_path=str(model_path.relative_to(PROJECT_ROOT)),
        train_seconds=train_seconds, score_seconds=score_seconds,
        top_features=dict(list(importances.items())[:10]),
    )
    print_line(name, results["candidates"][name])


def print_line(name: str, entry: dict) -> None:
    v = entry["validation"]
    print(
        f"[05] {name:<22} PR-AUC {v['pr_auc']:.4f}  precision {v['precision']:.4f}  recall {v['recall']:.4f}  "
        f"F1 {v['f1']:.4f}  false alerts/machine-h {v['false_alerts_per_machine_hour']:.2f}  "
        f"(threshold {entry['threshold']})",
        flush=True,
    )


def write_comparison(results: dict, config: dict) -> None:
    metric = config["training"]["selection_metric"]
    rows = sorted(results["candidates"].items(), key=lambda kv: kv[1]["validation"][metric], reverse=True)
    lines = [
        f"# Phase 5 : comparaison sur la validation (jour 6), tour `{results['sample'].get('round', 'baseline')}`, "
        f"comparaison `{results['comparison_id']}`",
        "",
        f"Classement par {metric} au seuil choisi sur la validation. Le test (jour 7) n'a pas été lu.",
        "",
        "| Candidat | Type | Seuil | PR-AUC | Précision | Rappel | F1 | Fausses alertes / machine-heure |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for name, e in rows:
        v = e["validation"]
        lines.append(
            f"| {e['run_name']} | {'règle' if e['candidate_type'] == 'rule' else 'modèle'} | {e['threshold']:.2f} | "
            f"{v['pr_auc']:.4f} | {v['precision']:.4f} | {v['recall']:.4f} | {v['f1']:.4f} | "
            f"{v['false_alerts_per_machine_hour']:.2f} |"
        )
    (REPORT_DIR / "05_comparison.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)


def main() -> None:
    global REPORT_DIR, MODEL_DIR
    args = parse_args()
    config = load_modeling_config(args.config)
    layout = resolve_round(config, args.round)
    REPORT_DIR, MODEL_DIR = layout.report_dir, layout.model_dir
    candidates = args.candidates or ["rules", *layout.models]
    unknown = sorted(set(candidates) - {"rules", *layout.models})
    if unknown:
        raise SystemExit(f"[05] unknown candidates {unknown}; round {layout.name} has rules, {list(layout.models)}")
    sample_report = REPORT_DIR / "05a_train_sample.json"
    if not sample_report.exists():
        raise SystemExit(f"[05] run 05a_prepare_training_sample.py for round {layout.name} first ({sample_report})")
    sample = json.loads(sample_report.read_text())
    eval_fraction = args.eval_fraction if args.eval_fraction is not None else config["training"]["eval_fraction"]

    mlflow, client = setup_mlflow(config)
    results_path = REPORT_DIR / "05_validation_results.json"
    results = load_results(results_path, sample["comparison_id"])
    results.update({"eval_fraction": eval_fraction, "sample": sample})

    spark = build_spark_session("cloudopt-05-train-compare", ML_SPARK_CONF)
    spark.sparkContext.setLogLevel("WARN")
    # The same Gold version as the sample: validation cannot drift between candidates.
    gold = read_delta(spark, sample["gold_table"], sample["gold_version"])
    validation = prepared_split(gold, config, "validation", eval_fraction, sample["seed"])

    todo = []
    for candidate in candidates:
        done = set(RULES) <= set(results["candidates"]) if candidate == "rules" else candidate in results["candidates"]
        if done and not args.force:
            print(f"[05] {candidate}: already in {results_path.name}, skipped (--force to redo)", flush=True)
        else:
            todo.append(candidate)

    train = None
    if any(c != "rules" for c in todo):
        train = read_delta(spark, sample["sample_table"], sample["sample_version"])
        if config["class_weighting"]["enabled"]:
            train = add_balanced_class_weights(train, config)
        train = train.persist(StorageLevel.DISK_ONLY)

    for candidate in todo:
        if candidate == "rules":
            run_rules(validation, config, sample, eval_fraction, mlflow, client, results)
        else:
            run_model(candidate, layout.models[candidate], train, validation, config, sample, eval_fraction, mlflow, client, results)
        save_results(results_path, results)

    if train is not None:
        train.unpersist()
    write_comparison(results, config)
    spark.stop()


if __name__ == "__main__":
    main()
