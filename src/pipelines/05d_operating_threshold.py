#!/usr/bin/env python3
"""Phase 5, step 5: an operating threshold that caps the false alerts of the champion.

    docker compose exec notebook python src/pipelines/05d_operating_threshold.py --max-false-alerts 2

The champion's ``threshold`` tag maximises F1 on validation (0.9 for r2), which still
raises about 4 false alerts per machine-hour. In operation a budget is easier to defend:
this script picks, **on validation only** (day 6), the lowest threshold whose false
alerts per machine-hour stay within ``--max-false-alerts``, i.e. the highest recall under
that budget. The test day (7) is then read once at the frozen threshold, and the F1
threshold is shown beside it on both days.

The threshold is stored on the model version as the tag ``operating_threshold`` (the F1
``threshold`` tag is kept); ``06c_stream_predict.py --threshold-tag operating_threshold``
uses it. Writes reports/ml/05d_operating_threshold.json and .md.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.silver import read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402
from ml.config import load_modeling_config  # noqa: E402
from ml.rounds import resolve_round  # noqa: E402
from ml.score_histogram import budget_threshold, confusion_at, curves  # noqa: E402
from ml.training import ML_SPARK_CONF, model_histogram, prepared_split  # noqa: E402

KEYS = ("threshold", "precision", "recall", "f1", "false_alerts_per_machine_hour", "alert_rate", "tp", "fp", "fn")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config/modeling.yaml")
    parser.add_argument("--alias", default=None, help="model alias (default: mlflow.champion_alias)")
    parser.add_argument("--max-false-alerts", type=float, default=2.0, help="per machine-hour (default: %(default)s)")
    parser.add_argument("--report", type=Path, default=PROJECT_ROOT / "reports/ml/05d_operating_threshold.json")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = load_modeling_config(args.config)
    alias = args.alias or config["mlflow"]["champion_alias"]
    seconds_per_row = config["training"]["seconds_per_row"]

    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", config["mlflow"]["tracking_uri"]))
    client = MlflowClient()
    name = config["mlflow"]["registered_model_name"]
    version = client.get_model_version_by_alias(name, alias)
    f1_threshold = float(version.tags["threshold"])
    layout = resolve_round(config, version.tags.get("round"))
    sample = json.loads((layout.report_dir / "05_validation_results.json").read_text())["sample"]

    spark = build_spark_session("cloudopt-05d-operating-threshold", ML_SPARK_CONF)
    spark.sparkContext.setLogLevel("WARN")
    model = mlflow.spark.load_model(f"models:/{name}/{version.version}", dfs_tmpdir=str(PROJECT_ROOT / "tmp/mlflow"))
    gold = read_delta(spark, sample["gold_table"], sample["gold_version"])

    started = time.time()
    validation = model_histogram(model, prepared_split(gold, config, "validation", 1.0, sample["seed"]), config)
    print(f"[05d] validation scored in {time.time() - started:.0f} s", flush=True)
    operating = budget_threshold(validation, args.max_false_alerts, seconds_per_row=seconds_per_row)
    print(f"[05d] operating threshold {operating['threshold']:.3f} chosen on validation "
          f"({operating['false_alerts_per_machine_hour']:.2f} false alerts / machine-hour)", flush=True)

    started = time.time()
    test = model_histogram(model, prepared_split(gold, config, "test", 1.0, sample["seed"]), config)
    print(f"[05d] test scored in {time.time() - started:.0f} s", flush=True)

    def point(histogram, threshold):
        c = confusion_at(histogram, threshold, seconds_per_row=seconds_per_row)
        return {k: c[k] for k in KEYS}

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "registered_model": name,
        "version": int(version.version),
        "alias": alias,
        "budget_false_alerts_per_machine_hour": args.max_false_alerts,
        "chosen_on": "validation (day 6)",
        "operating_threshold": operating["threshold"],
        "f1_threshold": f1_threshold,
        "validation": {"f1_threshold": point(validation, f1_threshold),
                       "operating_threshold": point(validation, operating["threshold"]),
                       "pr_auc": curves(validation)["pr_auc"]},
        "test": {"f1_threshold": point(test, f1_threshold),
                 "operating_threshold": point(test, operating["threshold"]),
                 "pr_auc": curves(test)["pr_auc"]},
    }
    client.set_model_version_tag(name, str(version.version), "operating_threshold", f"{operating['threshold']:.3f}")
    client.set_model_version_tag(name, str(version.version), "operating_threshold_budget",
                                 f"{args.max_false_alerts:g} false alerts / machine-hour (validation)")
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")

    rows = ["| Jour | Seuil | Précision | Rappel | F1 | Fausses alertes / machine-heure |",
            "|---|---:|---:|---:|---:|---:|"]
    for split in ("validation", "test"):
        for label in ("f1_threshold", "operating_threshold"):
            p = report[split][label]
            kind = "F1 max" if label == "f1_threshold" else f"budget {args.max_false_alerts:g}"
            rows.append(f"| {split} | {p['threshold']:.3f} ({kind}) | {p['precision']:.4f} | {p['recall']:.4f} | "
                        f"{p['f1']:.4f} | {p['false_alerts_per_machine_hour']:.2f} |")
    args.report.with_suffix(".md").write_text("\n".join(rows) + "\n")
    print("\n".join(rows), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
