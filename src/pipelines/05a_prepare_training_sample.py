#!/usr/bin/env python3
"""Phase 5, step 1: write the training sample of Gold (eligible rows of days 0-5).

    docker compose exec notebook python src/pipelines/05a_prepare_training_sample.py

Spark has 2 GB on 2 cores, so the models are fitted on a random sample of the
eligible train rows, not on the 156 M rows: ``training.train_sample_fraction`` of
config/modeling.yaml (0.005, about 780 000 rows), with the same seed every time.
The sample is written once, as Delta, to ``training.sample_table``; the four
candidates of 05_train_compare_models.py all read this same sample.

Memory: one train day at a time (partition pruning on trace_day), appended to the
sample, with no shuffle; Spark settings of ``ml.training.ML_SPARK_CONF``.

Validation (day 6) and test (day 7) are not sampled here: 05 and 05b score them in
full from Gold.

Report: reports/ml/05a_train_sample.json (Gold version, rows, overloads, comparison id).

``--round r2`` prepares a named round of config ``training.rounds`` instead: its own
fraction, sample table ``<sample_table>_r2`` and report reports/ml/r2/; the baseline
is left as it is.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.silver import latest_delta_version, read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402
from ml.config import load_modeling_config  # noqa: E402
from ml.rounds import resolve_round  # noqa: E402
from ml.training import ML_SPARK_CONF, prepared_split  # noqa: E402

TRAIN_DAYS = (0, 1, 2, 3, 4, 5)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config/modeling.yaml")
    parser.add_argument("--round", default=None, help="named round of training.rounds (default: baseline)")
    parser.add_argument("--fraction", type=float, default=None, help="default: the round's train_sample_fraction")
    parser.add_argument("--seed", type=int, default=None, help="default: training.seed")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = load_modeling_config(args.config)
    training = config["training"]
    layout = resolve_round(config, args.round)
    fraction = args.fraction if args.fraction is not None else layout.train_sample_fraction
    seed = args.seed if args.seed is not None else training["seed"]
    gold_table, sample_table = config["project"]["gold_table"], layout.sample_table
    report_path = layout.report_dir / "05a_train_sample.json"
    label = config["prediction"]["label_column"]

    started = time.time()
    spark = build_spark_session("cloudopt-05a-train-sample", ML_SPARK_CONF)
    spark.sparkContext.setLogLevel("WARN")

    gold_version = latest_delta_version(spark, gold_table)
    gold = read_delta(spark, gold_table, gold_version)
    print(f"[05a] round {layout.name}, {gold_table}@v{gold_version}: sample {fraction} of the eligible train rows, seed {seed}", flush=True)

    comparison_id = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6]
    metadata = json.dumps({"comparison_id": comparison_id, "gold_version": gold_version})
    for position, day in enumerate(TRAIN_DAYS):
        day_started = time.time()
        # One day per job; each day has its own seed so the days are sampled independently.
        rows_of_day = gold.filter(F.col("trace_day") == day)
        sample = prepared_split(rows_of_day, config, "train", fraction, seed + day)
        writer = sample.write.format("delta").option("userMetadata", metadata)
        if position == 0:
            writer = writer.mode("overwrite").option("overwriteSchema", "true")
        else:
            writer = writer.mode("append")
        writer.save(sample_table)
        print(f"[05a] day {day} sampled in {time.time() - day_started:.0f} s", flush=True)

    sample_version = latest_delta_version(spark, sample_table)
    written = read_delta(spark, sample_table, sample_version)
    counts = {int(r[label]): int(r["count"]) for r in written.groupBy(label).count().collect()}
    rows = sum(counts.values())
    if set(counts) != {0, 1}:
        raise SystemExit(f"[05a] the sample needs both classes, found {counts}: raise --fraction")

    report = {
        "comparison_id": comparison_id,
        "round": layout.name,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "gold_table": gold_table,
        "gold_version": gold_version,
        "sample_table": sample_table,
        "sample_version": sample_version,
        "fraction": fraction,
        "seed": seed,
        "rows": rows,
        "positives": counts[1],
        "positive_rate_pct": round(100.0 * counts[1] / rows, 4),
        "duration_seconds": round(time.time() - started),
    }
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
