#!/usr/bin/env python3
"""Phase 6, step 4: check the streaming output against Gold, after a replay.

    docker compose exec notebook python src/pipelines/06d_evaluate_stream.py

Reads   PostgreSQL cloudopt.live.predictions, live.alerts, live.stream_batches
        s3a://cloudopt-gold/overload_features (the same machines and times)
        MLflow @champion (to score the Gold rows in batch)
Writes  reports/streaming/06d_stream_evaluation.json and .md
        PostgreSQL cloudopt.live.stream_evaluation (one row, for Grafana)

Three checks:
  * parity: for rows with their full 30-minute history, the features computed in
    streaming must equal the Gold features, and the streaming probability the batch
    probability of the same model (tolerance 1e-9);
  * quality: precision, recall and F1 of the streaming predictions against the real
    future (Gold target, known after the fact), on the rows the model may alert on;
  * latency: time from Kafka to PostgreSQL per micro-batch.
The script exits with code 1 if parity fails.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.postgres import Postgres  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402
from ml.config import load_modeling_config  # noqa: E402
from ml.feature_pipeline import cast_model_inputs  # noqa: E402

TOLERANCE = 1e-9
PARITY_FEATURES = ["cpu_max_5m", "cpu_mean_30m", "history_coverage_rate"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gold-table", default=None, help="default: project.gold_table of config/modeling.yaml")
    parser.add_argument("--jdbc-url", default=os.environ.get("CLOUDOPT_DB_URL", "jdbc:postgresql://postgres:5432/cloudopt"))
    parser.add_argument("--user", default=os.environ.get("CLOUDOPT_DB_USER", "cloudopt"))
    parser.add_argument("--report-dir", type=Path, default=PROJECT_ROOT / "reports/streaming")
    return parser.parse_args()


def ratio(a: float, b: float) -> float | None:
    return None if not b else a / b


def main() -> int:
    args = parse_args()
    password = os.environ["CLOUDOPT_DB_PASSWORD"]
    config = load_modeling_config()
    os.environ.setdefault("CLOUDOPT_SHUFFLE_PARTITIONS", "32")
    spark = build_spark_session("cloudopt-06d-evaluate-stream", {"spark.driver.extraJavaOptions": "-XX:+UseParallelGC"})
    spark.sparkContext.setLogLevel("WARN")
    jdbc = {"url": args.jdbc_url, "user": args.user, "password": password, "driver": "org.postgresql.Driver"}
    read = lambda table: spark.read.format("jdbc").options(dbtable=table, **jdbc).load()  # noqa: E731

    predictions = read("live.predictions").cache()
    batches = read("live.stream_batches")
    total = predictions.count()
    if total == 0:
        raise SystemExit("[06d] live.predictions is empty: run the replay and 06c first")
    model_versions = sorted(r[0] for r in predictions.select("model_version").distinct().collect())
    days = [r[0] for r in predictions.select("trace_day").distinct().collect()]

    gold = (spark.read.format("delta").load(args.gold_table or config["project"]["gold_table"])
            .filter(F.col("trace_day").isin(days)))
    keys = predictions.select("machine_id", "event_time_s").distinct()
    gold_rows = gold.join(F.broadcast(keys) if total < 2_000_000 else keys, ["machine_id", "event_time_s"])

    # Batch score of the same rows with the same model version.
    import mlflow
    import mlflow.spark

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", config["mlflow"]["tracking_uri"]))
    name = config["mlflow"]["registered_model_name"]
    model = mlflow.spark.load_model(f"models:/{name}/{model_versions[-1]}",
                                    dfs_tmpdir=str(PROJECT_ROOT / "data/stream/tmp"))
    batch_scored = model.transform(cast_model_inputs(gold_rows, config)).select(
        "machine_id", "event_time_s",
        vector_to_array("probability")[1].alias("batch_probability"),
        F.col("will_cpu_overload_next_5m").alias("actual"),
        F.col("is_model_eligible"),
        *(F.col(c).alias(f"gold_{c}") for c in PARITY_FEATURES),
    )
    joined = predictions.join(batch_scored, ["machine_id", "event_time_s"], "left").cache()

    full = joined.filter("has_sufficient_history")
    # Parity: rows whose whole 30-minute window was streamed (Gold also saw the minutes
    # before the replay started; a row at minute 28 of the replay can pass the 90 % bar
    # with a shorter history than in Gold).
    first_seen = predictions.groupBy("machine_id").agg(F.min("event_time_s").alias("_first"))
    parity_rows = full.join(first_seen, "machine_id").filter(F.col("event_time_s") >= F.col("_first") + 1800)
    parity = parity_rows.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.col("batch_probability").isNull().cast("long")).alias("missing_in_gold"),
        F.max(F.abs(F.col("overload_probability") - F.col("batch_probability"))).alias("max_probability_diff"),
        *(F.max(F.abs(F.col(c) - F.col(f"gold_{c}"))).alias(f"max_{c}_diff") for c in PARITY_FEATURES),
    ).first().asDict()
    warmup = joined.filter(~F.col("has_sufficient_history")).count()

    labelled = full.filter(F.col("actual").isNotNull())
    q = labelled.agg(
        F.sum((F.col("predicted_overload") & (F.col("actual") == 1)).cast("long")).alias("tp"),
        F.sum((F.col("predicted_overload") & (F.col("actual") == 0)).cast("long")).alias("fp"),
        F.sum((~F.col("predicted_overload") & (F.col("actual") == 1)).cast("long")).alias("fn"),
        F.count(F.lit(1)).alias("rows"),
    ).first().asDict()
    tp, fp, fn = (int(q[k] or 0) for k in ("tp", "fp", "fn"))
    precision, recall = ratio(tp, tp + fp), ratio(tp, tp + fn)
    f1 = None if not precision or not recall else 2 * precision * recall / (precision + recall)
    machine_hours = q["rows"] * config["training"]["seconds_per_row"] / 3600

    alerts = read("live.alerts")
    alert_stats = alerts.agg(F.count(F.lit(1)).alias("alerts"), F.countDistinct("machine_id").alias("machines")).first()
    # An alert is useful when the machine really overloads within 5 minutes.
    useful = (alerts.join(batch_scored.select("machine_id", "event_time_s", "actual"), ["machine_id", "event_time_s"])
              .agg(F.sum((F.col("actual") == 1).cast("long"))).first()[0] or 0)
    latency = batches.agg(
        F.count(F.lit(1)).alias("batches"),
        F.avg("processing_seconds").alias("mean_processing_seconds"),
        F.max("processing_seconds").alias("max_processing_seconds"),
        F.avg("mean_latency_seconds").alias("mean_latency_seconds"),
        F.expr("percentile(max_latency_seconds, 0.95)").alias("p95_batch_max_latency_seconds"),
        F.sum("input_rows").alias("input_rows"),
    ).first().asDict()

    # Batches that read a backlog (at maxOffsetsPerTrigger) wait in Kafka by design: the
    # steady-state latency is measured on the batches that kept up with the replay.
    full_batch = batches.agg(F.max("input_rows")).first()[0]
    steady = batches.filter(F.col("input_rows") < 0.9 * full_batch).agg(
        F.count(F.lit(1)).alias("steady_batches"),
        F.avg("mean_latency_seconds").alias("steady_mean_latency_seconds"),
        F.max("max_latency_seconds").alias("steady_max_latency_seconds"),
    ).first().asDict()
    latency.update(steady)
    batch_rows = [r.asDict() for r in batches.orderBy("batch_id").collect()]
    (args.report_dir / "06c_batches.json").parent.mkdir(parents=True, exist_ok=True)
    (args.report_dir / "06c_batches.json").write_text(json.dumps({"batches": batch_rows}, indent=2, default=str) + "\n")

    diffs = [parity["max_probability_diff"], *(parity[f"max_{c}_diff"] for c in PARITY_FEATURES)]
    parity_ok = parity["missing_in_gold"] == 0 and all(d is not None and d <= TOLERANCE for d in diffs)
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "model_versions": model_versions,
        "rows_scored": total,
        "rows_in_warmup": warmup,
        "parity": {**parity, "tolerance": TOLERANCE, "passed": parity_ok},
        "quality": {"rows": q["rows"], "tp": tp, "fp": fp, "fn": fn, "precision": precision, "recall": recall,
                    "f1": f1, "false_alerts_per_machine_hour": ratio(fp, machine_hours),
                    "threshold": joined.select(F.max("threshold")).first()[0]},
        "alerts": {"alerts": alert_stats["alerts"], "machines": alert_stats["machines"],
                   "followed_by_overload": int(useful),
                   "alert_precision": ratio(int(useful), alert_stats["alerts"])},
        "latency": latency,
    }
    args.report_dir.mkdir(parents=True, exist_ok=True)
    (args.report_dir / "06d_stream_evaluation.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    fmt = lambda v, d=4: "n/a" if v is None else (f"{v:.{d}f}" if isinstance(v, float) else f"{v:,}")  # noqa: E731
    md = [
        "| Mesure | Valeur |", "|---|---:|",
        f"| Mesures notées en streaming | {fmt(total)} |",
        f"| dont en préchauffage (historique < 90 %) | {fmt(warmup)} |",
        f"| Parité features / probabilités (écart max) | {fmt(max(d or 0 for d in diffs), 12)} |",
        f"| Parité | {'OK' if parity_ok else 'ÉCHEC'} |",
        f"| Précision | {fmt(precision)} |", f"| Rappel | {fmt(recall)} |", f"| F1 | {fmt(f1)} |",
        f"| Fausses alertes / machine-heure | {fmt(report['quality']['false_alerts_per_machine_hour'], 2)} |",
        f"| Alertes ouvertes | {fmt(alert_stats['alerts'])} sur {fmt(alert_stats['machines'])} machines |",
        f"| Alertes suivies d'une surcharge réelle | {fmt(int(useful))} ({fmt(report['alerts']['alert_precision'])}) |",
        f"| Micro-batches | {fmt(latency['batches'])} |",
        f"| Traitement moyen d'un batch (s) | {fmt(latency['mean_processing_seconds'], 2)} |",
        f"| Latence moyenne Kafka -> PostgreSQL, tous batches (s) | {fmt(latency['mean_latency_seconds'], 2)} |",
        f"| Latence moyenne en régime établi, {fmt(latency['steady_batches'])} batches (s) | "
        f"{fmt(latency['steady_mean_latency_seconds'], 2)} (max {fmt(latency['steady_max_latency_seconds'], 2)}) |",
    ]
    (args.report_dir / "06d_stream_evaluation.md").write_text("\n".join(md) + "\n")
    print("\n".join(md), flush=True)

    postgres = Postgres(spark, args.jdbc_url, args.user, password)
    postgres.execute(
        "DROP TABLE IF EXISTS live.stream_evaluation",
        "CREATE TABLE live.stream_evaluation (evaluated_at timestamp, rows_scored bigint, precision double precision,"
        " recall double precision, f1 double precision, alerts bigint, alert_precision double precision,"
        " parity_passed boolean, mean_latency_seconds double precision)",
        "INSERT INTO live.stream_evaluation VALUES (now(), {}, {}, {}, {}, {}, {}, {}, {})".format(
            total, *(("NULL" if v is None else v) for v in (precision, recall, f1)),
            alert_stats["alerts"], "NULL" if report["alerts"]["alert_precision"] is None else report["alerts"]["alert_precision"],
            str(parity_ok).lower(), latency["steady_mean_latency_seconds"] or latency["mean_latency_seconds"] or "NULL"),
    )
    postgres.close()
    spark.stop()
    if not parity_ok:
        print("[06d] parity FAILED: streaming and batch disagree", file=sys.stderr)
        return 1
    print("[06d] OK: streaming features and scores equal the batch ones", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
