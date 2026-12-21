#!/usr/bin/env python3
"""Phase 6, step 3: score the Kafka stream with the @champion model, alert in real time.

    docker compose exec -d notebook sh -c "python src/pipelines/06c_stream_predict.py > reports/streaming/06c_stream.log 2>&1"

Reads   Kafka topic ``cloudopt.machine-usage`` (06b_replay_to_kafka.py)
        s3a://cloudopt-silver/machine_meta (machine attributes, once)
        MLflow ``models:/cloudopt-cpu-overload@champion`` and its ``threshold`` tag
Writes  PostgreSQL cloudopt.live.predictions   one row per scored measure
                       cloudopt.live.alerts        one row per new alert (episode start)
                       cloudopt.live.stream_batches one row per micro-batch (volumes, latency)
        Kafka topic ``cloudopt.overload-alerts`` (the same alerts, JSON)

Spark Structured Streaming, one micro-batch every ``--trigger-seconds``. Each batch:
  1. parses and deduplicates the JSON measures;
  2. adds the last 30 minutes of each machine (state kept between batches, on disk) and
     computes the Gold features with ``cloudopt.gold.build_overload_features``: the same
     code as the batch layer, so the model sees the features it was trained on;
  3. scores the new rows with the champion pipeline (imputation, encoding, classifier),
     at the threshold chosen on validation; rows with under 90 % of their 30-minute
     history are scored but never alerted on (the model never saw such rows);
  4. writes predictions, alerts and batch metrics. A batch replayed after a crash
     first deletes its own rows: the output stays exactly-once per batch.

The Kafka offsets are in the checkpoint (data/stream/checkpoints/06c): a restart resumes
where it stopped. ``--reset`` starts from scratch (checkpoint, state, live tables).
``--max-batches N`` stops after N non-empty batches (tests).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.postgres import Postgres  # noqa: E402
from cloudopt.silver import read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402
from cloudopt.streaming import (  # noqa: E402
    ALERT_TOPIC,
    USAGE_TOPIC,
    deduplicate,
    latest_positive,
    open_alerts,
    parse_usage_events,
    prediction_rows,
    serving_features,
    trim_history,
    with_history,
)
from ml.config import load_modeling_config  # noqa: E402
from ml.feature_pipeline import cast_model_inputs  # noqa: E402

DEFAULT_SILVER_ROOT = os.environ.get("CLOUDOPT_SILVER_ROOT", "s3a://cloudopt-silver")
STREAM_DIR = PROJECT_ROOT / "data/stream"
SCHEMA = "live"

BATCH_SCHEMA = (
    "batch_id long, input_rows long, scored_rows long, eligible_rows long, predicted_rows long, alerts long, "
    "machines long, min_event_ts timestamp, max_event_ts timestamp, processing_seconds double, "
    "mean_latency_seconds double, max_latency_seconds double, model_version string"
)

DDL = [
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.predictions (
        machine_id text NOT NULL,
        event_time_s bigint NOT NULL,
        event_ts timestamp NOT NULL,
        trace_day int,
        cpu_util_percent bigint,
        mem_util_percent bigint,
        cpu_max_5m double precision,
        cpu_mean_30m double precision,
        history_coverage_rate double precision,
        has_sufficient_history boolean,
        overload_probability double precision,
        predicted_overload boolean,
        threshold double precision,
        model_version text,
        batch_id bigint,
        kafka_ts timestamp,
        scored_at timestamp
    )""",
    f"CREATE INDEX IF NOT EXISTS predictions_event_ts ON {SCHEMA}.predictions (event_ts)",
    f"CREATE INDEX IF NOT EXISTS predictions_machine ON {SCHEMA}.predictions (machine_id, event_time_s)",
    f"CREATE INDEX IF NOT EXISTS predictions_batch ON {SCHEMA}.predictions (batch_id)",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.alerts (
        machine_id text NOT NULL,
        event_time_s bigint NOT NULL,
        event_ts timestamp NOT NULL,
        cpu_util_percent bigint,
        mem_util_percent bigint,
        overload_probability double precision,
        threshold double precision,
        model_version text,
        batch_id bigint,
        kafka_ts timestamp,
        scored_at timestamp
    )""",
    f"CREATE INDEX IF NOT EXISTS alerts_event_ts ON {SCHEMA}.alerts (event_ts)",
    f"CREATE INDEX IF NOT EXISTS alerts_batch ON {SCHEMA}.alerts (batch_id)",
    # Spark's own progress report after each trigger: what Kafka holds, what Spark has read.
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.kafka_progress (
        batch_id bigint PRIMARY KEY,
        reported_at timestamp NOT NULL,
        kafka_latest_offset bigint,
        spark_end_offset bigint,
        lag_messages bigint,
        input_rows bigint,
        input_rows_per_second double precision,
        processed_rows_per_second double precision,
        trigger_ms bigint
    )""",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.stream_batches (
        batch_id bigint PRIMARY KEY,
        processed_at timestamp NOT NULL,
        input_rows bigint,
        scored_rows bigint,
        eligible_rows bigint,
        predicted_rows bigint,
        alerts bigint,
        machines bigint,
        min_event_ts timestamp,
        max_event_ts timestamp,
        processing_seconds double precision,
        mean_latency_seconds double precision,
        max_latency_seconds double precision,
        model_version text
    )""",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=USAGE_TOPIC)
    parser.add_argument("--alert-topic", default=ALERT_TOPIC)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument("--alias", default=None, help="model alias (default: mlflow.champion_alias)")
    parser.add_argument("--threshold-tag", default="threshold",
                        help="model version tag holding the alert threshold: threshold (F1 on validation, default) "
                             "or operating_threshold (false-alert budget, 05d_operating_threshold.py)")
    parser.add_argument("--trigger-seconds", type=int, default=10)
    parser.add_argument("--max-offsets", type=int, default=60_000, help="Kafka messages per batch at most")
    parser.add_argument("--max-batches", type=int, default=None)
    parser.add_argument("--idle-stop-seconds", type=int, default=None,
                        help="stop after this long without new messages (default: run forever)")
    parser.add_argument("--reset", action="store_true", help="drop checkpoint, state and live tables first")
    parser.add_argument("--jdbc-url", default=os.environ.get("CLOUDOPT_DB_URL", "jdbc:postgresql://postgres:5432/cloudopt"))
    parser.add_argument("--user", default=os.environ.get("CLOUDOPT_DB_USER", "cloudopt"))
    return parser.parse_args()


def load_champion(config: dict, alias: str, threshold_tag: str = "threshold"):
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", config["mlflow"]["tracking_uri"]))
    name = config["mlflow"]["registered_model_name"]
    version = MlflowClient().get_model_version_by_alias(name, alias)
    if threshold_tag not in version.tags:
        raise SystemExit(f"[06c] model version {version.version} has no tag {threshold_tag!r}")
    threshold = float(version.tags[threshold_tag])
    model = mlflow.spark.load_model(f"models:/{name}@{alias}", dfs_tmpdir=str(STREAM_DIR / "tmp"))
    print(f"[06c] model {name} v{version.version} (@{alias}, round {version.tags.get('round', '?')}), "
          f"threshold {threshold} (tag {threshold_tag})", flush=True)
    return model, str(version.version), threshold


def ensure_topics(bootstrap: str, topics: list[str], partitions: int = 3) -> None:
    """Create the topics if needed: the Kafka source fails on a topic that does not exist yet."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=10).topics
    missing = [NewTopic(t, num_partitions=partitions, replication_factor=1) for t in topics if t not in existing]
    for topic, future in (admin.create_topics(missing).items() if missing else []):
        future.result()
        print(f"[06c] created topic {topic}", flush=True)


class State:
    """Between batches: the last 30 minutes of each machine and its last positive time.

    Kept as Parquet on disk, one folder per batch (``b<batch_id>``), so the state survives a
    restart and each batch reads a short plan instead of an ever-growing lineage. The pointer
    keeps the previous state too: a batch replayed after a crash reads the state from before
    it, never the folder it is about to write. Older folders are deleted.
    """

    def __init__(self, spark, root: Path) -> None:
        self.spark, self.root = spark, root
        self.root.mkdir(parents=True, exist_ok=True)
        self.pointer = root / "current.json"

    def _pointer(self) -> dict | None:
        return json.loads(self.pointer.read_text()) if self.pointer.exists() else None

    def _before(self, batch_id: int) -> dict | None:
        """The state written by the last batch before ``batch_id``."""
        current = self._pointer()
        while current and current.get("batch_id", -1) >= batch_id:
            current = current.get("previous")
        return current

    def load(self, batch_id: int) -> tuple[DataFrame | None, DataFrame | None]:
        current = self._before(batch_id)
        if not current:
            return None, None
        read = lambda name: self.spark.read.parquet(f"file://{self.root / current['slot'] / name}")  # noqa: E731
        positives = read("last_positive") if current.get("has_positives") else None
        return read("history"), positives

    def save(self, batch_id: int, history: DataFrame, positives: DataFrame | None) -> None:
        slot = f"b{batch_id}"
        shutil.rmtree(self.root / slot, ignore_errors=True)
        history.write.parquet(f"file://{self.root / slot / 'history'}")
        if positives is not None:
            positives.write.parquet(f"file://{self.root / slot / 'last_positive'}")
        previous = self._before(batch_id)
        if previous:
            previous.pop("previous", None)
        current = {"slot": slot, "batch_id": batch_id, "has_positives": positives is not None, "previous": previous}
        self.pointer.write_text(json.dumps(current))
        keep = {slot, previous["slot"] if previous else None}
        for folder in self.root.iterdir():
            if folder.is_dir() and folder.name not in keep:
                shutil.rmtree(folder, ignore_errors=True)


def offset_total(offsets) -> int | None:
    """Sum of the partition offsets of a Kafka source progress ({topic: {partition: offset}})."""
    if isinstance(offsets, str):
        offsets = json.loads(offsets)
    if not offsets:
        return None
    return sum(int(o) for partitions in offsets.values() for o in partitions.values())


def record_progress(monitor: Postgres, progress: dict | None, reported: int | None) -> int | None:
    """Write Spark's progress of the last trigger to live.kafka_progress (once per batch)."""
    if not progress or progress.get("batchId") == reported or not progress.get("sources"):
        return reported
    source = progress["sources"][0]
    latest, end = offset_total(source.get("latestOffset")), offset_total(source.get("endOffset"))
    value = lambda v: "NULL" if v is None else str(v)  # noqa: E731
    lag = None if latest is None or end is None else latest - end
    monitor.execute(
        f"DELETE FROM {SCHEMA}.kafka_progress WHERE batch_id = {int(progress['batchId'])}",
        f"INSERT INTO {SCHEMA}.kafka_progress VALUES ({int(progress['batchId'])}, now() AT TIME ZONE 'UTC', "
        f"{value(latest)}, {value(end)}, {value(lag)}, {int(source.get('numInputRows') or 0)}, "
        f"{float(source.get('inputRowsPerSecond') or 0)}, {float(source.get('processedRowsPerSecond') or 0)}, "
        f"{int((progress.get('durationMs') or {}).get('triggerExecution') or 0)})",
    )
    return progress["batchId"]


def main() -> None:
    args = parse_args()
    password = os.environ.get("CLOUDOPT_DB_PASSWORD")
    if not password:
        raise SystemExit("CLOUDOPT_DB_PASSWORD is not set")
    config = load_modeling_config()
    alias = args.alias or config["mlflow"]["champion_alias"]
    checkpoint = STREAM_DIR / "checkpoints/06c"
    state_dir = STREAM_DIR / "state/06c"

    # A micro-batch holds at most a few hundred thousand rows: 400 shuffle partitions (the
    # batch default of build_spark_session) would mostly schedule empty tasks.
    os.environ.setdefault("CLOUDOPT_SHUFFLE_PARTITIONS", "8")
    spark = build_spark_session("cloudopt-06c-stream-predict", {
        "spark.driver.extraJavaOptions": "-XX:+UseParallelGC",
        "spark.sql.streaming.stopGracefullyOnShutdown": "true",
    })
    spark.sparkContext.setLogLevel("WARN")
    postgres = Postgres(spark, args.jdbc_url, args.user, password)
    if args.reset:
        for path in (checkpoint, state_dir):
            shutil.rmtree(path, ignore_errors=True)
        postgres.execute(*(f"DROP TABLE IF EXISTS {SCHEMA}.{t}"
                           for t in ("predictions", "alerts", "stream_batches", "kafka_progress")))
        print("[06c] reset: checkpoint, state and live tables dropped", flush=True)
    postgres.execute(*DDL)

    model, model_version, threshold = load_champion(config, alias, args.threshold_tag)
    meta = read_delta(spark, f"{args.silver_root.rstrip('/')}/machine_meta").cache()
    print(f"[06c] machine_meta: {meta.count():,} machines", flush=True)
    state = State(spark, state_dir)
    jdbc = {"url": args.jdbc_url, "user": args.user, "password": password, "driver": "org.postgresql.Driver"}
    progress = {"batches": 0, "last_data": time.monotonic()}

    def write_jdbc(df: DataFrame, table: str) -> None:
        df.write.format("jdbc").mode("append").options(dbtable=f"{SCHEMA}.{table}", batchsize=10_000,
                                                       reWriteBatchedInserts="true", **jdbc).save()

    def process(batch: DataFrame, batch_id: int) -> None:
        started = time.monotonic()
        events = deduplicate(parse_usage_events(batch)).persist()
        input_rows = events.count()
        if input_rows == 0:
            events.unpersist()
            return
        progress["last_data"] = time.monotonic()
        history, last_pos = state.load(batch_id)
        context = with_history(history, events).persist()

        features = serving_features(context, meta)
        scored = model.transform(cast_model_inputs(features, config)).withColumn(
            "overload_probability", vector_to_array(F.col("probability"))[1]
        )
        predictions = prediction_rows(scored, threshold, model_version, batch_id).persist()
        alerts = open_alerts(predictions, last_pos).persist()

        # A batch replayed after a crash replaces its own rows.
        postgres.execute(*(f"DELETE FROM {SCHEMA}.{t} WHERE batch_id = {batch_id}"
                           for t in ("predictions", "alerts", "stream_batches")))
        write_jdbc(predictions, "predictions")
        write_jdbc(alerts, "alerts")
        alert_count = alerts.count()
        if alert_count:
            (alerts.select(F.col("machine_id").alias("key"), F.to_json(F.struct(*alerts.columns)).alias("value"))
             .write.format("kafka").option("kafka.bootstrap.servers", args.bootstrap)
             .option("topic", args.alert_topic).save())

        stats = predictions.agg(
            F.count(F.lit(1)).alias("scored_rows"),
            F.sum(F.col("has_sufficient_history").cast("long")).alias("eligible_rows"),
            F.sum(F.col("predicted_overload").cast("long")).alias("predicted_rows"),
            F.countDistinct("machine_id").alias("machines"),
            F.min("event_ts").alias("min_event_ts"),
            F.max("event_ts").alias("max_event_ts"),
            F.avg(F.unix_micros("scored_at") / 1e6 - F.unix_micros("kafka_ts") / 1e6).alias("mean_latency_seconds"),
            F.max(F.unix_micros("scored_at") / 1e6 - F.unix_micros("kafka_ts") / 1e6).alias("max_latency_seconds"),
        ).first().asDict()

        state.save(batch_id, trim_history(context), latest_positive(predictions, last_pos))
        elapsed = time.monotonic() - started
        row = {"batch_id": batch_id, "input_rows": input_rows, **stats, "alerts": alert_count,
               "processing_seconds": elapsed, "model_version": model_version}
        batch_row = spark.createDataFrame([row], BATCH_SCHEMA).withColumn("processed_at", F.current_timestamp())
        write_jdbc(batch_row, "stream_batches")
        for df in (alerts, predictions, context, events):
            df.unpersist()
        progress["batches"] += 1
        print(f"[06c] batch {batch_id}: {input_rows:,} measures, {stats['eligible_rows'] or 0:,} with history, "
              f"{stats['predicted_rows'] or 0:,} predicted overloads, {alert_count} new alerts, "
              f"trace {stats['min_event_ts']} -> {stats['max_event_ts']}, {elapsed:.1f} s", flush=True)

    ensure_topics(args.bootstrap, [args.topic, args.alert_topic])
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    query = (
        stream.writeStream.foreachBatch(process)
        .option("checkpointLocation", f"file://{checkpoint}")
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .queryName("cloudopt-overload-scoring")
        .start()
    )
    print(f"[06c] {datetime.now(timezone.utc).isoformat()} streaming {args.topic} -> {SCHEMA}.* "
          f"every {args.trigger_seconds} s", flush=True)
    monitor = Postgres(spark, args.jdbc_url, args.user, password)
    reported = None
    try:
        while query.isActive:
            time.sleep(2)
            reported = record_progress(monitor, query.lastProgress, reported)
            if args.max_batches and progress["batches"] >= args.max_batches:
                print(f"[06c] {args.max_batches} batches processed: stopping", flush=True)
                break
            if args.idle_stop_seconds and time.monotonic() - progress["last_data"] > args.idle_stop_seconds:
                print(f"[06c] no message for {args.idle_stop_seconds} s: stopping", flush=True)
                break
        if query.exception():
            raise query.exception()
    finally:
        query.stop()
        monitor.close()
        postgres.close()
        spark.stop()


if __name__ == "__main__":
    main()
