"""Phase 6: real-time scoring of the machine usage stream.

The replay (``src/pipelines/06b_replay_to_kafka.py``) publishes Silver ``machine_usage``
rows to Kafka as JSON, one message per measure, keyed by ``machine_id`` (so the measures
of one machine stay ordered in one partition). The streaming job
(``src/pipelines/06c_stream_predict.py``) reads them with Spark Structured Streaming and,
for each micro-batch, calls the functions below.

Training/serving parity: the features are computed by the very function that built Gold,
``cloudopt.gold.build_overload_features``, on the micro-batch plus the last 30 minutes of
each machine (the "history" kept between batches). A row scored in streaming therefore
gets the same feature values as the same row in Gold, as soon as its 30-minute history has
been received; ``06d_evaluate_stream.py`` checks it.

Every function here is a pure DataFrame transformation, tested on small frames.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from cloudopt.gold import HISTORY_SECONDS, MIN_HISTORY_COVERAGE, SILVER_USAGE_COLUMNS, build_overload_features

USAGE_TOPIC = "cloudopt.machine-usage"
ALERT_TOPIC = "cloudopt.overload-alerts"

# The JSON event: one Silver machine_usage row (types of the Silver Delta table).
USAGE_EVENT_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), True),
        StructField("event_time_s", LongType(), True),
        StructField("trace_day", IntegerType(), True),
        StructField("cpu_util_percent", LongType(), True),
        StructField("mem_util_percent", LongType(), True),
        StructField("mem_gps", DoubleType(), True),
        StructField("mkpi", LongType(), True),
        StructField("net_in", DoubleType(), True),
        StructField("net_out", DoubleType(), True),
        StructField("disk_io_percent", DoubleType(), True),
        StructField("disk_io_was_invalid", BooleanType(), True),
        StructField("mem_gps_is_missing", BooleanType(), True),
        StructField("mkpi_is_missing", BooleanType(), True),
        StructField("gap_seconds", LongType(), True),
        StructField("is_regular_interval", BooleanType(), True),
        StructField("continuity_break", BooleanType(), True),
        StructField("continuity_segment_id", LongType(), True),
    ]
)
assert [f.name for f in USAGE_EVENT_SCHEMA.fields] == SILVER_USAGE_COLUMNS

# A new alert opens when a machine is predicted to overload and its previous positive
# prediction is older than this (trace seconds): one alert per episode, not one per 10 s.
ALERT_COOLDOWN_SECONDS = 300

# Columns written to PostgreSQL for each scored measure (live.predictions).
PREDICTION_COLUMNS = [
    "machine_id",
    "event_time_s",
    "event_ts",
    "trace_day",
    "cpu_util_percent",
    "mem_util_percent",
    "cpu_max_5m",
    "cpu_mean_30m",
    "history_coverage_rate",
    "has_sufficient_history",
    "overload_probability",
    "predicted_overload",
    "threshold",
    "model_version",
    "batch_id",
    "kafka_ts",
    "scored_at",
]


def parse_usage_events(kafka_rows: DataFrame) -> DataFrame:
    """Kafka rows (``value`` = JSON) -> typed usage rows with the Kafka timestamp.

    A message that is not valid JSON for the schema gives a row of NULLs: it is dropped
    (no machine or time), like Silver drops rows without them.
    """
    parsed = kafka_rows.select(
        F.from_json(F.col("value").cast("string"), USAGE_EVENT_SCHEMA).alias("e"),
        F.col("timestamp").alias("kafka_ts"),
    )
    return (
        parsed.select("e.*", "kafka_ts")
        .filter(F.col("machine_id").isNotNull() & F.col("event_time_s").isNotNull())
    )


def deduplicate(events: DataFrame) -> DataFrame:
    """One row per (machine, time): Kafka delivers at least once."""
    first = Window.partitionBy("machine_id", "event_time_s").orderBy("kafka_ts")
    return events.withColumn("_n", F.row_number().over(first)).filter("_n = 1").drop("_n")


def with_history(history: DataFrame | None, batch: DataFrame) -> DataFrame:
    """The batch rows plus the history rows that are not in the batch, flagged ``is_new``."""
    new = batch.select(*SILVER_USAGE_COLUMNS, "kafka_ts").withColumn("is_new", F.lit(True))
    if history is None:
        return new
    old = (
        history.select(*SILVER_USAGE_COLUMNS)
        .join(batch.select("machine_id", "event_time_s"), ["machine_id", "event_time_s"], "left_anti")
        .withColumn("kafka_ts", F.lit(None).cast("timestamp"))
        .withColumn("is_new", F.lit(False))
    )
    return old.unionByName(new)


def trim_history(context: DataFrame, seconds: int = HISTORY_SECONDS) -> DataFrame:
    """Keep, per machine, the rows of the last ``seconds`` before its latest measure.

    That is all the next batch needs: the features look 30 minutes back at most.
    """
    latest = Window.partitionBy("machine_id")
    return (
        context.withColumn("_latest", F.max("event_time_s").over(latest))
        .filter(F.col("event_time_s") >= F.col("_latest") - seconds)
        .select(*SILVER_USAGE_COLUMNS)
    )


def serving_features(context: DataFrame, meta: DataFrame) -> DataFrame:
    """Gold features of the new rows of ``context`` (history rows only give context).

    The ``future_*`` columns and the target that ``build_overload_features`` also
    returns are NULL or meaningless here (the future has not arrived) and are dropped.
    """
    features = build_overload_features(context.drop("kafka_ts", "is_new"), meta)
    keys = context.filter("is_new").select("machine_id", "event_time_s", "kafka_ts")
    dropped = [c for c in features.columns if c.startswith("future_") or c.startswith("will_")]
    return (
        features.join(keys, ["machine_id", "event_time_s"], "inner")
        .drop(*dropped, "has_sufficient_future", "is_model_eligible")
        # The model was trained on rows with at least 90 % of their 30-minute history.
        .withColumn("has_sufficient_history", F.col("history_coverage_rate") >= MIN_HISTORY_COVERAGE)
    )


def prediction_rows(scored: DataFrame, threshold: float, model_version: str, batch_id: int) -> DataFrame:
    """The columns of ``live.predictions`` from a scored frame (``overload_probability``).

    A machine without its 30-minute history is scored but never predicted to overload:
    the model never saw such rows in training.
    """
    predicted = (F.col("overload_probability") >= F.lit(threshold)) & F.col("has_sufficient_history")
    return (
        scored
        .withColumn("event_ts", F.timestamp_seconds("event_time_s"))
        .withColumn("predicted_overload", predicted)
        .withColumn("threshold", F.lit(float(threshold)))
        .withColumn("model_version", F.lit(str(model_version)))
        .withColumn("batch_id", F.lit(int(batch_id)).cast("long"))
        .withColumn("scored_at", F.current_timestamp())
        .select(*PREDICTION_COLUMNS)
    )


def open_alerts(
    predictions: DataFrame,
    last_positive: DataFrame | None,
    cooldown_seconds: int = ALERT_COOLDOWN_SECONDS,
) -> DataFrame:
    """Positive predictions that open a new alert episode.

    ``last_positive`` (machine_id, event_time_s) is the latest positive prediction of each
    machine in earlier batches. A positive row opens an alert when the previous positive
    of its machine is more than ``cooldown_seconds`` earlier, or does not exist.
    """
    positives = predictions.filter("predicted_overload").withColumn("_is_new", F.lit(True))
    if last_positive is not None:
        earlier = last_positive.select("machine_id", "event_time_s").withColumn("_is_new", F.lit(False))
        positives = positives.unionByName(earlier, allowMissingColumns=True)
    machine = Window.partitionBy("machine_id").orderBy("event_time_s")
    previous = F.lag("event_time_s").over(machine)
    return (
        positives
        .withColumn("previous_positive_time_s", previous)
        .filter(F.col("_is_new"))
        .filter(F.col("previous_positive_time_s").isNull()
                | (F.col("event_time_s") - F.col("previous_positive_time_s") > cooldown_seconds))
        .select(
            "machine_id", "event_time_s", "event_ts", "cpu_util_percent", "mem_util_percent",
            "overload_probability", "threshold", "model_version", "batch_id", "kafka_ts", "scored_at",
        )
    )


def latest_positive(predictions: DataFrame, last_positive: DataFrame | None) -> DataFrame | None:
    """Updated ``last_positive`` state after a batch."""
    current = predictions.filter("predicted_overload").select("machine_id", "event_time_s")
    if last_positive is not None:
        current = current.unionByName(last_positive.select("machine_id", "event_time_s"))
    return current.groupBy("machine_id").agg(F.max("event_time_s").alias("event_time_s"))
