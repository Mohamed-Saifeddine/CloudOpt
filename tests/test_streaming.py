"""Phase 6: streaming features equal the batch Gold features, and alerts open once per episode."""

from __future__ import annotations

import json

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from cloudopt.gold import SILVER_USAGE_COLUMNS, build_overload_features  # noqa: E402
from cloudopt.schemas import MACHINE_META_SCHEMA, MACHINE_USAGE_SCHEMA  # noqa: E402
from cloudopt.silver import build_meta_silver, build_usage_silver  # noqa: E402
from cloudopt.streaming import (  # noqa: E402
    USAGE_EVENT_SCHEMA,
    deduplicate,
    latest_positive,
    open_alerts,
    parse_usage_events,
    serving_features,
    trim_history,
    with_history,
)
from ml.config import load_modeling_config  # noqa: E402
from ml.feature_pipeline import cast_model_inputs, model_feature_columns  # noqa: E402

META = [("m_1", 0, 10, "fd_a", 96, 100, "USING"), ("m_2", 0, 20, "fd_b", 96, 100, "USING")]
COMPARED = ["cpu_lag_5m", "cpu_mean_5m", "cpu_max_5m", "cpu_mean_30m", "cpu_max_30m", "cpu_stddev_30m",
            "mem_mean_30m", "disk_io_mean_5m", "history_coverage_rate"]


def _silver(spark, minutes=50):
    rows = []
    for machine, base in (("m_1", 40), ("m_2", 60)):
        for i in range(minutes * 6):
            t = 7 * 86_400 + i * 10
            if machine == "m_2" and 1200 <= i * 10 < 1260:
                continue  # a one-minute gap
            cpu = base + (i * 7) % 45
            rows.append((machine, float(t), cpu, 50 + i % 20, None, None, 1.0, 2.0, float(i % 120)))
    usage = build_usage_silver(spark.createDataFrame(rows, MACHINE_USAGE_SCHEMA))
    meta = build_meta_silver(spark.createDataFrame(META, MACHINE_META_SCHEMA))
    return usage.select(*SILVER_USAGE_COLUMNS), meta


def _kafka(spark, df):
    """The rows as Kafka would deliver them: JSON value plus a timestamp."""
    return df.select(F.to_json(F.struct(*SILVER_USAGE_COLUMNS)).alias("value"),
                     F.current_timestamp().alias("timestamp"))


def test_event_schema_matches_silver(spark):
    usage, _ = _silver(spark, minutes=1)
    silver_types = {f.name: f.dataType for f in usage.schema.fields}
    assert {f.name: f.dataType for f in USAGE_EVENT_SCHEMA.fields} == silver_types


def test_parse_drops_bad_messages_and_dedup(spark):
    usage, _ = _silver(spark, minutes=1)
    good = _kafka(spark, usage)
    bad = spark.createDataFrame([("not json",), (json.dumps({"cpu_util_percent": 5}),)], "value string") \
        .withColumn("value", F.col("value").cast("binary")).withColumn("timestamp", F.current_timestamp())
    events = parse_usage_events(good.unionByName(good).unionByName(bad))
    assert events.count() == 2 * usage.count()
    assert deduplicate(events).count() == usage.count()


def test_streamed_features_equal_gold_features(spark):
    """Micro-batches of 5 minutes with a trimmed history give exactly the Gold features."""
    usage, meta = _silver(spark)
    gold = build_overload_features(usage, meta)
    start = usage.agg(F.min("event_time_s")).first()[0]
    history, streamed = None, []
    for lo in range(start, start + 50 * 60, 300):
        batch = parse_usage_events(_kafka(spark, usage.filter(F.col("event_time_s").between(lo, lo + 299))))
        context = with_history(history, batch)
        # localCheckpoint cuts the lineage, as the job does by reading its state from Parquet.
        streamed.append(serving_features(context, meta)
                        .select("machine_id", "event_time_s", *COMPARED).localCheckpoint())
        history = trim_history(context).localCheckpoint()
    result = streamed[0]
    for part in streamed[1:]:
        result = result.unionByName(part)
    assert result.count() == usage.count()

    joined = result.alias("s").join(gold.alias("g"), ["machine_id", "event_time_s"])
    for column in COMPARED:
        diff = joined.agg(F.max(F.abs(F.col(f"s.{column}") - F.col(f"g.{column}")))).first()[0]
        nulls = joined.filter(F.col(f"s.{column}").isNull() != F.col(f"g.{column}").isNull()).count()
        assert (diff or 0) < 1e-9 and nulls == 0, column


def test_serving_frame_has_model_inputs_without_target(spark):
    usage, meta = _silver(spark, minutes=35)
    config = load_modeling_config()
    context = with_history(None, parse_usage_events(_kafka(spark, usage)))
    frame = cast_model_inputs(serving_features(context, meta), config)
    assert set(model_feature_columns(config)) <= set(frame.columns)
    assert not [c for c in frame.columns if c.startswith("future_") or c.startswith("will_")]
    eligible = frame.filter("has_sufficient_history").count()
    assert 0 < eligible < frame.count()  # the first 27 minutes lack history


def test_alerts_open_once_per_episode(spark):
    schema = ("machine_id string, event_time_s long, event_ts timestamp, cpu_util_percent long, "
              "mem_util_percent long, overload_probability double, threshold double, model_version string, "
              "batch_id long, kafka_ts timestamp, scored_at timestamp, predicted_overload boolean")
    row = lambda m, t, p: (m, t, None, 90, 50, 0.9, 0.8, "1", 0, None, None, p)  # noqa: E731
    first = spark.createDataFrame([row("m_1", 0, True), row("m_1", 10, True), row("m_1", 20, False),
                                   row("m_2", 0, False)], schema)
    alerts = open_alerts(first, None)
    assert [(r.machine_id, r.event_time_s) for r in alerts.collect()] == [("m_1", 0)]
    state = latest_positive(first, None)

    second = spark.createDataFrame([row("m_1", 200, True), row("m_1", 600, True), row("m_2", 610, True)], schema)
    alerts = sorted((r.machine_id, r.event_time_s) for r in open_alerts(second, state).collect())
    # m_1 at 200 continues the episode (10 s -> 200 s < 300 s); at 600 a new one opens.
    assert alerts == [("m_1", 600), ("m_2", 610)]
    state = {r.machine_id: r.event_time_s for r in latest_positive(second, state).collect()}
    assert state == {"m_1": 600, "m_2": 610}


def _stream_module():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "src/pipelines/06c_stream_predict.py"
    spec = importlib.util.spec_from_file_location("stream_predict", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_state_survives_a_replayed_batch(spark, tmp_path):
    """A batch replayed after a crash reads the state from before it, never its own folder."""
    state = _stream_module().State(spark, tmp_path)
    frame = lambda n: spark.range(n).withColumnRenamed("id", "machine_id")  # noqa: E731
    assert state.load(0) == (None, None)
    state.save(0, frame(1), None)
    state.save(1, frame(2), frame(1))
    history, positives = state.load(2)
    assert history.count() == 2 and positives.count() == 1
    # Batch 1 is replayed: it must see batch 0's state and can rewrite its own folder.
    history, positives = state.load(1)
    assert history.count() == 1 and positives is None
    state.save(1, frame(3), None)
    assert state.load(2)[0].count() == 3
    assert sorted(p.name for p in tmp_path.iterdir() if p.is_dir()) == ["b0", "b1"]
