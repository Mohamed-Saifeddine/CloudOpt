"""Gold aggregates real values only, keeps every feature row, and slices give one pass's result."""

from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from cloudopt.gold import (  # noqa: E402
    CUBE_GRAINS,
    EXPECTED_MEASURES_PER_HOUR,
    build_fact_usage_hourly,
    build_overload_features,
    build_usage_cube,
    overload_features_for_day,
)
from cloudopt.schemas import MACHINE_META_SCHEMA, MACHINE_USAGE_SCHEMA  # noqa: E402
from cloudopt.silver import build_meta_silver, build_usage_silver, machine_batch  # noqa: E402

DAY = 86_400


def _silver(spark, usage_rows, meta_rows):
    usage = build_usage_silver(spark.createDataFrame(usage_rows, MACHINE_USAGE_SCHEMA))
    meta = build_meta_silver(spark.createDataFrame(meta_rows, MACHINE_META_SCHEMA))
    return usage, meta


META = [
    ("m_1", 0, 10, "fd_a", 96, 100, "USING"),
    ("m_2", 0, 20, "fd_b", 96, 100, "USING"),
]


def _same_rows(left, right):
    assert left.count() == right.count()
    assert left.exceptAll(right).count() == 0
    assert right.exceptAll(left).count() == 0


def test_fact_ignores_nulls_and_counts_overloads(spark):
    rows = [
        # time, cpu, mem, disk (101 is invalid: Silver sets it to NULL)
        ("m_1", 0.0, 90, 50, None, None, 1.0, 2.0, 10.0),
        ("m_1", 10.0, 70, 85, None, None, 3.0, 4.0, 101.0),
        ("m_1", 20.0, 80, 50, None, None, 5.0, 6.0, 30.0),
        ("m_1", 30.0, 10, 50, None, None, 7.0, 8.0, None),
        ("m_1", 3600.0, 20, 30, None, None, 1.0, 1.0, 5.0),  # next hour
        ("m_3", 0.0, 50, 50, None, None, 1.0, 1.0, 1.0),  # no machine_meta row
    ]
    usage, meta = _silver(spark, rows, META)
    fact = {(r.machine_id, r.hour_start_s): r for r in build_fact_usage_hourly(usage, meta).collect()}

    hour = fact[("m_1", 0)]
    assert hour.measure_count == 4 and hour.expected_measure_count == EXPECTED_MEASURES_PER_HOUR
    assert hour.coverage_pct == pytest.approx(100 * 4 / 360)
    assert hour.cpu_avg == pytest.approx(62.5) and hour.cpu_max == 90 and hour.cpu_p95 == 90
    assert hour.disk_avg == pytest.approx(20.0)  # (10 + 30) / 2: the two NULLs are skipped, not zeros
    assert hour.disk_max == 30 and hour.disk_valid_count == 2 and hour.disk_valid_pct == pytest.approx(50.0)
    assert hour.valid_measure_pct == pytest.approx(50.0)
    assert hour.cpu_overload_count == 2 and hour.cpu_overload_rate_pct == pytest.approx(50.0)  # 90 and 80
    assert hour.mem_overload_rate_pct == pytest.approx(25.0)
    assert hour.failure_domain_1 == 10 and hour.failure_domain_2 == "fd_a"
    assert hour.trace_day == 0 and hour.hour_of_day == 0
    assert str(hour.hour_ts) == "1970-01-01 00:00:00"

    assert fact[("m_1", 3600)].hour_of_day == 1 and fact[("m_1", 3600)].measure_count == 1
    assert fact[("m_3", 0)].failure_domain_1 is None  # kept, not dropped, not imputed
    assert sum(r.measure_count for r in fact.values()) == usage.count()


def test_hour_of_day_wraps_each_trace_day(spark):
    usage, meta = _silver(spark, [("m_1", float(DAY + 7200), 10, 10, None, None, 1.0, 1.0, 1.0)], META)
    row = build_fact_usage_hourly(usage, meta).first()
    assert row.trace_day == 1 and row.hour_of_day == 2 and row.hour_start_s == DAY + 7200


def _cube_usage(spark):
    rows = []
    for machine, cpu in (("m_1", 90), ("m_2", 20)):
        for step in range(12):
            time_s = float(step * 900)  # 15 min apart: hours 0, 1 and 2
            disk = None if step % 4 == 0 else 10.0
            rows.append((machine, time_s, cpu, 40, None, None, 1.0, 1.0, disk))
    return _silver(spark, rows, META)


def test_cube_grains_share_one_schema_and_count_every_row(spark):
    usage, meta = _cube_usage(spark)
    total = usage.count()
    schemas = set()
    for grain, keys in CUBE_GRAINS.items():
        cube = build_usage_cube(usage, meta, grain)
        schemas.add(tuple(cube.columns))
        assert cube.agg(F.sum("measure_count")).first()[0] == total, grain
        for dimension in ("machine_id", "failure_domain_1", "failure_domain_2", "hour_of_day", "trace_day"):
            if dimension not in keys:
                assert cube.filter(F.col(dimension).isNotNull()).count() == 0, (grain, dimension)
    assert len(schemas) == 1

    overall = build_usage_cube(usage, meta, "all").first()
    assert overall.machine_count == 2 and overall.cpu_overload_rate_pct == pytest.approx(50.0)
    assert overall.disk_valid_pct == pytest.approx(75.0) and overall.disk_avg == pytest.approx(10.0)

    by_domain = {r.failure_domain_1: r for r in build_usage_cube(usage, meta, "failure_domain_1").collect()}
    assert by_domain[10].cpu_p95 == 90 and by_domain[20].cpu_p95 == 20
    assert build_usage_cube(usage, meta, "machine_hour").count() == 2 * 3


def test_cube_machine_batches_equal_one_pass(spark):
    usage, meta = _cube_usage(spark)
    for grain in ("machine", "machine_hour"):
        whole = build_usage_cube(usage, meta, grain)
        batches = [build_usage_cube(machine_batch(usage, b, 3), meta, grain) for b in range(3)]
        union = batches[0].unionByName(batches[1]).unionByName(batches[2])
        _same_rows(whole, union)


def _feature_usage(spark):
    """Two machines over the day 0 / day 1 boundary, every 10 s, with a gap and NULL disks."""
    rows = []
    for machine, offset in (("m_1", 0), ("m_2", 3)):
        for time_s in range(DAY - 2400, DAY + 1200, 10):
            if machine == "m_2" and DAY - 300 <= time_s < DAY - 200:
                continue  # 100 s gap: a new continuity segment
            cpu = 85 if (time_s // 10 + offset) % 37 == 0 else 40 + (time_s // 10) % 30
            disk = None if (time_s // 10) % 11 == 0 else 12.0
            rows.append((machine, float(time_s), cpu, 50, None, None, 1.0, 1.0, disk))
    return _silver(spark, rows, META)


def test_features_keep_every_row_with_nulls_and_flags(spark):
    usage, meta = _feature_usage(spark)
    features = build_overload_features(usage, meta)
    assert features.count() == usage.count()
    assert features.filter(F.col("disk_io_percent").isNull()).count() == usage.filter(
        F.col("disk_io_percent").isNull()
    ).count()

    last = features.filter((F.col("machine_id") == "m_1") & (F.col("event_time_s") == DAY + 1190)).first()
    assert last.will_cpu_overload_next_5m is None and not last.has_sufficient_future
    assert not last.is_model_eligible

    first = features.filter((F.col("machine_id") == "m_1") & (F.col("event_time_s") == DAY - 2400)).first()
    assert not first.has_sufficient_history and first.cpu_lag_10s is None and not first.is_model_eligible

    middle = features.filter((F.col("machine_id") == "m_1") & (F.col("event_time_s") == DAY + 100)).first()
    assert middle.has_sufficient_history and middle.has_sufficient_future and middle.is_model_eligible
    assert middle.cpu_lag_5m is not None and middle.will_cpu_overload_next_5m in (0, 1)
    assert middle.failure_domain_2 == "fd_a" and not middle.meta_is_missing


def test_target_reads_only_the_next_five_minutes(spark):
    rows = [("m_1", float(t), 10, 10, None, None, 1.0, 1.0, 1.0) for t in range(0, 1000, 10)]
    rows[40] = ("m_1", 400.0, 95, 10, None, None, 1.0, 1.0, 1.0)  # overload at t=400
    usage, meta = _silver(spark, rows, META)
    target = {r.event_time_s: r.will_cpu_overload_next_5m for r in build_overload_features(usage, meta).collect()}
    assert target[90] == 0  # 400 is more than 300 s ahead
    assert target[100] == 1 and target[390] == 1
    assert target[400] == 0  # the current row is not part of its own target


def test_split_by_trace_day(spark):
    rows = [("m_1", float(day * DAY), 10, 10, None, None, 1.0, 1.0, 1.0) for day in range(9)]
    usage, meta = _silver(spark, rows, META)
    split = {r.trace_day: r.dataset_split for r in build_overload_features(usage, meta).collect()}
    assert split == {
        0: "train", 1: "train", 2: "train", 3: "train", 4: "train", 5: "train",
        6: "validation", 7: "test", 8: "excluded",
    }


def test_features_per_day_and_machine_batch_equal_one_pass(spark):
    usage, meta = _feature_usage(spark)
    whole = build_overload_features(usage, meta)
    sliced = None
    for day in (0, 1):
        for batch in range(2):
            part = overload_features_for_day(machine_batch(usage, batch, 2), meta, day)
            sliced = part if sliced is None else sliced.unionByName(part)
    _same_rows(whole, sliced)


def test_meta_missing_is_flagged_not_dropped(spark):
    usage, meta = _silver(spark, [("m_9", 0.0, 10, 10, None, None, 1.0, 1.0, 1.0)], META)
    row = build_overload_features(usage, meta).first()
    assert row.meta_is_missing and row.failure_domain_1 is None and not row.is_model_eligible


def test_p95_is_exact_nearest_rank_and_skips_nulls(spark):
    import math

    from cloudopt.gold import p95_by_group

    values = {"g1": list(range(1, 21)), "g2": [5.5, 1.0, None, 3.25], None: [7.0]}
    rows = [(group, float(v) if v is not None else None) for group, vs in values.items() for v in vs]
    df = spark.createDataFrame(rows, "grp string, v double").select(
        "grp",
        F.col("v").alias("cpu_util_percent"),
        F.col("v").alias("mem_util_percent"),
        F.col("v").alias("disk_io_percent"),
    )
    result = {r.grp: r for r in p95_by_group(df, ["grp"]).collect()}
    for group, vs in values.items():
        present = sorted(v for v in vs if v is not None)
        expected = present[math.ceil(0.95 * len(present)) - 1]
        assert result[group].cpu_p95 == expected and result[group].disk_p95 == expected, group
    assert result["g1"].cpu_p95 == 19  # rank ceil(0.95 * 20) = 19
    overall = p95_by_group(df, []).first()
    assert overall.mem_p95 == 19
