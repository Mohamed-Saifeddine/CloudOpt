"""Silver keeps the cleaning rules of the exploration and accounts for every removed row."""

from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from cloudopt.schemas import MACHINE_USAGE_SCHEMA  # noqa: E402
from cloudopt.silver import build_meta_silver, build_usage_silver, usage_removal_counts  # noqa: E402

LINEAGE = ("_corrupt_record", "_ingested_at", "_source", "_source_file", "_ingest_run_id")


def _bronze_usage(spark, rows):
    df = spark.createDataFrame(rows, MACHINE_USAGE_SCHEMA)
    for column in LINEAGE:
        df = df.withColumn(column, df.machine_id.cast("string").substr(0, 0))
    return df


USAGE_ROWS = [
    ("m_1", 0.0, 10, 20, None, None, 1.0, 1.0, 5.0),
    ("m_1", 10.0, 11, 21, 2.0, 3, 1.0, 1.0, 101.0),  # disk out of range: set to NULL, kept
    ("m_1", 60.0, 12, 22, None, None, 1.0, 1.0, -1.0),  # gap of 50 s: continuity break
    (None, 10.0, 10, 20, None, None, 1.0, 1.0, 1.0),  # removed: NULL machine_id
    ("m_2", None, 10, 20, None, None, 1.0, 1.0, 1.0),  # removed: NULL time stamp
    ("m_2", 0.0, None, 20, None, None, 1.0, 1.0, 1.0),  # removed: NULL CPU
    ("m_2", 10.0, 140, 20, None, None, 1.0, 1.0, 1.0),  # removed: CPU above 100
    ("m_2", 20.0, 10, 101, None, None, 1.0, 1.0, 1.0),  # removed: memory above 100
    ("m_2", 30.0, 10, 20, None, None, 1.0, 1.0, 1.0),
]


def test_usage_cleaning_and_counts_add_up(spark):
    bronze = _bronze_usage(spark, USAGE_ROWS)
    silver = build_usage_silver(bronze)
    counts = usage_removal_counts(bronze)

    assert counts == {
        "bronze_rows": 9,
        "removed_null_machine_id": 1,
        "removed_null_time_stamp": 1,
        "removed_cpu_outside_0_100_or_null": 2,
        "removed_mem_outside_0_100_or_null": 1,
        "disk_set_to_null": 2,
    }
    removed = sum(value for key, value in counts.items() if key.startswith("removed_"))
    assert silver.count() == counts["bronze_rows"] - removed == 4
    assert not set(LINEAGE) & set(silver.columns)

    rows = {(r.machine_id, r.event_time_s): r for r in silver.collect()}
    assert rows[("m_1", 10)].disk_io_percent is None and rows[("m_1", 10)].disk_io_was_invalid
    assert rows[("m_1", 0)].disk_io_percent == 5.0 and not rows[("m_1", 0)].disk_io_was_invalid
    assert rows[("m_1", 10)].is_regular_interval and not rows[("m_1", 10)].continuity_break
    assert rows[("m_1", 60)].continuity_break and rows[("m_1", 60)].continuity_segment_id == 2


def test_meta_one_row_per_machine(spark):
    rows = [
        ("m_1", 0, 1, "A", 96, 100, "USING"),
        ("m_1", 500, 1, None, 96, 100, "USING"),
        ("m_2", 100, 2, None, 64, 50, "USING"),
        (None, 100, 3, "B", 64, 50, "USING"),
    ]
    columns = "machine_id string, time_stamp long, failure_domain_1 long, failure_domain_2 string, " \
              "cpu_num long, mem_size long, status string"
    meta = build_meta_silver(spark.createDataFrame(rows, columns))
    result = {r.machine_id: r for r in meta.collect()}
    assert set(result) == {"m_1", "m_2"}
    assert (result["m_1"].meta_first_seen_s, result["m_1"].meta_last_seen_s, result["m_1"].meta_event_count) == (0, 500, 2)
    assert result["m_1"].failure_domain_2 == "A"
    assert result["m_2"].failure_domain_2 == "unknown"


def test_machine_batches_give_the_same_rows(spark):
    from cloudopt.silver import machine_batch

    rows = [(f"m_{m}", float(t), 10, 20, None, None, 1.0, 1.0, 5.0) for m in range(7) for t in range(0, 100, 10)]
    bronze = _bronze_usage(spark, rows)
    whole = sorted(build_usage_silver(bronze).collect())
    batched = []
    for batch in range(3):
        batched += build_usage_silver(machine_batch(bronze, batch, 3)).collect()
    assert sorted(batched) == whole
