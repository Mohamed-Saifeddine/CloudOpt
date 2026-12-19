"""Bronze keeps every source line and only adds lineage columns."""

from __future__ import annotations

import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

pyspark = pytest.importorskip("pyspark")
if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
    pytest.skip("Java is required for the Spark tests", allow_module_level=True)

from pyspark.sql import SparkSession  # noqa: E402

from cloudopt.bronze import (  # noqa: E402
    BRONZE_TABLES,
    CORRUPT_RECORD_COLUMN,
    METADATA_COLUMNS,
    build_bronze_frame,
)

RUN_ID = "test-run"
INGESTED_AT = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)

USAGE_LINES = [
    "m_1,386640,41,92,,,43.04,33.08,5",
    "m_1,386650,41,92,,,43.04,33.08,5",  # exact duplicate key below: must be kept
    "m_1,386650,41,92,,,43.04,33.08,5",
    "m_2,386640,140,92,,,1.0,1.0,101",  # out of range values: must be kept as is
    ",386640,10,20,,,1.0,1.0,1",  # NULL machine_id: must be kept
    "m_3,not-a-number,10,20,,,1.0,1.0,1",  # malformed: kept, raw line in _corrupt_record
]


@pytest.fixture(scope="module")
def bronze_spark():
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("cloudopt-test-bronze")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.fixture()
def usage_csv(tmp_path: Path) -> Path:
    path = tmp_path / "machine_usage.csv"
    path.write_text("\n".join(USAGE_LINES) + "\n")
    return path


def bronze_usage(spark: SparkSession, path: Path):
    return build_bronze_frame(spark, str(path), BRONZE_TABLES["machine_usage"], RUN_ID, INGESTED_AT)


def test_no_line_is_dropped(bronze_spark, usage_csv):
    assert bronze_usage(bronze_spark, usage_csv).count() == len(USAGE_LINES)


def test_columns_are_schema_plus_lineage(bronze_spark, usage_csv):
    expected = [f.name for f in BRONZE_TABLES["machine_usage"].schema.fields]
    assert bronze_usage(bronze_spark, usage_csv).columns == [*expected, CORRUPT_RECORD_COLUMN, *METADATA_COLUMNS]


def test_values_are_not_corrected(bronze_spark, usage_csv):
    rows = bronze_usage(bronze_spark, usage_csv).filter("machine_id = 'm_2'").collect()
    assert [(r.cpu_util_percent, r.disk_io_percent) for r in rows] == [(140, 101.0)]


def test_malformed_line_is_kept_in_corrupt_record(bronze_spark, usage_csv):
    rows = bronze_usage(bronze_spark, usage_csv).cache()
    corrupt = rows.filter(rows[CORRUPT_RECORD_COLUMN].isNotNull()).collect()
    assert [r[CORRUPT_RECORD_COLUMN] for r in corrupt] == [USAGE_LINES[-1]]
    assert corrupt[0].machine_id == "m_3"
    assert corrupt[0].time_stamp is None


def test_lineage_values(bronze_spark, usage_csv):
    rows = bronze_usage(bronze_spark, usage_csv).select(*METADATA_COLUMNS).distinct().collect()
    assert len(rows) == 1
    row = rows[0]
    assert row._source == "alibaba_cluster_trace_v2018/machine_usage"
    assert row._source_file.endswith("/machine_usage.csv")
    assert row._ingest_run_id == RUN_ID
    assert row._ingested_at == INGESTED_AT.replace(tzinfo=None)


def test_machine_meta_schema(bronze_spark, tmp_path):
    path = tmp_path / "machine_meta.csv"
    path.write_text("m_1,0,219,17,96,100,USING\nm_1,148984,219,17,96,100,USING\n")
    frame = build_bronze_frame(bronze_spark, str(path), BRONZE_TABLES["machine_meta"], RUN_ID, INGESTED_AT)
    rows = frame.collect()
    assert len(rows) == 2
    assert rows[0].failure_domain_2 == "17" and rows[0].status == "USING"
    assert all(r[CORRUPT_RECORD_COLUMN] is None for r in rows)
