"""The Great Expectations layer passes valid Silver data and blocks on a critical rule only."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("great_expectations")

from cloudopt.quality import (  # noqa: E402
    TableCheck,
    get_context,
    load_contract,
    run_table_check,
    summarize_checkpoint,
    usage_profile,
    usage_profile_expectations,
)

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
COLUMNS = (
    "machine_id string, event_time_s long, cpu_util_percent long, mem_util_percent long, mem_gps double, "
    "mkpi long, net_in double, net_out double, disk_io_percent double, disk_io_was_invalid boolean, "
    "mem_gps_is_missing boolean, mkpi_is_missing boolean, trace_day int, gap_seconds long, "
    "is_regular_interval boolean, continuity_break boolean, continuity_segment_id long"
)


def _row(time_s, cpu=10, net_in=1.0):
    return ("m_1", time_s, cpu, 20, None, None, net_in, 1.0, 5.0, False, True, True,
            time_s // 86400, None if time_s == 0 else 10, True, time_s == 0, 1)


def _run(spark, tmp_path, rows):
    contract = load_contract(CONTRACTS, "silver_machine_usage")
    profile = spark.createDataFrame(usage_profile(spark.createDataFrame(rows, COLUMNS), contract).collect())
    check = TableCheck("silver_machine_usage", usage_profile_expectations(contract))
    return summarize_checkpoint(run_table_check(get_context(tmp_path), check, profile, build_data_docs=False))


def test_valid_silver_passes(spark, tmp_path):
    summary = _run(spark, tmp_path, [_row(0), _row(10)])
    assert summary["failed"] == 0 and not summary["blocking"]


def test_duplicate_key_and_cpu_out_of_range_block(spark, tmp_path):
    summary = _run(spark, tmp_path, [_row(0), _row(10), _row(10, cpu=140)])
    failed = {(f["expectation"], f["severity"]) for f in summary["failures"]}
    columns = {f["kwargs"].get("column") for f in summary["failures"] if f["severity"] == "critical"}
    assert {"duplicate_keys", "cpu_util_percent__outside_0_100"} <= columns
    assert summary["blocking"]


def test_contract_warning_does_not_block(spark, tmp_path):
    summary = _run(spark, tmp_path, [_row(0), _row(10, net_in=None)])
    assert summary["failed_warning"] == 1 and summary["failed_critical"] == 0
    assert not summary["blocking"]
