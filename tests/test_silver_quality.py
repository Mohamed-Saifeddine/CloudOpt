from ml.validation import assert_zero_violations, silver_quality_violations


def test_valid_silver_rows_pass(spark):
    rows = [
        ("m_1", 10, 20, 80, 3.0, False),
        ("m_1", 20, 22, 81, None, True),
    ]
    columns = [
        "machine_id", "event_time_s", "cpu_util_percent", "mem_util_percent",
        "disk_io_percent", "disk_io_was_invalid",
    ]
    violations = silver_quality_violations(spark.createDataFrame(rows, columns))
    assert_zero_violations(violations)


def test_silver_duplicate_is_detected(spark):
    row = ("m_1", 10, 20, 80, 3.0, False)
    columns = [
        "machine_id", "event_time_s", "cpu_util_percent", "mem_util_percent",
        "disk_io_percent", "disk_io_was_invalid",
    ]
    violations = silver_quality_violations(spark.createDataFrame([row, row], columns))
    assert violations["duplicate_keys"] == 1
