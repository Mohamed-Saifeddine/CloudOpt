from ml.config import load_modeling_config
from ml.validation import assert_zero_violations, gold_quality_violations
from tests.helpers import valid_gold_row


def test_valid_temporal_splits_pass(spark):
    config = load_modeling_config()
    rows = [
        valid_gold_row(config, machine_id="m_1", event_time_s=10, dataset_split="train", trace_day=5),
        valid_gold_row(config, machine_id="m_1", event_time_s=20, dataset_split="validation", trace_day=6),
        valid_gold_row(config, machine_id="m_1", event_time_s=30, dataset_split="test", trace_day=7),
    ]
    violations = gold_quality_violations(spark.createDataFrame(rows), config)
    assert_zero_violations(violations)


def test_low_coverage_is_detected(spark):
    config = load_modeling_config()
    row = valid_gold_row(config, history_coverage_rate=0.50)
    violations = gold_quality_violations(spark.createDataFrame([row]), config)
    assert violations["low_history_coverage"] == 1
