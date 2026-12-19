from ml.config import load_modeling_config
from ml.validation import gold_quality_violations
from tests.helpers import valid_gold_row


def test_future_day_cannot_enter_train(spark):
    config = load_modeling_config()
    invalid = valid_gold_row(config, dataset_split="train", trace_day=7)
    violations = gold_quality_violations(spark.createDataFrame([invalid]), config)
    assert violations["temporal_split_mismatch"] == 1
