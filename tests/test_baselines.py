from ml.baselines import add_baseline_predictions
from ml.config import load_modeling_config


def test_rule_based_baselines(spark):
    config = load_modeling_config()
    frame = spark.createDataFrame(
        [(72.0, 76.0, 12.0), (40.0, 50.0, 2.0)],
        ["cpu_util_percent", "cpu_max_5m", "cpu_delta_5m"],
    )
    rows = add_baseline_predictions(frame, config).collect()
    assert rows[0]["baseline_cpu_current"] == 1
    assert rows[0]["baseline_recent_max"] == 1
    assert rows[0]["baseline_cpu_trend"] == 1
    assert rows[1]["baseline_cpu_current"] == 0
