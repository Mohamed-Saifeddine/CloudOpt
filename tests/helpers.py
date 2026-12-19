from __future__ import annotations


def valid_gold_row(config, **overrides):
    row = {
        "machine_id": "m_test",
        "event_time_s": 1000,
        "dataset_split": "train",
        "trace_day": 0,
        "will_cpu_overload_next_5m": 0,
        "history_coverage_rate": 1.0,
        "future_coverage_rate": 1.0,
    }
    row.update({column: 1.0 for column in config["numeric_features"]})
    row.update({column: False for column in config["boolean_features"]})
    row.update({column: "category" for column in config["categorical_features"]})
    row.update(overrides)
    return row
