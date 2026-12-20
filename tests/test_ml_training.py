"""Phase 5: histogram metrics, rule baselines and the three MLlib candidates (synthetic data)."""

from __future__ import annotations

import random

import pytest

from ml.config import load_modeling_config
from ml.feature_pipeline import add_balanced_class_weights, prepare_ml_frame
from ml.score_histogram import (
    SCORE_BINS,
    binary_histogram,
    confusion_at,
    curves,
    evaluate_histogram,
    score_histogram,
    select_threshold,
    threshold_bin,
)
from ml.training import (
    ESTIMATORS,
    build_candidate_pipeline,
    feature_names,
    feature_weights,
    model_histogram,
    rule_histograms,
)
from tests.helpers import valid_gold_row


def brute_force(scores, labels, threshold):
    tp = sum(1 for s, y in zip(scores, labels) if s >= threshold and y == 1)
    fp = sum(1 for s, y in zip(scores, labels) if s >= threshold and y == 0)
    return tp, fp


def brute_average_precision(scores, labels):
    """Average precision with tied scores grouped, as sklearn computes it."""
    positives = sum(labels)
    ap, previous_recall = 0.0, 0.0
    for s in sorted(set(scores), reverse=True):
        tp, fp = brute_force(scores, labels, s)
        recall = tp / positives
        ap += (recall - previous_recall) * tp / (tp + fp)
        previous_recall = recall
    return ap


def test_histogram_metrics_match_brute_force(spark):
    rng = random.Random(7)
    labels = [1 if rng.random() < 0.1 else 0 for _ in range(2000)]
    # Scores on the 0.001 grid: the histogram is then exact, ties included.
    scores = [round(min(0.999, max(0.0, rng.gauss(0.6 if y else 0.3, 0.2))), 3) for y in labels]
    df = spark.createDataFrame(list(zip(scores, labels)), ["score", "label"])
    histogram = score_histogram(df, score_column="score", label_column="label")
    assert sum(histogram.values()) == 2000

    for threshold in (0.1, 0.3, 0.5, 0.9):
        tp, fp = brute_force(scores, labels, threshold)
        metrics = confusion_at(histogram, threshold, seconds_per_row=10)
        assert (metrics["tp"], metrics["fp"]) == (tp, fp)
        assert metrics["false_alerts_per_machine_hour"] == pytest.approx(fp / (2000 * 10 / 3600))

    assert curves(histogram)["pr_auc"] == pytest.approx(brute_average_precision(scores, labels))


def test_score_of_one_falls_in_last_bin(spark):
    df = spark.createDataFrame([(1.0, 1), (0.0, 0)], ["score", "label"])
    assert score_histogram(df, score_column="score", label_column="label") == {(SCORE_BINS - 1, 1): 1, (0, 0): 1}


def test_perfect_and_random_scores():
    perfect = {(900, 1): 10, (100, 0): 90}
    assert curves(perfect)["pr_auc"] == pytest.approx(1.0)
    assert curves(perfect)["roc_auc"] == pytest.approx(1.0)
    random_scores = {(500, 1): 10, (500, 0): 90}
    assert curves(random_scores)["pr_auc"] == pytest.approx(0.1)
    assert curves(random_scores)["roc_auc"] == pytest.approx(0.5)


def test_threshold_is_chosen_on_f1_and_frozen_on_test():
    validation = {(800, 1): 8, (800, 0): 2, (400, 1): 2, (400, 0): 40, (100, 0): 48}
    result = evaluate_histogram(validation, [0.3, 0.5, 0.9], seconds_per_row=10)
    assert result["chosen"]["threshold"] == 0.5
    test = {(450, 1): 5, (450, 0): 5, (100, 0): 90}
    frozen = evaluate_histogram(test, [0.3, 0.5, 0.9], seconds_per_row=10, fixed_threshold=0.5)
    assert frozen["chosen"]["threshold"] == 0.5
    assert frozen["chosen"]["recall"] == 0.0  # 0.3 would do better on test, but is not re-chosen


def test_select_threshold_tie_prefers_recall_then_lower_threshold():
    sweep = [
        {"threshold": 0.2, "f1": 0.5, "recall": 0.8},
        {"threshold": 0.4, "f1": 0.5, "recall": 0.8},
        {"threshold": 0.6, "f1": 0.5, "recall": 0.6},
    ]
    assert select_threshold(sweep)["threshold"] == 0.2


def test_threshold_off_grid_is_rejected():
    assert threshold_bin(0.35) == 350
    with pytest.raises(ValueError):
        threshold_bin(0.0005)


def test_binary_histogram_of_a_rule():
    metrics = confusion_at(binary_histogram(6, 4, 10, 90), 0.5, seconds_per_row=10)
    assert (metrics["tp"], metrics["fp"], metrics["fn"], metrics["tn"]) == (6, 4, 4, 86)
    assert metrics["precision"] == pytest.approx(0.6)


def synthetic_gold(spark, config, n=400, seed=3):
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        overload = 1 if i % 8 == 0 else 0
        cpu = rng.uniform(70, 95) if overload else rng.uniform(5, 65)
        row = valid_gold_row(
            config,
            machine_id=f"m_{i % 20}",
            event_time_s=10 * i,
            will_cpu_overload_next_5m=overload,
            failure_domain_1=rng.choice(["a", "b"]),
            status="USING",
        )
        row.update(cpu_util_percent=cpu, cpu_max_5m=cpu + rng.uniform(0, 5), cpu_delta_5m=rng.uniform(-5, 15),
                   mem_util_percent=rng.uniform(20, 90))
        if i % 17 == 0:
            row.update(disk_io_percent=None, continuity_break=None)
        rows.append(row)
    return prepare_ml_frame(spark.createDataFrame(rows), config)


def test_rule_histograms_count_alerts(spark):
    config = load_modeling_config()
    frame = synthetic_gold(spark, config)
    histograms = rule_histograms(frame, config)
    rows = frame.collect()
    expected_tp = sum(1 for r in rows if r["cpu_util_percent"] >= 70 and r["label"] == 1)
    expected_fp = sum(1 for r in rows if r["cpu_util_percent"] >= 70 and r["label"] == 0)
    current = histograms["baseline_cpu_current"]
    assert current[(SCORE_BINS - 1, 1)] == expected_tp
    assert current[(SCORE_BINS - 1, 0)] == expected_fp
    assert sum(current.values()) == len(rows)


@pytest.mark.parametrize("name", sorted(ESTIMATORS))
def test_candidates_fit_score_and_explain(spark, name):
    config = load_modeling_config()
    config["training"]["models"][name]["params"].update(
        {"maxIter": 5} if name != "random_forest" else {"numTrees": 5}
    )
    train = add_balanced_class_weights(synthetic_gold(spark, config), config)
    model = build_candidate_pipeline(name, config, seed=42).fit(train)
    histogram = model_histogram(model, synthetic_gold(spark, config, seed=4), config)
    assert sum(histogram.values()) == 400
    evaluation = evaluate_histogram(histogram, config["evaluation"]["probability_thresholds"], seconds_per_row=10)
    # The synthetic overloads are separable by the CPU: every model must find them.
    assert evaluation["summary"]["pr_auc"] > 0.9
    weights = feature_weights(model, feature_names(model, train))
    assert "cpu_util_percent" in weights
    assert not any(name.startswith(("future_", "will_")) for name in weights)


def test_rounds_never_share_the_baseline_outputs():
    from ml.rounds import BASELINE, resolve_round

    config = load_modeling_config()
    baseline = resolve_round(config, None)
    assert baseline.name == BASELINE and baseline.run_suffix == ""
    assert set(baseline.models) == set(ESTIMATORS)
    for name in config["training"].get("rounds", {}):
        layout = resolve_round(config, name)
        assert layout.sample_table != baseline.sample_table
        assert layout.report_dir != baseline.report_dir and layout.model_dir != baseline.model_dir
        assert layout.alias != baseline.alias and layout.run_suffix == f"-{name}"
        for spec in layout.models.values():
            assert spec["algorithm"] in ESTIMATORS
    with pytest.raises(ValueError):
        resolve_round(config, "unknown")
