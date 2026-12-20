"""The operating threshold keeps false alerts within a budget with the highest recall."""

from __future__ import annotations

from ml.score_histogram import SCORE_BINS, budget_threshold, confusion_at


def _histogram():
    # Negatives spread over every bin, positives in the top half.
    histogram = {}
    for b in range(SCORE_BINS):
        histogram[(b, 0)] = 10
        if b >= SCORE_BINS // 2:
            histogram[(b, 1)] = 3
    return histogram


def test_budget_threshold_is_the_lowest_within_budget():
    h = _histogram()
    budget = 50.0
    chosen = budget_threshold(h, budget, seconds_per_row=10)
    assert chosen["false_alerts_per_machine_hour"] <= budget
    lower = confusion_at(h, chosen["threshold"] - 1 / SCORE_BINS, seconds_per_row=10)
    assert lower["false_alerts_per_machine_hour"] > budget
    assert lower["recall"] >= chosen["recall"]


def test_impossible_budget_gives_threshold_one():
    h = {(999, 0): 5, (999, 1): 5, (0, 0): 1, (0, 1): 1}
    chosen = budget_threshold(h, 0.0, seconds_per_row=10)
    assert chosen["threshold"] == 1.0 and chosen["fp"] == 0
