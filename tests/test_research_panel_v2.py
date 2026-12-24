"""correlation/v2: identity updates, true zeros, irregular intervals, batched revisions."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from app.research.series_change import anchor_sessions, interval_changes, update_changes
from app.research.series_states import pit_states, status_counts


def _rows(records: list[tuple]) -> pd.DataFrame:
    return pd.DataFrame(records, columns=["applies_at", "available_at", "value", "vintage"])


def test_true_zero_is_not_carry_forward() -> None:
    rows = _rows([
        ("2020-01-02", "2020-01-02", 10.0, "v1"),
        ("2020-01-03", "2020-01-03", 10.0, "v2"),
        ("2020-01-06", "2020-01-06", 12.0, "v3"),
    ])
    cal = ["2020-01-02", "2020-01-03", "2020-01-06"]
    states = pit_states(rows, cal, knowable="session_close")
    assert list(states["status"]) == ["updated", "updated", "updated"]
    chg = update_changes(states, "pct_change")
    assert float(chg.loc["2020-01-03", "change"]) == 0.0
    assert bool(chg.loc["2020-01-03", "true_zero"]) is True
    assert float(chg.loc["2020-01-06", "change"]) == pytest.approx(0.2)


def test_carry_forward_is_identity_not_value_equality() -> None:
    rows = _rows([
        ("2020-01-02", "2020-01-02", 10.0, "v1"),
        ("2020-01-06", "2020-01-06", 11.0, "v2"),
    ])
    cal = ["2020-01-03", "2020-01-06", "2020-01-07"]
    states = pit_states(rows, cal, knowable="realtime_start")
    assert states.loc["2020-01-06", "status"] == "carried_forward"
    assert states.loc["2020-01-06", "value"] == 10.0
    chg = update_changes(states, "diff")
    assert "2020-01-06" not in chg.index
    assert float(chg.loc["2020-01-07", "change"]) == 1.0
    counts = status_counts(states)
    assert counts["n_updated"] == 2
    assert counts["n_carried_forward"] == 1
    assert counts["n_missing"] == 0


def test_same_value_new_vintage_is_an_update() -> None:
    rows = _rows([
        ("2020-01-02", "2020-01-02", 5.0, "v1"),
        ("2020-01-02", "2020-01-06", 5.0, "v2"),
    ])
    cal = ["2020-01-03", "2020-01-06", "2020-01-07"]
    states = pit_states(rows, cal, knowable="realtime_start")
    assert states.loc["2020-01-03", "status"] == "updated"
    assert states.loc["2020-01-06", "status"] == "carried_forward"
    assert states.loc["2020-01-07", "status"] == "updated"
    chg = update_changes(states, "diff")
    assert float(chg.loc["2020-01-07", "change"]) == 0.0
    assert bool(chg.loc["2020-01-07", "true_zero"]) is True


def test_irregular_intervals_align_both_sides_to_the_same_anchors() -> None:
    slow = _rows([
        ("2020-01-02", "2020-01-02", 100.0, "a"),
        ("2020-01-08", "2020-01-08", 110.0, "b"),
        ("2020-01-15", "2020-01-15", 99.0, "c"),
    ])
    fast_vals = [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0, 18.0, 19.0]
    fast_days = [f"2020-01-{d:02d}" for d in range(2, 16) if d not in {4, 5, 11, 12}]
    fast = _rows([(d, d, v, d) for d, v in zip(fast_days, fast_vals)])
    cal = fast_days
    left = pit_states(slow, cal, knowable="session_close")
    right = pit_states(fast, cal, knowable="session_close")
    anchors = anchor_sessions(left, right, "irregular", "daily")
    assert anchors == ["2020-01-02", "2020-01-08", "2020-01-15"]
    lchg = interval_changes(left, anchors, "pct_change")
    rchg = interval_changes(right, anchors, "pct_change")
    assert list(lchg.index) == ["2020-01-08", "2020-01-15"]
    assert float(lchg.loc["2020-01-08"]) == pytest.approx(0.1)
    assert float(rchg.loc["2020-01-08"]) == pytest.approx(14.0 / 10.0 - 1.0)
    daily_right = interval_changes(right, list(right.index), "pct_change")
    assert float(daily_right.loc["2020-01-08"]) != float(rchg.loc["2020-01-08"])


def test_publication_gap_is_missing_change_not_zero() -> None:
    rows = _rows([
        ("2020-01-02", "2020-01-03", 8.0, "v1"),
        ("2020-01-09", "2020-01-10", 8.0, "v2"),
    ])
    cal = ["2020-01-03", "2020-01-06", "2020-01-09", "2020-01-10", "2020-01-13"]
    states = pit_states(rows, cal, knowable="realtime_start")
    assert states.loc["2020-01-03", "status"] == "missing"
    assert states.loc["2020-01-09", "status"] == "carried_forward"
    chg = update_changes(states, "pct_change")
    assert list(chg.index) == ["2020-01-13"]
    assert float(chg.loc["2020-01-13", "change"]) == 0.0


def test_batched_revision_updates_once_on_the_availability_session() -> None:
    rows = _rows([
        ("2020-01-02", "2020-01-03", 10.0, "v1"),
        ("2020-01-03", "2020-01-03", 11.0, "v1"),
        ("2020-01-02", "2020-01-08", 10.5, "v2"),
        ("2020-01-03", "2020-01-08", 11.5, "v2"),
        ("2020-01-06", "2020-01-08", 12.0, "v2"),
    ])
    cal = ["2020-01-03", "2020-01-06", "2020-01-07", "2020-01-08", "2020-01-09"]
    states = pit_states(rows, cal, knowable="realtime_start")
    assert states.loc["2020-01-06", "value"] == 11.0
    assert states.loc["2020-01-07", "status"] == "carried_forward"
    assert states.loc["2020-01-09", "status"] == "updated"
    assert states.loc["2020-01-09", "value"] == 12.0
    anchors = ["2020-01-06", "2020-01-09"]
    chg = interval_changes(states, anchors, "diff")
    assert float(chg.loc["2020-01-09"]) == 1.0
    naive = pd.Series(states["value"]).pct_change()
    assert float(naive.loc["2020-01-07"]) == 0.0
    assert np.isfinite(chg.loc["2020-01-09"])
