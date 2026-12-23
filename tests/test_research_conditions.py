"""Condition language and occurrence matching: availability clock, not applies_at."""
from __future__ import annotations

from pathlib import Path

import pytest

from app.research import observations as O
from app.research import warehouse as WH
from app.research.conditions import ConditionError, UnsupportedCondition, parse
from app.research.occurrences import match

SESSIONS = [f"2024-04-{d:02d}" for d in range(1, 31) if d not in {6, 7, 13, 14, 20, 21, 27, 28}]


def test_parse_compound_sequence_geo_and_rejects_unknown_kind() -> None:
    spec = parse({
        "kind": "all",
        "children": [
            {"kind": "observation", "series": "DCOILWTICO", "transform": "change", "lookback": 5,
             "comparator": "gte", "threshold": 2.0, "threshold_kind": "sigma"},
            {"kind": "event", "dataset_id": "gdelt", "event_type": "conflict"},
        ],
    })
    assert spec["kind"] == "all" and len(spec["children"]) == 2
    parse({"kind": "sequence", "within_sessions": 10,
           "first": {"kind": "event", "dataset_id": "x", "event_type": "a"},
           "then": {"kind": "event", "dataset_id": "x", "event_type": "b"}})
    parse({"kind": "geo", "geography": "US",
           "child": {"kind": "event", "dataset_id": "x", "event_type": "a"}})
    with pytest.raises(ConditionError):
        parse({"kind": "recipe"})
    with pytest.raises(ConditionError):
        parse({"kind": "observation", "series": "X", "threshold_kind": "sigma", "transform": "level"})
    parse({"kind": "within", "lookback_sessions": 5,
           "child": {"kind": "event", "dataset_id": "x", "event_type": "a"}})


def test_within_matching_fails_closed(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    with pytest.raises(UnsupportedCondition, match="within matching is not implemented"):
        match(conn, {"kind": "within", "lookback_sessions": 5,
                     "child": {"kind": "event", "dataset_id": "x", "event_type": "a"}}, SESSIONS)
    conn.close()


def test_delayed_release_is_an_occurrence_on_the_availability_session(tmp_path: Path) -> None:
    conn = O.connect(tmp_path / "obs.db")
    # March print applies_at 2024-03-01, knowable 2024-04-05. Session clock is April.
    O.upsert(conn, [
        ("FEDFUNDS", "", "2024-02-01", "2024-03-04", 1.0, "2024-03-04", "{}"),
        ("FEDFUNDS", "", "2024-03-01", "2024-04-05", 2.0, "2024-04-05", "{}"),
    ])
    conn.commit()
    hits = match(conn, {"id": "funds_level", "kind": "observation", "series": "FEDFUNDS",
                        "transform": "level", "comparator": "gte", "threshold": 1.5,
                        "strict": True}, SESSIONS)
    assert hits, "the March release should become visible in April"
    first = hits[0]
    assert first["applies_at"] == "2024-03-01"
    assert first["available_at"] == "2024-04-05"
    assert first["session"] > first["available_at"]
    assert first["session"] != first["applies_at"]
    conn.close()


def test_event_occurrence_uses_available_at_not_applies_at(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    WH.write_events(conn, [{
        "event_id": "g1", "dataset_id": "gdelt", "event_type": "conflict",
        "applies_at": "2024-04-02", "available_at": "2024-04-04", "vintage": "2024-04-04",
        "geography": "ME",
    }])
    conn.commit()
    hits = match(conn, {"kind": "event", "dataset_id": "gdelt", "event_type": "conflict"}, SESSIONS)
    assert len(hits) == 1
    assert hits[0]["applies_at"] == "2024-04-02"
    assert hits[0]["available_at"] == "2024-04-04"
    assert hits[0]["session"] == "2024-04-05"
    conn.close()


def test_positive_and_negative_moves_are_separate_conditions(tmp_path: Path) -> None:
    conn = O.connect(tmp_path / "obs.db")
    rows = []
    px = 100.0
    days = [f"2024-01-{d:02d}" for d in range(2, 32)]
    for i, d in enumerate(days):
        px = px + (8.0 if i == 20 else -8.0 if i == 25 else 0.1)
        rows.append(("DEMO", "", d, d, px, d, "{}"))
    O.upsert(conn, rows)
    conn.commit()
    sessions = days
    up = match(conn, {"id": "up", "kind": "observation", "series": "DEMO", "transform": "change",
                      "lookback": 1, "comparator": "gte", "threshold": 5.0, "strict": False}, sessions)
    down = match(conn, {"id": "down", "kind": "observation", "series": "DEMO", "transform": "change",
                        "lookback": 1, "comparator": "lte", "threshold": -5.0, "strict": False}, sessions)
    assert [h["session"] for h in up] == ["2024-01-22"]
    assert [h["session"] for h in down] == ["2024-01-27"]
    conn.close()
