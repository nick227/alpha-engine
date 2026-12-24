"""Compact result payloads stay within the Railway storage budget."""
from __future__ import annotations

from app.research.result_compact import compact_result, downsample_chart, payload_bytes


def test_downsample_keeps_short_charts() -> None:
    chart = {"dates": ["a", "b"], "left": [1, 2], "right": [3, 4], "sampled_every": 1}
    assert downsample_chart(chart, 80)["dates"] == ["a", "b"]


def test_compact_discover_drops_chart_density() -> None:
    dates = [f"d{i}" for i in range(400)]
    payload = {
        "contract": "research_result/v1",
        "kind": "discovery",
        "relationships": [{
            "chart": {"dates": dates, "left": list(range(400)), "right": list(range(400)), "sampled_every": 1}
        }],
    }
    compact = compact_result(payload, chart_points=80)
    assert len(compact["relationships"][0]["chart"]["dates"]) <= 80
    assert payload_bytes(compact) < payload_bytes(payload)
