"""Downsample research_result/v1 charts for Railway storage."""
from __future__ import annotations

import json
from typing import Any

CHART_POINTS = 80
MAX_RESULT_BYTES = 1_500_000


def compact_result(payload: dict[str, Any], *, chart_points: int = CHART_POINTS,
                   max_bytes: int = MAX_RESULT_BYTES) -> dict[str, Any]:
    out = json.loads(json.dumps(payload))
    for row in out.get("relationships") or []:
        row["chart"] = downsample_chart(row.get("chart") or {}, chart_points)
    encoded = json.dumps(out, separators=(",", ":"), default=str)
    if len(encoded.encode()) <= max_bytes:
        return out
    for row in out.get("relationships") or []:
        row["chart"] = {"dates": [], "left": [], "right": [], "omitted": True}
    return out


def downsample_chart(chart: dict[str, Any], limit: int) -> dict[str, Any]:
    dates = list(chart.get("dates") or [])
    if not dates:
        return dict(chart)
    if len(dates) <= limit:
        return {"dates": dates, "left": list(chart.get("left") or []),
                "right": list(chart.get("right") or []),
                "sampled_every": chart.get("sampled_every") or 1}
    step = max(1, (len(dates) + limit - 1) // limit)
    return {
        "dates": dates[::step][:limit],
        "left": list(chart.get("left") or [])[::step][:limit],
        "right": list(chart.get("right") or [])[::step][:limit],
        "sampled_every": int(chart.get("sampled_every") or 1) * step,
    }


def payload_bytes(payload: dict[str, Any]) -> int:
    return len(json.dumps(payload, separators=(",", ":"), default=str).encode())
