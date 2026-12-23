"""Persist research_result/v1 next to Findings. Finding hashes stay unchanged."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from app.research.correlation_io import write_json
from app.research.result_contract import from_compare, from_discover, from_event


def write_compare_result(dest: Path, finding: dict[str, Any], chart: dict[str, Any] | None) -> dict[str, Any]:
    payload = from_compare(finding, chart=chart)
    write_json(dest / "result.json", payload)
    return payload


def write_discover_result(dest: Path, finding: dict[str, Any], charts: dict[str, Any] | None) -> dict[str, Any]:
    payload = from_discover(finding, charts=charts)
    write_json(dest / "result.json", payload)
    return payload


def write_event_result(dest: Path, finding: dict[str, Any]) -> dict[str, Any]:
    payload = from_event(finding)
    write_json(dest / "result.json", payload)
    return payload


def chart_from_panel(panel: dict[str, Any], *, limit: int = 800) -> dict[str, Any]:
    paired = panel.get("paired")
    if paired is None or paired.empty:
        return {"dates": [], "left": [], "right": []}
    step = max(1, int(len(paired) / limit) + (1 if len(paired) > limit else 0))
    view = paired.iloc[::step]
    return {
        "dates": [str(i) for i in view.index],
        "left": [None if v != v else float(v) for v in view["left"]],
        "right": [None if v != v else float(v) for v in view["right"]],
        "sampled_every": step,
    }
