"""research_result/v1: UI-facing projection of Compare, Discover and event Findings."""
from __future__ import annotations

from typing import Any

from app.research.dataset_names import display_name

CONTRACT = "research_result/v1"
STRENGTH = ((0.5, "strong"), (0.3, "moderate"), (0.1, "weak"), (0.0, "none"))


def from_compare(finding: dict[str, Any], *, chart: dict[str, Any] | None = None) -> dict[str, Any]:
    left, right = finding.get("left") or {}, finding.get("right") or {}
    rows = [_relationship(finding, row, left, right, chart) for row in finding.get("findings") or []]
    return _base(finding, kind="comparison", relationships=rows, claim=_claim(finding))


def from_discover(finding: dict[str, Any], *, charts: dict[str, Any] | None = None) -> dict[str, Any]:
    left = finding.get("left") or {}
    charts = charts or {}
    rows = []
    for row in finding.get("associations") or []:
        right = {"dataset_id": row.get("right_dataset_id"), "entity": row.get("right_entity", "")}
        rows.append(_relationship(finding, row, left, right, charts.get(row.get("right_dataset_id"))))
    payload = _base(finding, kind="discovery", relationships=rows, claim="exploratory")
    payload["eligible"] = finding.get("eligible") or []
    payload["excluded"] = finding.get("excluded") or []
    payload["execution_seconds"] = finding.get("execution_seconds")
    return payload


def from_event(finding: dict[str, Any]) -> dict[str, Any]:
    rows = []
    for row in finding.get("findings") or []:
        rows.append({
            "left_name": row.get("hypothesis_id"),
            "right_name": row.get("asset"),
            "horizon_sessions": row.get("horizon"),
            "direction": _event_direction(row.get("effect")),
            "strength": _strength(row.get("effect")),
            "observation_count": row.get("n_independent"),
            "effect": row.get("effect"),
            "uncertainty": {"ci95": row.get("ci95"), "p": row.get("p"), "p_adj": row.get("p_holm")},
            "stability": {"split_half_same_sign": row.get("split_half_same_sign")},
            "validation_status": row.get("verdict"),
            "chart": {"sessions": row.get("independent_sessions") or [],
                      "contradictions": [c.get("session") for c in row.get("contradictions") or []]},
        })
    payload = {
        "contract": CONTRACT, "kind": "event_analysis", "id": finding.get("study_id"),
        "claim_level": "independently_validated",
        "comparison_period": None, "methodology": "event_study/v1",
        "methodology_ref": "docs/research/EVENT_STUDY.md",
        "relationships": rows, "validation_status_counts": finding.get("verdict_counts"),
        "finding_sha256": finding.get("finding_sha256"),
    }
    return payload


def _base(finding: dict[str, Any], *, kind: str, relationships: list[dict[str, Any]],
          claim: str) -> dict[str, Any]:
    period = finding.get("research_period") or {}
    return {
        "contract": CONTRACT, "kind": kind, "id": finding.get("id"),
        "claim_level": claim, "comparison_period": period,
        "holdout_lock_from": (finding.get("holdout") or {}).get("lock_from"),
        "methodology": finding.get("methodology") or "correlation/v2",
        "methodology_ref": "docs/research/CORRELATION.md",
        "relationships": relationships,
        "finding_sha256": finding.get("finding_sha256"),
        "research_claim": finding.get("research_claim"),
        "limitations": (finding.get("availability") or {}).get("limitations") or [],
    }


def _relationship(finding: dict[str, Any], row: dict[str, Any], left: dict[str, Any],
                  right: dict[str, Any], chart: dict[str, Any] | None) -> dict[str, Any]:
    sample = (row.get("coverage") or finding.get("coverage") or {}).get("sample") or finding.get("sample") or {}
    return {
        "left_name": display_name(left.get("dataset_id") or "", entity=left.get("entity") or ""),
        "right_name": display_name(right.get("dataset_id") or "", entity=right.get("entity") or ""),
        "left_dataset_id": left.get("dataset_id"), "right_dataset_id": right.get("dataset_id"),
        "method": row.get("method"), "lag": row.get("lag"),
        "direction": _direction(row.get("direction"), row.get("lag")),
        "strength": _strength(row.get("r")),
        "relationship_strength": row.get("r"),
        "observation_count": row.get("n"),
        "sample": sample,
        "uncertainty": {"ci95": row.get("ci95"), "p": row.get("p"), "p_adj": row.get("p_adj"),
                        "adjust": row.get("adjust")},
        "stability": row.get("rolling"),
        "validation_status": row.get("verdict"),
        "chart": chart or {},
    }


def _claim(finding: dict[str, Any]) -> str:
    if finding.get("research_claim") == "descriptive_only" or finding.get("pit_status") == "descriptive_only":
        return "descriptive"
    if finding.get("mode") == "confirmatory":
        if finding.get("research_claim") == "pit_estimated":
            return "validated_estimated_timing"
        return "independently_validated"
    return "exploratory"


def _direction(direction: str | None, lag: Any) -> str:
    if direction == "direct":
        lead = "left leads right; " if lag else ""
        return lead + "move together"
    if direction == "inverse":
        lead = "left leads right; " if lag else ""
        return lead + "move oppositely"
    return "unclear"


def _event_direction(effect: Any) -> str:
    if effect is None:
        return "unclear"
    return "higher than baseline" if effect > 0 else "lower than baseline"


def _strength(value: Any) -> str:
    if value is None:
        return "unknown"
    mag = abs(float(value))
    for cut, label in STRENGTH:
        if mag >= cut:
            return label
    return "none"
