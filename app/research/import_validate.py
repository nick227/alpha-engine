"""Validate a mapped table. Never silently repair dates, duplicates or non-numeric values."""
from __future__ import annotations

from typing import Any

import pandas as pd

from app.research.import_detect import parse_number


class ValidationError(ValueError):
    def __init__(self, issues: list[dict[str, Any]]):
        self.issues = issues
        super().__init__("; ".join(i["message"] for i in issues[:8]))


def validate_mapping(frame: pd.DataFrame, mapping: dict[str, Any]) -> dict[str, Any]:
    issues: list[dict[str, Any]] = []
    applies = mapping.get("applies_at")
    values = list(mapping.get("values") or [])
    if not applies or applies not in frame.columns:
        issues.append(_issue("missing_applies_at", "applies_at column is required"))
    if not values:
        issues.append(_issue("missing_values", "at least one numeric value column is required"))
    for col in values:
        if col not in frame.columns:
            issues.append(_issue("unknown_column", f"unknown value column {col}"))
    avail = mapping.get("available_at")
    if avail and avail not in frame.columns:
        issues.append(_issue("unknown_column", f"unknown available_at column {avail}"))
    entity = mapping.get("entity")
    if entity and entity not in frame.columns:
        issues.append(_issue("unknown_column", f"unknown entity column {entity}"))
    if issues:
        raise ValidationError(issues)
    rows, issues = _rows(frame, mapping)
    if issues:
        raise ValidationError(issues)
    return {"rows": rows, "n": len(rows), "entities": sorted({r["entity"] for r in rows}),
            "values": values, "availability": mapping.get("availability") or "unknown"}


def _rows(frame: pd.DataFrame, mapping: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    issues = []
    rows = []
    seen: set[tuple[str, str, str]] = set()
    applies_col = mapping["applies_at"]
    avail_col = mapping.get("available_at")
    entity_col = mapping.get("entity")
    availability = mapping.get("availability") or ("declared" if avail_col else "unknown")
    for i, rec in frame.iterrows():
        applies = _date(rec[applies_col])
        if applies is None:
            issues.append(_issue("unparseable_date", f"row {int(i) + 2}: unparseable applies_at", row=int(i) + 2))
            continue
        if availability == "declared":
            available = _date(rec[avail_col]) if avail_col else None
            if available is None:
                issues.append(_issue("unparseable_available_at",
                                     f"row {int(i) + 2}: declared availability is missing or unparseable",
                                     row=int(i) + 2))
                continue
        else:
            available = applies
        entity = "" if not entity_col else str(rec[entity_col]).strip()
        if entity_col and entity == "":
            issues.append(_issue("missing_entity", f"row {int(i) + 2}: entity is empty", row=int(i) + 2))
            continue
        for col in mapping["values"]:
            num = parse_number(rec[col])
            if num is None and str(rec[col]).strip() not in {"", "nan", "None", "NaT"}:
                issues.append(_issue("non_numeric", f"row {int(i) + 2}: {col} is not numeric", row=int(i) + 2))
                continue
            if num is None:
                continue
            key = (col, entity, applies)
            if key in seen:
                issues.append(_issue("duplicate_observation",
                                     f"row {int(i) + 2}: duplicate {col} {entity} {applies}", row=int(i) + 2))
                continue
            seen.add(key)
            rows.append({"column": col, "entity": entity, "applies_at": applies,
                         "available_at": available, "value": num, "vintage": available})
    return rows, issues


def _date(value: Any) -> str | None:
    parsed = pd.to_datetime(value, errors="coerce", format="mixed")
    if pd.isna(parsed):
        return None
    return parsed.date().isoformat()


def _issue(code: str, message: str, **extra: Any) -> dict[str, Any]:
    return {"code": code, "message": message, **extra}
