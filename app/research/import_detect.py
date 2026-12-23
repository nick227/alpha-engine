"""Propose column mappings, types, date formats and frequency. Ambiguity requires confirmation."""
from __future__ import annotations

from typing import Any

import pandas as pd

DATE_HINTS = ("date", "day", "time", "period", "applies", "timestamp", "dt")
AVAIL_HINTS = ("available", "published", "release", "knowable", "vintage")
ENTITY_HINTS = ("entity", "ticker", "symbol", "id", "name", "route", "station")
GEO_HINTS = ("geo", "country", "state", "city", "region", "location")
CAT_HINTS = ("category", "type", "class", "segment")


def propose_mapping(frame: pd.DataFrame) -> dict[str, Any]:
    cols = [str(c) for c in frame.columns]
    date_cols = [c for c in cols if _hint(c, DATE_HINTS) or _date_share(frame[c]) >= 0.8]
    avail_cols = [c for c in cols if _hint(c, AVAIL_HINTS)]
    entity_cols = [c for c in cols if _hint(c, ENTITY_HINTS) and c not in date_cols]
    geo_cols = [c for c in cols if _hint(c, GEO_HINTS)]
    cat_cols = [c for c in cols if _hint(c, CAT_HINTS)]
    numeric_cols = [c for c in cols if c not in set(date_cols + avail_cols + entity_cols + geo_cols + cat_cols)
                    and _numeric_share(frame[c]) >= 0.8]
    ambiguities = []
    if len(date_cols) != 1:
        ambiguities.append({"code": "ambiguous_date_column", "candidates": date_cols,
                            "action": "confirm applies_at column"})
    if len(avail_cols) > 1:
        ambiguities.append({"code": "ambiguous_available_at", "candidates": avail_cols,
                            "action": "confirm available_at column or declare unknown"})
    if not numeric_cols:
        ambiguities.append({"code": "no_numeric_series", "candidates": cols,
                            "action": "confirm value columns"})
    mapping = {
        "applies_at": date_cols[0] if len(date_cols) == 1 else None,
        "available_at": avail_cols[0] if len(avail_cols) == 1 else None,
        "values": numeric_cols,
        "entity": entity_cols[0] if len(entity_cols) == 1 else None,
        "geography": geo_cols[0] if len(geo_cols) == 1 else None,
        "category": cat_cols[0] if len(cat_cols) == 1 else None,
        "availability": "declared" if len(avail_cols) == 1 else "unknown",
    }
    freq, date_format = None, None
    if mapping["applies_at"]:
        parsed = pd.to_datetime(frame[mapping["applies_at"]], errors="coerce", format="mixed")
        date_format = "mixed"
        freq = detect_frequency(parsed.dropna())
    return {"mapping": mapping, "ambiguities": ambiguities, "frequency": freq,
            "date_format": date_format, "columns": cols,
            "requires_confirmation": bool(ambiguities)}


def detect_frequency(dates: pd.Series) -> str:
    if dates.empty:
        return "irregular"
    delta = dates.sort_values().diff().dt.days.dropna()
    if delta.empty:
        return "irregular"
    med = float(delta.median())
    if delta.std() > max(2.0, med):
        return "irregular"
    if med <= 1.5:
        return "daily"
    if med <= 8:
        return "weekly"
    if med <= 35:
        return "monthly"
    if med <= 100:
        return "quarterly"
    return "irregular"


def parse_number(value: Any) -> float | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = str(value).strip()
    if text == "" or text.lower() in {"na", "n/a", "null", "none", "."}:
        return None
    text = text.replace(",", "").replace("$", "").replace("%", "")
    try:
        return float(text)
    except ValueError:
        return None


def _hint(name: str, hints: tuple[str, ...]) -> bool:
    lower = name.lower()
    return any(h in lower for h in hints)


def _date_share(series: pd.Series) -> float:
    parsed = pd.to_datetime(series, errors="coerce", format="mixed")
    return float(parsed.notna().mean()) if len(series) else 0.0


def _numeric_share(series: pd.Series) -> float:
    ok = series.map(lambda v: parse_number(v) is not None)
    return float(ok.mean()) if len(series) else 0.0
