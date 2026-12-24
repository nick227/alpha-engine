"""Display metadata for Explore dataset lists, inspect and previews."""
from __future__ import annotations

from typing import Any

from app.research.availability import basis
from app.research.owner_store import parse_provenance

DELAY = {
    "realtime_start": "ALFRED vintage day; usable from the next session",
    "session_close": "session close",
    "publication_lag": "estimated from the source's usual release schedule",
    "next_session": "available from the next session",
    "sec_filed": "SEC filing date",
    "unknown_availability": "availability unknown; descriptive only",
}


def display_fields(rec: dict[str, Any]) -> dict[str, Any]:
    prov = parse_provenance(rec)
    knowable = rec.get("knowable") or ""
    return {
        "unit": rec.get("unit") or "",
        "licence": rec.get("licence") or "",
        "aggregation": rec.get("aggregation") or "",
        "source": prov.get("source") or rec.get("source_kind") or "",
        "publication_delay": DELAY.get(knowable, knowable),
        "geography": rec.get("geography") or "",
        **basis(rec),
    }


def entity_ids(conn, rec: dict[str, Any]) -> list[str]:
    dataset_id = rec["dataset_id"]
    series = rec.get("series") or parse_provenance(rec).get("series") or (
        dataset_id.split(":", 1)[1] if dataset_id.startswith("alfred:") else dataset_id)
    rows = conn.execute(
        "SELECT DISTINCT entity FROM observations WHERE series = ? AND entity != '' ORDER BY entity",
        (series,),
    ).fetchall()
    return [row[0] for row in rows]


def last_updated(frame) -> str | None:
    if frame is None or frame.empty:
        return None
    stamps = frame["available_at"].astype(str).str[:10]
    return str(stamps.max())
