"""Decide which catalog or private datasets can enter Compare and Discover."""
from __future__ import annotations

from typing import Any

from app.research import warehouse as WH
from app.research.dataset_meta import display_fields
from app.research.dataset_names import display_name
from app.research.owner_store import parse_provenance
from app.research.series_panel import ETF_BARS, native_panel

ENTITY_DATASETS = frozenset({"wiki_pageviews", "apewisdom_mentions", "sec_edgar_xbrl"})
SERIES_MAP = {"sec_edgar_xbrl": None}


def list_visible(conn, *, owner_id: str = "") -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT dataset_id FROM datasets ORDER BY dataset_id"
    ).fetchall()
    out = []
    for (dataset_id,) in rows:
        rec = WH.get_dataset(conn, dataset_id)
        vis = rec.get("visibility") or "catalog"
        if vis == "private" and (rec.get("owner_id") or "") != owner_id:
            continue
        if vis not in {"catalog", "private"}:
            continue
        out.append(rec)
    return out


def classify(conn, rec: dict[str, Any], *, start: str, end: str, lock_from: str | None,
             entity: str = "", min_n: int = 40) -> dict[str, Any]:
    dataset_id = rec["dataset_id"]
    item = {
        "dataset_id": dataset_id, "name": display_name(dataset_id, entity=entity,
                                                       title=parse_provenance(rec).get("title") or ""),
        "frequency": rec.get("frequency"), "transform": rec.get("default_transform") or "pct_change",
        "entity": entity, "knowable": rec.get("knowable"),
        **display_fields(rec),
    }
    reason = _exclude_reason(conn, rec, start=start, end=end, lock_from=lock_from,
                             entity=entity, min_n=min_n)
    if reason:
        return {**item, "eligible": False, "reason": reason}
    return {**item, "eligible": True, "reason": None}


def inventory(conn, *, start: str, end: str, lock_from: str | None, owner_id: str = "",
              entities: dict[str, str] | None = None, min_n: int = 40) -> dict[str, Any]:
    entities = entities or {}
    eligible, excluded = [], []
    for rec in list_visible(conn, owner_id=owner_id):
        entity = entities.get(rec["dataset_id"], "")
        row = classify(conn, rec, start=start, end=end, lock_from=lock_from, entity=entity, min_n=min_n)
        (eligible if row["eligible"] else excluded).append(row)
    return {"eligible": eligible, "excluded": excluded,
            "n_eligible": len(eligible), "n_excluded": len(excluded)}


def _exclude_reason(conn, rec: dict[str, Any], *, start: str, end: str, lock_from: str | None,
                    entity: str, min_n: int) -> str | None:
    if rec.get("kind") != "observation":
        return "not_observation"
    dataset_id = rec["dataset_id"]
    if dataset_id == "sec_edgar_xbrl":
        return "series_not_mapped"
    if dataset_id in ENTITY_DATASETS and not entity:
        return "entity_required"
    if rec.get("source_kind") == "etf_bars" and not ETF_BARS.exists():
        return "etf_bars_missing"
    try:
        frame = native_panel(conn, rec, entity=entity)
    except Exception as exc:
        return f"unreadable:{exc}"
    if frame.empty:
        return "no_observations"
    dates = frame["applies_at"].astype(str).str[:10]
    hi = end if not lock_from else min(end, _prev_day(lock_from))
    n = int(((dates >= start) & (dates <= hi)).sum())
    if n < min_n:
        return "insufficient_coverage"
    return None


def _prev_day(lock_from: str) -> str:
    import pandas as pd
    return (pd.Timestamp(lock_from) - pd.Timedelta(days=1)).date().isoformat()
