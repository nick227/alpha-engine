"""Build an aligned analysis panel from two catalog or private datasets."""
from __future__ import annotations

from typing import Any

import pandas as pd

from app.research.series_change import anchor_sessions, interval_changes
from app.research.series_panel import (
    PanelError, aggregate, coarser, coverage, load_dataset, native_panel, transform,
)
from app.research.series_states import pit_states, status_counts

METHODOLOGY = "correlation/v2"


def analysis_calendar(left: pd.DataFrame, right: pd.DataFrame, start: str, end: str,
                      lock_from: str | None, *, left_freq: str, right_freq: str) -> list[str]:
    l_dates = set(left["applies_at"].astype(str).str[:10])
    r_dates = set(right["applies_at"].astype(str).str[:10])
    dates = sorted(l_dates & r_dates) if left_freq == right_freq else sorted(l_dates | r_dates)
    out = [d for d in dates if start <= d <= end]
    if lock_from:
        out = [d for d in out if d < lock_from]
    return out


def align_pair(conn, left_id: str, right_id: str, spec: dict[str, Any], *,
               owner_id: str = "", left_entity: str = "", right_entity: str = "",
               left_conn=None, right_conn=None, versions: dict[str, int] | None = None) -> dict[str, Any]:
    lconn, rconn = left_conn or conn, right_conn or conn
    left_rec = _pin(load_dataset(lconn, left_id, owner_id=owner_id), versions)
    right_rec = _pin(load_dataset(rconn, right_id, owner_id=owner_id), versions)
    _guard_pit(spec, left_rec, right_rec)
    period = spec["research_period"]
    lock = (spec.get("holdout") or {}).get("lock_from")
    l_native = native_panel(lconn, left_rec, entity=left_entity or spec["left"].get("entity", ""))
    r_native = native_panel(rconn, right_rec, entity=right_entity or spec["right"].get("entity", ""))
    if spec["left"].get("series"):
        left_rec = dict(left_rec)
        left_rec["series"] = spec["left"]["series"]
        l_native = native_panel(lconn, left_rec, entity=left_entity or spec["left"].get("entity", ""))
    if spec["right"].get("series"):
        right_rec = dict(right_rec)
        right_rec["series"] = spec["right"]["series"]
        r_native = native_panel(rconn, right_rec, entity=right_entity or spec["right"].get("entity", ""))
    l_freq = left_rec.get("frequency") or "daily"
    r_freq = right_rec.get("frequency") or "daily"
    calendar = analysis_calendar(l_native, r_native, period["start"], period["end"], lock,
                                 left_freq=l_freq, right_freq=r_freq)
    if not calendar:
        raise PanelError("research period has no overlapping native dates")
    freq = spec.get("alignment", {}).get("frequency") or coarser(
        "daily" if l_freq in {"source", "irregular"} else l_freq,
        "daily" if r_freq in {"source", "irregular"} else r_freq)
    l_states = pit_states(l_native, calendar, knowable=left_rec["knowable"])
    r_states = pit_states(r_native, calendar, knowable=right_rec["knowable"])
    l_agg = aggregate(l_states["value"], calendar, freq, left_rec.get("aggregation") or "last")
    r_agg = aggregate(r_states["value"], calendar, freq, right_rec.get("aggregation") or "last")
    l_tf, r_tf = spec["left"]["transform"], spec["right"]["transform"]
    if l_tf == "level" and r_tf == "level":
        left_a, right_a = transform(l_agg, l_tf), transform(r_agg, r_tf)
        anchors = list(left_a.index)
    else:
        anchors = anchor_sessions(l_states, r_states, l_freq, r_freq)
        left_a = interval_changes(l_states, anchors, l_tf, unit=left_rec.get("unit") or "")
        right_a = interval_changes(r_states, anchors, r_tf, unit=right_rec.get("unit") or "")
    idx = left_a.index.union(right_a.index).sort_values()
    left_a, right_a = left_a.reindex(idx), right_a.reindex(idx)
    complete = pd.DataFrame({"left": left_a, "right": right_a}).dropna()
    counts = _pair_counts(l_states, r_states, complete)
    return {
        "frequency": freq, "calendar": list(idx), "methodology": METHODOLOGY,
        "left": left_a, "right": right_a, "paired": complete,
        "left_meta": _meta(left_rec, l_tf), "right_meta": _meta(right_rec, r_tf),
        "coverage": {
            "left": {**coverage(l_agg), **status_counts(l_states)},
            "right": {**coverage(r_agg), **status_counts(r_states)},
            "overlap_n": int(complete.shape[0]),
            "overlap_start": None if complete.empty else str(complete.index[0]),
            "overlap_end": None if complete.empty else str(complete.index[-1]),
            "lock_from": lock, "research_period": period, "sample": counts,
            "independence_note": "Updated or paired counts are not statistically independent sample sizes.",
        },
        "level_left": l_agg.reindex(l_agg.index.union(r_agg.index).sort_values()),
        "level_right": r_agg.reindex(l_agg.index.union(r_agg.index).sort_values()),
        "publication": {"left": _delays(l_native, period), "right": _delays(r_native, period)},
        "pit_status": _pit_status(left_rec, right_rec),
        "availability": _availability(left_rec, right_rec),
    }


def _availability(left: dict[str, Any], right: dict[str, Any]) -> dict[str, Any]:
    from app.research.availability import basis, limitations
    from app.research.dataset_names import display_name

    out: dict[str, Any] = {"limitations": []}
    for side, rec in (("left", left), ("right", right)):
        out[side] = basis(rec)
        out["limitations"] += limitations(rec, display_name(rec["dataset_id"], entity=rec.get("entity") or ""))
    return out


def _pin(rec: dict[str, Any], versions: dict[str, int] | None) -> dict[str, Any]:
    if not versions or rec["dataset_id"] not in versions:
        return rec
    pinned = dict(rec)
    pinned["series"] = f"{rec['dataset_id']}#v{int(versions[rec['dataset_id']])}"
    return pinned


def _guard_pit(spec: dict[str, Any], left: dict[str, Any], right: dict[str, Any]) -> None:
    descriptive = [r["dataset_id"] for r in (left, right)
                   if (r.get("knowable") or "") in {"unknown_availability", "descriptive_only"}]
    if descriptive and spec.get("mode") == "confirmatory":
        raise PanelError("confirmatory Compare requires point-in-time availability: " + ",".join(descriptive))


def _pit_status(left: dict[str, Any], right: dict[str, Any]) -> str:
    from app.research.availability import pit_status

    return pit_status(left, right)


def _pair_counts(left: pd.DataFrame, right: pd.DataFrame, complete: pd.DataFrame) -> dict[str, int]:
    return {
        "n_paired": int(len(complete)),
        "n_updated_left": int((left["status"] == "updated").sum()),
        "n_updated_right": int((right["status"] == "updated").sum()),
        "n_carried_forward_left": int((left["status"] == "carried_forward").sum()),
        "n_carried_forward_right": int((right["status"] == "carried_forward").sum()),
        "n_missing_left": int((left["status"] == "missing").sum()),
        "n_missing_right": int((right["status"] == "missing").sum()),
    }


def _delays(rows: pd.DataFrame, period: dict[str, str]) -> dict[str, Any]:
    if rows.empty:
        return {"n": 0}
    applies = rows["applies_at"].astype(str).str[:10]
    rows = rows[(applies >= period["start"]) & (applies <= period["end"])]
    if rows.empty:
        return {"n": 0}
    lag = (pd.to_datetime(rows["available_at"].astype(str).str[:10])
           - pd.to_datetime(rows["applies_at"].astype(str).str[:10])).dt.days
    return {"n": int(len(lag)), "median_days": float(lag.median()),
            "p10_days": float(lag.quantile(0.1)), "p90_days": float(lag.quantile(0.9))}


def _meta(rec: dict[str, Any], transform_name: str) -> dict[str, Any]:
    return {
        "dataset_id": rec["dataset_id"], "frequency": rec.get("frequency"),
        "unit": rec.get("unit"), "aggregation": rec.get("aggregation"),
        "transform": transform_name, "knowable": rec.get("knowable"),
        "visibility": rec.get("visibility"), "owner_id": rec.get("owner_id"),
        "series": rec.get("series"),
    }
