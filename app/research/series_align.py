"""Build an aligned analysis panel from two catalog datasets."""
from __future__ import annotations

from typing import Any

import pandas as pd

from app.research.series_panel import (
    PanelError, aggregate, coarser, coverage, load_dataset, native_panel, pit_values, transform,
)


def analysis_calendar(left: pd.DataFrame, right: pd.DataFrame, start: str, end: str,
                      lock_from: str | None, *, left_freq: str, right_freq: str) -> list[str]:
    l_dates = set(left["applies_at"].astype(str).str[:10])
    r_dates = set(right["applies_at"].astype(str).str[:10])
    if left_freq == right_freq:
        dates = sorted(l_dates & r_dates)
    else:
        dates = sorted(l_dates | r_dates)
    out = [d for d in dates if start <= d <= end]
    if lock_from:
        out = [d for d in out if d < lock_from]
    return out


def align_pair(conn, left_id: str, right_id: str, spec: dict[str, Any], *,
               owner_id: str = "", left_entity: str = "", right_entity: str = "") -> dict[str, Any]:
    left_rec = load_dataset(conn, left_id, owner_id=owner_id)
    right_rec = load_dataset(conn, right_id, owner_id=owner_id)
    period = spec["research_period"]
    lock = (spec.get("holdout") or {}).get("lock_from")
    l_native = native_panel(conn, left_rec, entity=left_entity)
    r_native = native_panel(conn, right_rec, entity=right_entity)
    l_freq = left_rec.get("frequency") or "daily"
    r_freq = right_rec.get("frequency") or "daily"
    calendar = analysis_calendar(l_native, r_native, period["start"], period["end"], lock,
                                 left_freq=l_freq, right_freq=r_freq)
    if not calendar:
        raise PanelError("research period has no overlapping native dates")
    freq = spec.get("alignment", {}).get("frequency") or coarser(
        "daily" if l_freq == "source" else l_freq, "daily" if r_freq == "source" else r_freq)
    l_pit = pit_values(l_native, calendar, knowable=left_rec["knowable"])
    r_pit = pit_values(r_native, calendar, knowable=right_rec["knowable"])
    l_agg = aggregate(l_pit, calendar, freq, left_rec.get("aggregation") or "last")
    r_agg = aggregate(r_pit, calendar, freq, right_rec.get("aggregation") or "last")
    l_tf = spec["left"]["transform"]
    r_tf = spec["right"]["transform"]
    l_x = transform(l_agg, l_tf, unit=left_rec.get("unit") or "")
    r_x = transform(r_agg, r_tf, unit=right_rec.get("unit") or "")
    idx = l_x.index.union(r_x.index).sort_values()
    left_a, right_a = l_x.reindex(idx), r_x.reindex(idx)
    paired = pd.DataFrame({"left": left_a, "right": right_a})
    complete = paired.dropna()
    return {
        "frequency": freq, "calendar": list(idx),
        "left": left_a, "right": right_a, "paired": complete,
        "left_meta": _meta(left_rec, l_tf), "right_meta": _meta(right_rec, r_tf),
        "coverage": {
            "left": coverage(l_agg), "right": coverage(r_agg),
            "overlap_n": int(complete.shape[0]),
            "overlap_start": None if complete.empty else str(complete.index[0]),
            "overlap_end": None if complete.empty else str(complete.index[-1]),
            "lock_from": lock, "research_period": period,
        },
        "level_left": l_agg.reindex(idx), "level_right": r_agg.reindex(idx),
        "publication": {"left": _delays(l_native, period), "right": _delays(r_native, period)},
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
    }
