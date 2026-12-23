"""PIT series panels: load, aggregate by declared semantics, transform, align. Domain-independent."""
from __future__ import annotations

import json
from typing import Any

import numpy as np
import pandas as pd

from app.research import observations as O
from app.research import warehouse as WH
from app.research.pit_data import WAREHOUSE

ETF_BARS = WAREHOUSE.parent / "etf" / "etf_bars.parquet"
FREQ_RANK = {"daily": 1, "weekly": 2, "monthly": 3, "quarterly": 4, "source": 1}
TRANSFORMS = frozenset({"level", "diff", "pct_change", "rate_pp", "rate_bp", "count_change"})
AGGREGATIONS = frozenset({"last", "sum", "mean", "published", "count"})


class PanelError(ValueError):
    pass


class AccessError(PermissionError):
    pass


def load_dataset(conn, dataset_id: str, *, owner_id: str = "") -> dict[str, Any]:
    rec = WH.get_dataset(conn, dataset_id)
    if rec is None:
        raise PanelError(f"unknown dataset {dataset_id}")
    vis = rec.get("visibility") or "catalog"
    if vis == "private" and (rec.get("owner_id") or "") != owner_id:
        raise AccessError("private dataset is not visible to this owner")
    if vis not in {"catalog", "private"}:
        raise AccessError(f"unknown visibility {vis}")
    return rec


def native_panel(conn, rec: dict[str, Any], *, entity: str = "") -> pd.DataFrame:
    if rec.get("source_kind") == "etf_bars":
        ticker = rec["dataset_id"].split(":", 1)[1]
        bars = pd.read_parquet(ETF_BARS)
        frame = pd.DataFrame({
            "applies_at": bars["d"].astype(str), "available_at": bars["d"].astype(str),
            "value": bars[ticker].astype(float), "vintage": bars["d"].astype(str),
        })
        return frame.dropna()
    from app.research.series_states import load_rows

    dataset_id = rec["dataset_id"]
    prov = rec.get("provenance") or {}
    if isinstance(prov, str):
        prov = json.loads(prov or "{}")
    series = rec.get("series") or prov.get("series") or (
        dataset_id.split(":", 1)[1] if dataset_id.startswith("alfred:") else dataset_id)
    if entity == "" and rec.get("entity"):
        entity = rec["entity"]
    if entity == "":
        ents = [r[0] for r in conn.execute(
            "SELECT DISTINCT entity FROM observations WHERE series = ?", (series,))]
        if len(ents) > 1 or (len(ents) == 1 and ents[0] != ""):
            raise PanelError(f"{dataset_id} has an entity dimension; select entity")
    return load_rows(conn, series, entity)


def pit_values(rows: pd.DataFrame, calendar: list[str], *, knowable: str) -> pd.Series:
    strict = knowable != "session_close"
    if knowable == "session_close":
        s = rows.drop_duplicates("applies_at", keep="last").set_index("applies_at")["value"]
        return pd.Series([s.get(d, np.nan) for d in calendar], index=calendar, dtype=float)
    return O.asof(rows, calendar, strict=strict)


def period_key(dates: pd.Series, frequency: str) -> pd.Series:
    dt = pd.to_datetime(dates)
    if frequency == "daily":
        return dt.dt.strftime("%Y-%m-%d")
    if frequency == "weekly":
        return dt.dt.strftime("%G-W%V")
    if frequency == "monthly":
        return dt.dt.strftime("%Y-%m")
    if frequency == "quarterly":
        return dt.dt.to_period("Q").astype(str)
    return dt.dt.strftime("%Y-%m-%d")


def aggregate(values: pd.Series, calendar: list[str], frequency: str, how: str) -> pd.Series:
    if how not in AGGREGATIONS:
        raise PanelError(f"unknown aggregation {how}")
    keys = period_key(pd.Series(calendar), frequency)
    frame = pd.DataFrame({"key": keys.to_numpy(), "value": values.to_numpy()})
    if how in {"last", "published"}:
        out = frame.groupby("key", sort=True)["value"].last()
    elif how in {"sum", "count"}:
        out = frame.groupby("key", sort=True)["value"].sum(min_count=1)
    else:
        out = frame.groupby("key", sort=True)["value"].mean()
    return out


def transform(series: pd.Series, kind: str, *, unit: str = "") -> pd.Series:
    if kind not in TRANSFORMS:
        raise PanelError(f"unknown transform {kind}")
    if kind == "level":
        return series.astype(float)
    if kind == "pct_change":
        prev = series.shift(1)
        out = series / prev - 1.0
        return out.where(prev != 0)
    delta = series.diff()
    if kind == "rate_bp" and unit == "percent":
        return delta * 100.0
    return delta


def coarser(a: str, b: str) -> str:
    ra, rb = FREQ_RANK.get(a, 1), FREQ_RANK.get(b, 1)
    return a if ra >= rb else b


def coverage(series: pd.Series) -> dict[str, Any]:
    known = series.dropna()
    return {
        "n": int(known.shape[0]),
        "start": None if known.empty else str(known.index[0]),
        "end": None if known.empty else str(known.index[-1]),
        "missing": int(series.isna().sum()),
    }
