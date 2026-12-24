"""PIT observation states: update identity from timestamps and vintage, not value inequality."""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from app.research import observations as O


def load_rows(conn, series: str, entity: str = "") -> pd.DataFrame:
    return pd.read_sql(
        "SELECT applies_at, available_at, value, vintage FROM observations "
        "WHERE series = ? AND entity = ? ORDER BY available_at, applies_at, vintage",
        conn, params=(series, entity),
    )


def pit_states(rows: pd.DataFrame, calendar: list[str], *, knowable: str) -> pd.DataFrame:
    if "vintage" not in rows.columns:
        rows = rows.copy()
        rows["vintage"] = rows["available_at"]
    if knowable in {"session_close", "unknown_availability", "descriptive_only"}:
        return _session_close(rows, calendar)
    return _asof_states(rows, calendar, strict=knowable != "available_at_inclusive")


def _session_close(rows: pd.DataFrame, calendar: list[str]) -> pd.DataFrame:
    work = rows.copy()
    work["applies_at"] = work["applies_at"].astype(str).str[:10]
    latest = work.drop_duplicates("applies_at", keep="last").set_index("applies_at")
    out = []
    prev = None
    for d in calendar:
        if d not in latest.index or not np.isfinite(float(latest.loc[d, "value"])):
            out.append(_row(d, np.nan, None, "missing"))
            continue
        rec = latest.loc[d]
        ident = _ident(rec, d)
        status = "updated" if ident != prev else "carried_forward"
        out.append(_row(d, float(rec["value"]), ident, status))
        prev = ident
    return pd.DataFrame(out).set_index("session")


def _asof_states(rows: pd.DataFrame, calendar: list[str], *, strict: bool) -> pd.DataFrame:
    if rows.empty:
        return pd.DataFrame([_row(d, np.nan, None, "missing") for d in calendar]).set_index("session")
    r = rows.sort_values(["available_at", "applies_at", "vintage"]).reset_index(drop=True)
    avail = r.available_at.astype(str).str[:10].to_numpy()
    applies = r.applies_at.astype(str).str[:10].to_numpy()
    vals = r.value.to_numpy(float)
    vint = r.vintage.astype(str).to_numpy()
    known: dict[str, tuple[float, str, str]] = {}
    latest_period = ""
    i = 0
    prev = None
    out = []
    for d in calendar:
        newly = False
        while i < len(r) and (avail[i] < d if strict else avail[i] <= d):
            known[applies[i]] = (vals[i], vint[i], avail[i])
            if applies[i] >= latest_period:
                latest_period = applies[i]
                newly = True
            i += 1
        if not latest_period or latest_period not in known or not np.isfinite(known[latest_period][0]):
            out.append(_row(d, np.nan, None, "missing"))
            continue
        val, vintage, available = known[latest_period]
        ident = f"{latest_period}|{vintage}|{available}"
        if prev is None or newly or ident != prev:
            status = "updated"
        else:
            status = "carried_forward"
        out.append(_row(d, float(val), ident, status))
        prev = ident
    return pd.DataFrame(out).set_index("session")


def _ident(rec: pd.Series, applies_at: str) -> str:
    vintage = rec["vintage"] if "vintage" in rec.index else rec["available_at"]
    return f"{applies_at[:10]}|{vintage}|{str(rec['available_at'])[:10]}"


def _row(session: str, value: float, ident: str | None, status: str) -> dict[str, Any]:
    return {"session": session, "value": value, "identity": ident, "status": status}


def status_counts(states: pd.DataFrame) -> dict[str, int]:
    vc = states["status"].value_counts()
    return {
        "n_updated": int(vc.get("updated", 0)),
        "n_carried_forward": int(vc.get("carried_forward", 0)),
        "n_missing": int(vc.get("missing", 0)),
        "n_sessions": int(len(states)),
    }


def descriptive_asof(rows: pd.DataFrame, calendar: list[str]) -> pd.Series:
    """Descriptive path using applies_at only. Not a point-in-time series."""
    return O.asof(rows.assign(available_at=rows["applies_at"]), calendar, strict=False)
