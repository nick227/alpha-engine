"""Change calculations on update events and shared intervals. Carry-forward is not a zero change."""
from __future__ import annotations

import numpy as np
import pandas as pd

from app.research.series_panel import transform


def update_changes(states: pd.DataFrame, kind: str, *, unit: str = "") -> pd.DataFrame:
    """Emit a change only when observation identity updates.

    A new vintage with the same numeric value is a true zero change.
    A carried-forward session is omitted, not recorded as zero.
    Interval length is the number of calendar steps since the previous update.
    """
    rows = []
    prev_val = None
    prev_session = None
    prev_i = None
    sessions = list(states.index)
    for i, session in enumerate(sessions):
        rec = states.loc[session]
        if rec["status"] != "updated" or not np.isfinite(rec["value"]):
            continue
        if prev_val is not None:
            series = pd.Series([prev_val, float(rec["value"])])
            chg = transform(series, kind, unit=unit).iloc[1]
            rows.append({
                "session": session, "change": chg, "interval_steps": i - prev_i,
                "from_session": prev_session, "true_zero": bool(chg == 0) if pd.notna(chg) else False,
            })
        prev_val, prev_session, prev_i = float(rec["value"]), session, i
    if not rows:
        return pd.DataFrame(columns=["change", "interval_steps", "from_session", "true_zero"])
    return pd.DataFrame(rows).set_index("session")


def interval_changes(states: pd.DataFrame, anchors: list[str], kind: str, *, unit: str = "") -> pd.Series:
    """Change of the PIT level between consecutive anchor sessions."""
    levels = states["value"]
    out = {}
    prev = None
    for session in anchors:
        if session not in levels.index or not np.isfinite(levels.loc[session]):
            prev = session
            continue
        if prev is not None and prev in levels.index and np.isfinite(levels.loc[prev]):
            series = pd.Series([float(levels.loc[prev]), float(levels.loc[session])])
            out[session] = transform(series, kind, unit=unit).iloc[1]
        prev = session
    return pd.Series(out, dtype=float)


def anchor_sessions(left: pd.DataFrame, right: pd.DataFrame, left_freq: str, right_freq: str) -> list[str]:
    left_upd = [d for d, s in left["status"].items() if s == "updated"]
    right_upd = [d for d, s in right["status"].items() if s == "updated"]
    if left_freq == right_freq == "daily" and len(left_upd) > 0.8 * len(left) and len(right_upd) > 0.8 * len(right):
        return sorted(set(left_upd) & set(right_upd))
    if len(left_upd) <= len(right_upd):
        return left_upd
    return right_upd
