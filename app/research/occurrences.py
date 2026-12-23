"""Match Conditions against the warehouse using available_at, never applies_at alone.

An Occurrence records both clocks:
  applies_at    when the underlying fact happened
  available_at  when that fact became knowable
  session       the first session on which the condition was true at the close

Delayed releases are occurrences on the availability session, not on applies_at.
"""
from __future__ import annotations

import json
import sqlite3
from typing import Any

import numpy as np
import pandas as pd

from app.research import observations as O
from app.research.conditions import UnsupportedCondition, parse


def match(conn: sqlite3.Connection, spec: dict[str, Any], sessions: list[str]) -> list[dict[str, Any]]:
    cond = parse(spec)
    return _match(conn, cond, sessions)


def _match(conn: sqlite3.Connection, cond: dict[str, Any], sessions: list[str]) -> list[dict[str, Any]]:
    kind = cond["kind"]
    if kind == "observation":
        return _observation(conn, cond, sessions)
    if kind == "event":
        return _event(conn, cond, sessions)
    if kind in {"all", "any"}:
        parts = [_match(conn, c, sessions) for c in cond["children"]]
        return _compound(parts, sessions, require_all=(kind == "all"), cond=cond)
    if kind == "geo":
        child = dict(cond["child"])
        child["geography"] = cond["geography"]
        return _match(conn, parse(child), sessions)
    if kind == "within":
        raise UnsupportedCondition(
            "within matching is not implemented; refusing to evaluate the child as if the window succeeded"
        )
    if kind == "sequence":
        return _sequence(conn, cond, sessions)
    raise ValueError(kind)


def _observation(conn: sqlite3.Connection, cond: dict[str, Any], sessions: list[str]) -> list[dict[str, Any]]:
    rows = O.load(conn, cond["series"], cond.get("entity", ""))
    values = O.asof(rows, sessions, strict=bool(cond.get("strict", True)))
    lookback = int(cond["lookback"])
    transform = cond["transform"]
    raw = values.to_numpy(float)
    score = np.full(len(sessions), np.nan)
    if transform == "level":
        score = raw
    elif transform == "change":
        score[lookback:] = raw[lookback:] - raw[:-lookback]
    else:
        chg = np.full(len(sessions), np.nan)
        chg[lookback:] = raw[lookback:] - raw[:-lookback]
        vol_n = int(cond["vol_lookback"])
        for i in range(len(sessions)):
            window = chg[max(0, i - vol_n):i]
            window = window[np.isfinite(window)]
            if len(window) >= max(10, vol_n // 3) and np.isfinite(chg[i]):
                sd = float(np.std(window, ddof=1))
                score[i] = chg[i] / sd if sd > 0 else np.nan
    if cond["threshold_kind"] == "sigma" and transform != "zscore":
        score = _as_zscore(score, int(cond["vol_lookback"]))
    thresh = _threshold(cond, score)
    out = []
    prev = False
    for i, d in enumerate(sessions):
        hit = bool(np.isfinite(score[i]) and _cmp(score[i], cond["comparator"], thresh[i]))
        if hit and not prev:
            applies, available = _clocks(rows, d, strict=bool(cond.get("strict", True)))
            out.append(_occ(cond, d, applies, available, float(score[i]), float(raw[i]) if np.isfinite(raw[i]) else None))
        prev = hit
    return out


def _as_zscore(series: np.ndarray, vol_n: int) -> np.ndarray:
    out = np.full(len(series), np.nan)
    for i in range(len(series)):
        window = series[max(0, i - vol_n):i]
        window = window[np.isfinite(window)]
        if len(window) >= max(10, vol_n // 3) and np.isfinite(series[i]):
            sd = float(np.std(window, ddof=1))
            out[i] = series[i] / sd if sd > 0 else np.nan
    return out


def _threshold(cond: dict[str, Any], score: np.ndarray) -> np.ndarray:
    return np.full(len(score), float(cond.get("threshold", 2.0)))


def _cmp(value: float, comparator: str, threshold: float) -> bool:
    if comparator == "gte":
        return value >= threshold
    if comparator == "lte":
        return value <= threshold
    if comparator == "gt":
        return value > threshold
    if comparator == "lt":
        return value < threshold
    return abs(value) >= threshold


def _clocks(rows: pd.DataFrame, session: str, *, strict: bool) -> tuple[str, str]:
    if rows.empty:
        return session, session
    known = rows[rows.available_at < session] if strict else rows[rows.available_at <= session]
    if known.empty:
        return session, session
    last = known.sort_values(["available_at", "applies_at"]).iloc[-1]
    return str(last.applies_at), str(last.available_at)


def _event(conn: sqlite3.Connection, cond: dict[str, Any], sessions: list[str]) -> list[dict[str, Any]]:
    q = "SELECT event_id, applies_at, available_at, entity, geography, payload FROM events WHERE dataset_id = ? AND event_type = ?"
    args: list[Any] = [cond["dataset_id"], cond["event_type"]]
    if cond.get("entity"):
        q += " AND entity = ?"
        args.append(cond["entity"])
    if cond.get("geography"):
        q += " AND geography = ?"
        args.append(cond["geography"])
    rows = conn.execute(q + " ORDER BY available_at, applies_at", args).fetchall()
    sess = list(sessions)
    out = []
    for event_id, applies, available, entity, geography, payload in rows:
        session = next((d for d in sess if d > available), None)  # day stamp: usable from next session
        if session is None:
            continue
        out.append({
            "condition_id": cond.get("id"), "kind": "event", "session": session,
            "applies_at": applies, "available_at": available, "entity": entity,
            "geography": geography, "event_id": event_id, "payload": json.loads(payload or "{}"),
        })
    return out


def _compound(parts: list[list[dict[str, Any]]], sessions: list[str], *, require_all: bool,
              cond: dict[str, Any]) -> list[dict[str, Any]]:
    by_session = [{p["session"]: p for p in part} for part in parts]
    out = []
    for d in sessions:
        present = [m[d] for m in by_session if d in m]
        if require_all and len(present) != len(parts):
            continue
        if not require_all and not present:
            continue
        applies = max(p["applies_at"] for p in present)
        available = max(p["available_at"] for p in present)
        out.append(_occ(cond, d, applies, available, None, None, extra={"children": present}))
    return out


def _sequence(conn: sqlite3.Connection, cond: dict[str, Any], sessions: list[str]) -> list[dict[str, Any]]:
    first = _match(conn, cond["first"], sessions)
    then = _match(conn, cond["then"], sessions)
    pos = {d: i for i, d in enumerate(sessions)}
    window = int(cond["within_sessions"])
    out = []
    for b in then:
        ib = pos[b["session"]]
        prior = [a for a in first if 0 < ib - pos[a["session"]] <= window]
        if not prior:
            continue
        a = prior[-1]
        out.append(_occ(cond, b["session"], max(a["applies_at"], b["applies_at"]),
                        max(a["available_at"], b["available_at"]), None, None,
                        extra={"first": a, "then": b}))
    return out


def _occ(cond: dict[str, Any], session: str, applies: str, available: str,
         score: float | None, value: float | None, extra: dict[str, Any] | None = None) -> dict[str, Any]:
    rec = {
        "condition_id": cond.get("id"), "kind": cond["kind"], "session": session,
        "applies_at": applies, "available_at": available, "score": score, "value": value,
        "series": cond.get("series"), "dataset_id": cond.get("dataset_id"),
    }
    if extra:
        rec.update(extra)
    return rec
