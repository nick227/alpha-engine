"""Research-only XNYS sessions before the pinned production contract (xnys_2020_2028_v1).

The production calendar is a cross-repo contract and starts on 2020-01-02. Research on older minute bars needs the
earlier sessions, so this module keeps a separate, versioned extension file. It never edits the contract.
- **Built** from `exchange_calendars`, the same source family as the contract.
- **Verified:** the builder regenerates 2020–2028 and requires an exact match with the contract (dates, opens and
  closes, early closes included) before it writes anything.
- **Applied** only inside `research_calendar()`, which research runs enter; production code paths never see it.
"""
from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from app.market_data import intraday_bars as store

VERSION = "xnys_research_2016_2019_v1"
PATH = Path(__file__).parent / "calendars" / f"{VERSION}.json"
FIRST = "2016-01-04"


def _generate(start: str, end: str) -> list[list[str]]:
    import exchange_calendars as xcals  # research-only dependency (requirements-dev.txt)
    cal = xcals.get_calendar("XNYS", start=start, end=end)
    out = []
    for s in cal.sessions_in_range(start, end):
        o, c = cal.session_open(s), cal.session_close(s)
        out.append([s.strftime("%Y-%m-%d"), o.strftime("%Y-%m-%dT%H:%M:%S.000Z"), c.strftime("%Y-%m-%dT%H:%M:%S.000Z")])
    return out


def build() -> dict:
    """Regenerate the extension; refuses unless the same generator reproduces the production contract exactly."""
    contract = json.loads(store._CALENDAR_PATH.read_text(encoding="utf-8"))["sessions"]
    regenerated = _generate(contract[0][0], contract[-1][0])
    if regenerated != contract:
        diff = [(a, b) for a, b in zip(regenerated, contract) if a != b][:5]
        raise RuntimeError(f"generator does not reproduce {store._CALENDAR_PATH.name}: {len(regenerated)} vs "
                           f"{len(contract)} sessions, first differences {diff}")
    import exchange_calendars as xcals
    sessions = [s for s in _generate(FIRST, contract[0][0]) if s[0] < contract[0][0]]
    doc = {"version": VERSION, "generator": f"exchange_calendars {xcals.__version__}",
           "verified_against": {"contract": store._CALENDAR_PATH.name, "sessions": len(contract), "exact_match": True},
           "sessions": sessions}
    PATH.parent.mkdir(parents=True, exist_ok=True)
    PATH.write_text(json.dumps(doc, indent=1) + "\n", encoding="utf-8")
    return {"version": VERSION, "sessions": len(sessions), "first": sessions[0][0], "last": sessions[-1][0],
            "sha256": hashlib.sha256(PATH.read_bytes()).hexdigest()}


def extension() -> dict[str, tuple[str, str]]:
    doc = json.loads(PATH.read_text(encoding="utf-8"))
    return {d: (o, c) for d, o, c in doc["sessions"]}


@contextmanager
def research_calendar() -> Iterator[dict]:
    """Within the block, store.sessions() also returns the pre-2020 research sessions. Restored afterwards."""
    base = store.sessions()
    ext = extension()
    overlap = set(ext) & set(base)
    if overlap:
        raise RuntimeError(f"research calendar overlaps the contract on {sorted(overlap)[:3]}")
    saved = store._SESSIONS
    store._SESSIONS = {**ext, **base}
    try:
        yield {"contract": store._CALENDAR_PATH.stem, "extension": VERSION, "first_session": min(ext)}
    finally:
        store._SESSIONS = saved


def covered(start: str, end: str, sessions: dict[str, tuple[str, str]]) -> bool:
    """True when the calendar in force covers the whole [start, end] window."""
    days = sorted(sessions)
    return bool(days) and days[0] <= start and end <= days[-1]
