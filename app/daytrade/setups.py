"""Day-trade setup rules v1 (TradeLoom v2) and their replay on 1-minute bars.

Three long-only setups, fixed before any data was looked at (blueprint §2); nothing here is tuned:

    orb/v1           Morning breakout. Buy a push above the first 5-minute high.
                     window open+5m .. open+60m · entry = OR high + 1¢ · stop = OR low − 1¢
    pd_reclaim/v1    Back above yesterday's high.
                     window 10:00 .. 14:30 ET · entry = previous high + 1¢ · stop = entry − 0.25 × typical day
    vwap_reclaim/v1  Back above today's average price (VWAP).
                     window 10:00 .. 14:30 ET · a 1-minute candle closes above VWAP after one closed below it;
                     entry = that close · stop = entry − 0.25 × typical day
    every setup      goal = entry + 2 × (entry − stop) · sell at close − 5 minutes (2:55 PM CT) if still open

"Typical day" = average regular-session high − low over the previous 20 sessions.

Replay rules (conservative, documented in OUTCOME_RULES):
- A trigger needs a price below the entry first (the live alert's hysteresis); a bar that opens above the entry
  after that fills at its open (gap-through), not at the entry.
- On the bar that triggers, only the stop is checked (we cannot know whether the high came before the entry).
- A bar that touches both the stop and the goal counts as stopped.
- Friction: FRICTION_PER_SHARE dollars per share, round trip, is subtracted from every result.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
VERSION = "v1"
SETUPS: tuple[str, ...] = ("orb", "pd_reclaim", "vwap_reclaim")
NAMES = {"orb": "Morning Breakout", "pd_reclaim": "Back Above Yesterday's High", "vwap_reclaim": "Back Above Today's Avg Price"}
TICK = 0.01
REWARD_R = 2.0
STOP_TYPICAL_FRACTION = 0.25
TYPICAL_SESSIONS = 20
MIN_TYPICAL_SESSIONS = 10
FRICTION_PER_SHARE = 0.02  # spread + slippage, round trip
CLOSE_OUT_BEFORE = timedelta(minutes=5)
OUTCOME_RULES = (
    "trigger needs a price below the entry first; gap-through fills at the bar's open, stop/goal stay planned",
    "trigger bar: stop checked, goal not",
    "bar touching stop and goal counts as stopped",
    f"${FRICTION_PER_SHARE:.2f}/share round-trip friction subtracted",
    "still open at close − 5 min: sold at that bar's open",
)


def _ts(bar: dict) -> datetime:
    return datetime.fromisoformat(str(bar["ts"]).replace("Z", "+00:00"))


def _et(session: str, hh: int, mm: int) -> datetime:
    d = datetime.fromisoformat(session)
    return datetime(d.year, d.month, d.day, hh, mm, tzinfo=ET).astimezone(timezone.utc)


@dataclass(frozen=True)
class SessionClock:
    session: str
    open: datetime   # UTC
    close: datetime  # UTC

    @property
    def close_out(self) -> datetime:
        return self.close - CLOSE_OUT_BEFORE

    def window(self, setup: str) -> tuple[datetime, datetime]:
        if setup == "orb":
            start, end = self.open + timedelta(minutes=5), self.open + timedelta(minutes=60)
        else:
            start, end = _et(self.session, 10, 0), _et(self.session, 14, 30)
        return start, min(end, self.close_out)


def regular(bars: Iterable[dict], clock: SessionClock) -> list[dict]:
    return [b for b in bars if clock.open <= _ts(b) < clock.close]


@dataclass(frozen=True)
class Prior:
    """What is known before the session opens."""
    high: float
    low: float
    close: float
    typical_range: float | None  # average high − low, previous TYPICAL_SESSIONS sessions
    typical_sessions: int


def prior_from_history(history: list[dict]) -> Prior | None:
    """history: earlier sessions' regular-hours summaries [{high, low, close}], oldest first."""
    if not history:
        return None
    last = history[-1]
    tail = history[-TYPICAL_SESSIONS:]
    typical = sum(h["high"] - h["low"] for h in tail) / len(tail) if len(tail) >= MIN_TYPICAL_SESSIONS else None
    return Prior(high=last["high"], low=last["low"], close=last["close"], typical_range=typical, typical_sessions=len(tail))


def summarize(bars: list[dict]) -> dict | None:
    if not bars:
        return None
    return {"high": max(b["high"] for b in bars), "low": min(b["low"] for b in bars), "close": bars[-1]["close"],
            "open": bars[0]["open"]}


@dataclass
class Outcome:
    setup: str
    result: str  # not_triggered | goal | stopped | closed_out | invalid
    entry: float | None = None
    stop: float | None = None
    goal: float | None = None
    triggered_at: datetime | None = None
    exit: float | None = None
    exited_at: datetime | None = None
    r: float | None = None  # after friction
    reason: str | None = None
    levels: dict[str, Any] = field(default_factory=dict)


def static_rules(setup: str, prior: Prior | None) -> dict[str, Any]:
    """The rule as published before the open: known numbers filled in, unknown ones named."""
    if setup == "orb":
        return {"entry": {"rule": "opening_range_high", "minutes": 5, "plus": TICK},
                "stop": {"rule": "opening_range_low", "minus": TICK},
                "goal": {"rule": "reward_multiple", "r": REWARD_R}}
    stop_dist = round(STOP_TYPICAL_FRACTION * prior.typical_range, 2) if prior and prior.typical_range else None
    if setup == "pd_reclaim":
        entry = round(prior.high + TICK, 2) if prior else None
        return {"entry": {"rule": "previous_high", "plus": TICK, "price": entry},
                "stop": {"rule": "below_entry", "typical_fraction": STOP_TYPICAL_FRACTION, "distance": stop_dist,
                         "price": round(entry - stop_dist, 2) if entry and stop_dist else None},
                "goal": {"rule": "reward_multiple", "r": REWARD_R,
                         "price": round(entry + REWARD_R * stop_dist, 2) if entry and stop_dist else None}}
    return {"entry": {"rule": "vwap_reclaim_close"},
            "stop": {"rule": "below_entry", "typical_fraction": STOP_TYPICAL_FRACTION, "distance": stop_dist},
            "goal": {"rule": "reward_multiple", "r": REWARD_R}}


def _manage(o: Outcome, bars: list[dict], clock: SessionClock, i_trigger: int, fill: float | None = None) -> Outcome:
    """From the trigger bar on: stop, goal or close-out.

    Stop and goal stay where they were planned and R is in planned-risk units: the trader sized for the planned
    entry, so a gap-through fill above it costs real R instead of moving the goal.
    """
    risk = o.entry - o.stop
    paid = fill if fill is not None else o.entry
    for j in range(i_trigger, len(bars)):
        b = bars[j]
        t = _ts(b)
        if t >= clock.close_out:
            o.result, o.exit, o.exited_at = "closed_out", b["open"], t
            break
        if b["low"] <= o.stop:
            o.result, o.exit, o.exited_at = "stopped", min(o.stop, b["open"]), t
            break
        if j > i_trigger and b["high"] >= o.goal:
            o.result, o.exit, o.exited_at = "goal", max(o.goal, b["open"]), t
            break
    else:
        last = bars[-1]
        o.result, o.exit, o.exited_at = "closed_out", last["close"], _ts(last)
    o.r = round((o.exit - paid - FRICTION_PER_SHARE) / risk, 4)
    o.levels['fill'] = paid
    return o


def replay(setup: str, bars: list[dict], prior: Prior | None, clock: SessionClock) -> Outcome:
    """Replays one setup on one session's 1-minute bars. Bars after a decision point are never read for it."""
    rth = regular(bars, clock)
    w0, w1 = clock.window(setup)
    o = Outcome(setup=setup, result="not_triggered")
    if not rth:
        o.result, o.reason = "invalid", "no_bars"
        return o
    if setup != "orb" and (prior is None or prior.typical_range is None):
        o.result, o.reason = "invalid", "no_history"
        return o

    if setup == "orb":
        first = [b for b in rth if _ts(b) < clock.open + timedelta(minutes=5)]
        if len(first) < 3:
            o.result, o.reason = "invalid", "opening_range_incomplete"
            return o
        o.entry = round(max(b["high"] for b in first) + TICK, 2)
        o.stop = round(min(b["low"] for b in first) - TICK, 2)
        o.levels = {"opening_range_high": max(b["high"] for b in first), "opening_range_low": min(b["low"] for b in first)}
    elif setup == "pd_reclaim":
        o.entry = round(prior.high + TICK, 2)
        o.stop = round(o.entry - STOP_TYPICAL_FRACTION * prior.typical_range, 2)
    if o.entry is not None:
        risk = o.entry - o.stop
        if risk < max(0.05, 0.001 * o.entry):
            o.result, o.reason = "invalid", "stop_too_tight"
            return o
        o.goal = round(o.entry + REWARD_R * risk, 2)

    below_seen = False
    pv = vol = 0.0
    prev_close_below = None
    for i, b in enumerate(rth):
        t = _ts(b)
        typical = (b["high"] + b["low"] + b["close"]) / 3
        pv += typical * b["volume"]
        vol += b["volume"]
        vwap = pv / vol if vol else b["close"]
        if t < w0:
            if o.entry is not None and b["close"] < o.entry:
                below_seen = True
            if setup == "vwap_reclaim":
                prev_close_below = b["close"] < vwap
            continue
        if t >= w1:
            break
        if setup == "vwap_reclaim":
            above = b["close"] > vwap
            if prev_close_below and above:
                o.entry = round(b["close"], 2)
                o.stop = round(o.entry - STOP_TYPICAL_FRACTION * prior.typical_range, 2)
                o.goal = round(o.entry + REWARD_R * (o.entry - o.stop), 2)
                o.triggered_at = t + timedelta(minutes=1)  # decided at the candle's close
                o.levels = {"vwap_at_trigger": round(vwap, 4)}
                if i + 1 >= len(rth):
                    return o
                return _manage(o, rth, clock, i + 1) if _ts(rth[i + 1]) < clock.close_out else o
            prev_close_below = b["close"] < vwap
            continue
        if not below_seen:
            if b["open"] < o.entry:
                below_seen = True
            else:
                continue  # started the window above the entry: wait for a dip below first
        if b["high"] >= o.entry:
            fill = max(o.entry, b["open"]) if b["open"] >= o.entry else o.entry
            if fill != o.entry:
                o.levels["gap_through_fill"] = fill
            o.triggered_at = t
            return _manage(o, rth, clock, i, fill=round(fill, 2))
        if b["close"] < o.entry:
            below_seen = True
    return o
