"""alpha-engine-dayplan/v1 and alpha-engine-setup-outcomes/v1 (TradeLoom v2).

Policy (owner decision 2026-12-21): a FIXED practice menu, all three v1 setups on MENU, never selected by past
results. The 2025-11..2026-12 replay showed no setup with an edge after costs, and choosing by trailing results
did no better than random, so selection would only dress up noise. Each item carries its evidence as recorded:
backtest (replays) and forward (scored live predictions) side by side, never merged, and a verdict that stays
`no_proven_edge` until the forward record passes the strategy promotion rule (OUTPUTS.md §5).
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from datetime import datetime, timezone
from typing import Any

from app.daytrade import evaluate as E
from app.daytrade import setups as S
from app.daytrade import store as DS
from app.market_data import intraday_bars as bars_store

CONTRACT = "alpha-engine-dayplan/v1"
OUTCOMES_CONTRACT = "alpha-engine-setup-outcomes/v1"
MENU: tuple[str, ...] = ("SPY", "QQQ", "NVDA")
POLICY = {"kind": "fixed_practice_menu", "tickers": list(MENU), "setups": list(S.SETUPS), "selected_by_past_results": False}
PROMOTION = {"min_n": 30, "min_independent_sessions": 15, "rule": "Wilson 95% lower bound of the win rate above breakeven"}
MIN_COVERAGE = 0.9


class NotReady(RuntimeError):
    """Inputs for this session are not stored yet (e.g. the previous session's bars)."""


def _calendar() -> list[str]:
    return sorted(bars_store.sessions())


def previous_session(session: str) -> str | None:
    cal = _calendar()
    if session not in bars_store.sessions():
        return None
    i = cal.index(session)
    return cal[i - 1] if i else None


def next_session(day: str) -> str | None:
    return next((s for s in _calendar() if s >= day), None)


def code_sha() -> str:
    return os.environ.get("RAILWAY_GIT_COMMIT_SHA", "")[:12] or "local"


def _complete(conn: sqlite3.Connection, ticker: str, session: str) -> list[dict] | None:
    clock = E.clock_for(session)
    rth = S.regular(bars_store.read_session(conn, ticker, session), clock)
    scheduled = (clock.close - clock.open).total_seconds() / 60
    return rth if rth and len(rth) >= MIN_COVERAGE * scheduled else None


def history_before(conn: sqlite3.Connection, ticker: str, session: str) -> list[dict]:
    """Regular-hours summaries of the sessions just before `session`, oldest first; stops at the first missing one."""
    out: list[dict] = []
    s = previous_session(session)
    while s and len(out) < S.TYPICAL_SESSIONS:
        rth = _complete(conn, ticker, s)
        if rth is None:
            break
        out.append(S.summarize(rth))
        s = previous_session(s)
    return list(reversed(out))


def refresh_replays(conn: sqlite3.Connection, tickers=bars_store.UNIVERSE, *, at: str | None = None) -> int:
    """Backtest table: replay every stored session not replayed yet (whole universe, for research)."""
    DS.ensure_schema(conn)
    at = at or datetime.now(timezone.utc).isoformat()
    n = 0
    for t in tickers:
        done = DS.replayed_sessions(conn, t, S.VERSION)
        rows = [r for r in E.replay_ticker(conn, t) if r["session"] not in done]
        n += DS.write_replays(conn, rows, version=S.VERSION, at=at)
    return n


def verdict(forward: dict) -> str:
    lower = forward.get("hit_rate_lower95")
    ok = (forward["n"] >= PROMOTION["min_n"] and forward["independent_sessions"] >= PROMOTION["min_independent_sessions"]
          and lower is not None and lower > forward["baseline"])
    return "passed_forward_rule" if ok else "no_proven_edge"


def evidence_for(conn: sqlite3.Connection, ticker: str, setup: str, session: str) -> dict:
    backtest = E.evidence(DS.read_replays(conn, version=S.VERSION, before=session, tickers=[ticker], setup=setup))
    pooled = E.evidence(DS.read_replays(conn, version=S.VERSION, before=session, setup=setup))
    forward = E.evidence(DS.forward_rows(conn, version=S.VERSION, before=session, ticker=ticker, setup=setup))
    forward.update(evidence_kind="forward", validated=verdict(forward) == "passed_forward_rule")
    return {"backtest": backtest, "backtest_all_tickers": pooled, "forward": forward, "verdict": verdict(forward),
            "promotion_rule": PROMOTION}


def build_dayplan(conn: sqlite3.Connection, session: str, *, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    clock = E.clock_for(session)
    if clock is None:
        raise NotReady(f"{session} is not a trading session")
    prev = previous_session(session)
    tickers = []
    for t in MENU:
        history = history_before(conn, t, session)
        if not history or _complete(conn, t, prev) is None:
            raise NotReady(f"{t}: bars for {prev} are not stored yet")
        prior = S.prior_from_history(history)
        items = []
        for setup in S.SETUPS:
            w0, w1 = clock.window(setup)
            items.append({
                "prediction_id": f"dp1:{session}:{t}:{setup}:{S.VERSION}",
                "setup_id": setup, "version": S.VERSION, "name": S.NAMES[setup], "side": "long",
                "window_start": w0.isoformat(), "window_end": w1.isoformat(),
                "rules": S.static_rules(setup, prior),
                "evidence": evidence_for(conn, t, setup, session),
            })
        tickers.append({
            "ticker": t,
            "static_levels": {"prev_high": prior.high, "prev_low": prior.low, "prev_close": prior.close,
                              "typical_range": round(prior.typical_range, 4) if prior.typical_range else None,
                              "typical_sessions": prior.typical_sessions},
            "setups": items,
        })
    return {
        "contract": CONTRACT, "session": session, "as_of_session": prev, "generated_at": now.isoformat(),
        "code_sha": code_sha(), "policy": POLICY,
        "rules": {"reward_r": S.REWARD_R, "stop_typical_fraction": S.STOP_TYPICAL_FRACTION,
                  "friction_per_share": S.FRICTION_PER_SHARE, "close_out_minutes_before_close": 5,
                  "replay": list(S.OUTCOME_RULES)},
        "session_clock": {"open": clock.open.isoformat(), "close": clock.close.isoformat()},
        "tickers": tickers,
    }


def payload_hash(payload: dict) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def publish(conn: sqlite3.Connection, session: str, *, now: datetime | None = None) -> dict:
    DS.ensure_schema(conn)
    existing = DS.read_dayplan(conn, session)
    if existing:
        return {"state": "exists", "session": session}
    payload = build_dayplan(conn, session, now=now)
    DS.write_dayplan(conn, payload, payload_hash(payload))
    return {"state": "published", "session": session, "predictions": sum(len(t["setups"]) for t in payload["tickers"])}


def score_session(conn: sqlite3.Connection, session: str, *, at: str | None = None) -> dict:
    """Forward outcomes for a published session, once its full-market bars are stored."""
    DS.ensure_schema(conn)
    preds = DS.predictions_for(conn, session)
    if not preds:
        return {"state": "no_plan", "session": session}
    clock = E.clock_for(session)
    at = at or datetime.now(timezone.utc).isoformat()
    scored = 0
    for t in sorted({p["ticker"] for p in preds}):
        rth = _complete(conn, t, session)
        if rth is None:
            raise NotReady(f"{t}: bars for {session} are not complete yet")
        prior = S.prior_from_history(history_before(conn, t, session))
        for p in (p for p in preds if p["ticker"] == t):
            o = E.row(t, session, S.replay(p["setup"], rth, prior, clock))
            DS.write_outcome(conn, p["prediction_id"], o, basis="sip_final", at=at)
            scored += 1
    return {"state": "scored", "session": session, "outcomes": scored}


def freshness(session: str, expected: str | None) -> dict:
    cal = _calendar()
    lag = (cal.index(expected) - cal.index(session)) if expected in cal and session in cal else None
    return {"expected_session": expected, "is_current": lag == 0, "lag_sessions": lag}


def dayplan_response(conn: sqlite3.Connection, session: str, *, today: str) -> dict | None:
    DS.ensure_schema(conn)
    payload = DS.read_dayplan(conn, session)
    if payload is None:
        return None
    return {**payload, "freshness": freshness(session, next_session(today))}


def outcomes_response(conn: sqlite3.Connection, session: str) -> dict:
    DS.ensure_schema(conn)
    rows = DS.read_outcomes(conn, session)
    return {"contract": OUTCOMES_CONTRACT, "session": session, "as_of_session": session, "basis": "sip_final",
            "evidence_kind": "forward", "code_sha": code_sha(), "generated_at": datetime.now(timezone.utc).isoformat(),
            "outcomes": rows}
