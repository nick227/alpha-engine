"""As-traded price basis for historical replays.

The minute bars are back-adjusted (Alpaca `adjustment=all`) so that history is continuous across splits and
dividends. The setup rules, however, work in real money:
- levels are rounded to whole cents;
- costs are 2 cents a share.

On adjusted prices both are wrong in proportion to the adjustment. NVDA in 2016 trades near $0.80 adjusted against
about $32 as traded, so costs come out about 40x too high, and stops can round onto the entry.

Replaying session S as traded multiplies S's bars, and the prior-day levels derived from earlier sessions, by S's
factor: f(S) = as-traded close / adjusted close. Everything is then in the prices the market showed that day.
History stays continuous because the prior levels come from the adjusted series and are converted with the
*current* session's factor.

Factors come from daily bars fetched with adjustment=raw and adjustment=all. They are stored content-addressed with
provenance and checked against the snapshot's own regular-session closes, so both share one adjustment epoch.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
import sqlite3
import time
from datetime import datetime, timezone
from typing import Callable, Iterable
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pandas as pd

from app.daytrade import evaluate as daytrade_eval
from app.daytrade import setups as S
from app.jobs import intraday_bars as job
from app.market_data import intraday_bars as store
from app.research.intraday import paths

EPOCH_TOLERANCE = 0.005  # median |daily adjusted close / last regular minute close - 1| allowed per ticker
PRICE_FIELDS = ("open", "high", "low", "close", "vwap")


def _daily(ticker: str, start: str, end: str, adjustment: str) -> dict[str, float]:
    key, secret = job._credentials()
    headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}
    out, token = {}, None
    while True:
        q = {"timeframe": "1Day", "start": f"{start}T00:00:00Z", "end": f"{end}T23:59:59Z", "limit": 10000,
             "adjustment": adjustment, "feed": "sip", "sort": "asc"}
        if token:
            q["page_token"] = token
        req = Request(f"{job.BASE_URL}/v2/stocks/{ticker}/bars?{urlencode(q)}", headers=headers)
        with urlopen(req, timeout=60) as r:
            d = json.loads(r.read().decode())
        for b in d.get("bars") or []:
            out[str(b["t"])[:10]] = float(b["c"])
        token = d.get("next_page_token")
        if not token:
            return out
        time.sleep(job.REQUEST_SPACING_S)


def freeze(tickers: Iterable[str], start: str, end: str, *, fetch: Callable[..., dict[str, float]] = _daily) -> dict:
    """Fetch, store and index factors for [start, end]. Content-addressed: same factors, same id."""
    rows, requests = [], 0
    for t in tickers:
        raw, adj = fetch(t, start, end, "raw"), fetch(t, start, end, "all")
        requests += 2
        rows += [{"ticker": t, "session": d, "raw_close": raw[d], "adjusted_close": adj[d], "factor": raw[d] / adj[d]}
                 for d in sorted(set(raw) & set(adj)) if adj[d] > 0]
    frame = pd.DataFrame(rows, columns=["ticker", "session", "raw_close", "adjusted_close", "factor"])
    digest = hashlib.sha256(pd.util.hash_pandas_object(frame, index=False).values.tobytes()).hexdigest()
    adj_id = f"adj_{start}_{end}_{digest[:12]}"
    d = paths.root() / "adjustments"
    d.mkdir(parents=True, exist_ok=True)
    pq = d / f"{adj_id}.parquet"
    if not pq.exists():
        frame.to_parquet(pq, index=False)
    manifest = {"adjustments_id": adj_id, "data_hash": digest, "rows": len(frame), "requests": requests,
                "source": {"provider": "alpaca", "endpoint": "/v2/stocks/{ticker}/bars", "timeframe": "1Day",
                           "feed": "sip", "factor": "close(adjustment=raw) / close(adjustment=all)"},
                "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "file_sha256": hashlib.sha256(pq.read_bytes()).hexdigest()}
    (d / f"{adj_id}.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def load(adj_id: str) -> dict[str, dict[str, tuple[float, float]]]:
    """ticker -> session -> (factor, adjusted close), checksum verified."""
    d = paths.root() / "adjustments"
    m = json.loads((d / f"{adj_id}.json").read_text())
    pq = d / f"{adj_id}.parquet"
    if hashlib.sha256(pq.read_bytes()).hexdigest() != m["file_sha256"]:
        raise RuntimeError(f"{adj_id} checksum mismatch")
    out: dict[str, dict[str, tuple[float, float]]] = {}
    for r in pd.read_parquet(pq).itertuples(index=False):
        out.setdefault(r.ticker, {})[r.session] = (float(r.factor), float(r.adjusted_close))
    return out


def epoch_check(conn: sqlite3.Connection, ticker: str, adjusted_close: dict[str, float], feed: str = "sip") -> dict:
    """Median gap between the factor file's adjusted daily close and the snapshot's last regular-session close."""
    gaps = []
    for session in daytrade_eval.stored_sessions(conn, ticker, feed):
        if session not in adjusted_close:
            continue
        rth = S.regular(store.read_session(conn, ticker, session, feed), daytrade_eval.clock_for(session))
        if rth:
            gaps.append(abs(adjusted_close[session] / rth[-1]["close"] - 1))
    gaps.sort()
    med = gaps[len(gaps) // 2] if gaps else None
    return {"sessions": len(gaps), "median_gap": med, "ok": med is not None and med <= EPOCH_TOLERANCE}


def scale_bars(bars: list[dict], f: float) -> list[dict]:
    return [{**b, **{k: b[k] * f for k in PRICE_FIELDS if b.get(k) is not None}} for b in bars]


def scale_prior(prior: S.Prior | None, f: float) -> S.Prior | None:
    if prior is None:
        return None
    return dataclasses.replace(prior, high=prior.high * f, low=prior.low * f, close=prior.close * f,
                               typical_range=prior.typical_range * f if prior.typical_range is not None else None)


def replay_ticker(conn: sqlite3.Connection, ticker: str, factors: dict[str, float], *, feed: str = "sip",
                  setups: Iterable[str] = S.SETUPS, until: str | None = None) -> tuple[list[dict], dict]:
    """app.daytrade.evaluate.replay_ticker with each session replayed as traded. Same chronology and prior rule;
    a session with no factor is skipped (counted), never replayed on adjusted prices."""
    rows, history, last, skipped = [], [], None, 0
    calendar = sorted(store.sessions())
    previous = {d: calendar[i - 1] for i, d in enumerate(calendar) if i}
    for session in daytrade_eval.stored_sessions(conn, ticker, feed):
        if until and session > until:
            break
        clock = daytrade_eval.clock_for(session)
        bars = store.read_session(conn, ticker, session, feed)
        prior = S.prior_from_history(history) if last == previous.get(session) else None
        f = factors.get(session)
        if f is None:
            skipped += 1
        else:
            traded, traded_prior = scale_bars(bars, f), scale_prior(prior, f)
            for setup in setups:
                rows.append({**daytrade_eval.row(ticker, session, S.replay(setup, traded, traded_prior, clock)),
                             "factor": f})
        summary = S.summarize(S.regular(bars, clock))
        if summary:
            history.append(summary)
            last = session
    return rows, {"sessions_without_factor": skipped}
