"""Bounded research projection of the existing price-context calculator."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
import math
import sqlite3

import pandas as pd

from app.core.price_context import build_price_context_for_event_with_resolution, default_benchmark_tickers
from app.internal_read_v1.regime_read import regime_series
from app.research_publication.contract import bars_fingerprint
from app.research_publication.service import load_bars


def build_market_research(conn: sqlite3.Connection, *, ticker: str, session: str, bars_loader=load_bars) -> dict:
    day = date.fromisoformat(session)
    end = datetime.combine(day, time.max, timezone.utc)
    benchmarks = tuple(s for s in default_benchmark_tickers() if s != ticker)
    loaded = bars_loader(conn, [ticker, *benchmarks], 260, until=session)
    frames, snapshots = {}, {}
    unavailable = []
    for symbol in [ticker, *benchmarks]:
        rows = [r for r in loaded.get(symbol, []) if isinstance(r, (list, tuple)) and len(r) == 6
                and isinstance(r[0], str) and r[0] <= session]
        if not rows or len(rows) < 21 or rows[-1][0] != session:
            unavailable.append(symbol)
            continue
        if any(not all(isinstance(n, (int, float)) and math.isfinite(n) for n in r[1:])
               or min(r[1:5]) <= 0 or r[5] < 0 or r[2] < max(r[1], r[4])
               or r[3] > min(r[1], r[4]) for r in rows):
            unavailable.append(symbol)
            continue
        if any(a[0] >= b[0] for a, b in zip(rows, rows[1:])):
            unavailable.append(symbol)
            continue
        snapshots[symbol] = rows
        frames[symbol] = pd.DataFrame(rows, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        frames[symbol]['timestamp'] = pd.to_datetime(frames[symbol]['timestamp'], utc=True)
    base = {"contract": "alpha-engine-market-research/v1", "symbol": ticker, "asOfSession": session,
            "source": "alpha-engine price_context and session bars", "unavailableSymbols": unavailable,
            "method": "build_price_context_for_event_with_resolution/1d",
            "units": {"returns": "fraction", "returnHorizons": "calendar_days", "prices": "USD"},
            "limitations": ["Reconstructed from currently stored bars; not a historical data-vintage guarantee.",
                            "Relative return is not correlation or evidence of causality.",
                            "Prices are as stored; corporate-action discontinuities may affect results."]}
    if ticker not in frames:
        return {**base, "status": "unavailable"}
    context = build_price_context_for_event_with_resolution(
        ticker_bars=frames[ticker], event_ts=end, timeframe='1d',
        horizons_minutes=(1440, 10080, 43200),
        benchmark_bars_by_ticker={s: frames[s] for s in benchmarks if s in frames},
        benchmark_tickers=benchmarks)
    keys = ['entry_price', 'realized_volatility', 'volume_ratio', 'vwap_distance', 'range_expansion', 'zscore_20']
    # The shared calculator also produces future labels and coarse placeholder values.
    # Only expose actual backward-looking metrics; insufficient windows remain absent.
    for suffix, days in [('1d', 1), ('7d', 7), ('30d', 30)]:
        if snapshots[ticker][0][0] <= (day - timedelta(days=days)).isoformat():
            keys.append(f'return_{suffix}')
    metrics = {k: context[k] for k in keys if isinstance(context.get(k), (int, float))
               and math.isfinite(context[k])}
    relative = {k: v for k, v in context.items() if k.startswith('rel_return_')
                and k.split('_vs_')[0].removeprefix('rel_') in metrics and math.isfinite(v)}
    rows = snapshots[ticker]
    regimes = regime_series([r[0] for r in rows], [r[4] for r in rows])
    return {**base, "status": "available", "metrics": metrics,
            "benchmarks": context.get('benchmarks', {}), "relativeReturns": relative,
            "regime": regimes[-1] if regimes else None,
            "barFingerprints": {s: bars_fingerprint(r) for s, r in snapshots.items()},
            "observedSessions": {s: {"first": r[0][0], "last": r[-1][0], "count": len(r)}
                                 for s, r in snapshots.items()}}
