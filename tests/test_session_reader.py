"""One session reader: every production consumer resolves duplicated legacy sessions to the same bar."""
from __future__ import annotations

import sqlite3

import numpy as np
import pytest

from app.discovery import autonomous as disc
from app.engine import daily_predictions as dp
from app.engine import forward_evaluation as fe
from app.forecast import price_range as pr
from app.market_data.bars_store import pick_sessions, session_bars, session_rank

DAYS = ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27"]


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, "
                 "high REAL, low REAL, close REAL, volume REAL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp))")
    for t in ("AAA", "^VIX", "^VIX3M"):
        for i, d in enumerate(DAYS):
            c = 100.0 + i
            # canonical row, plus legacy duplicates that disagree (unadjusted 9x, intraday-stamped junk)
            rows = [(f"{d}T00:00:00+00:00", c), (d, c * 9), (f"{d}T14:30:00+00:00", c * 3)]
            for ts, close in rows:
                conn.execute("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, ?, ?, ?, ?, 1000)",
                             (t, ts, close, close, close, close))
    conn.execute("INSERT INTO price_bars VALUES ('default', 'AAA', '1d', '2026-11-28T00:00:00+00:00', 1,1,1,1,1)")  # Saturday
    conn.execute("INSERT INTO price_bars VALUES ('default', 'BBB', '1d', '2026-11-27', 50,50,50,50,1)")
    conn.execute("INSERT INTO price_bars VALUES ('default', 'BBB', '1d', '2026-11-27 16:00:00', 55,55,55,55,1)")
    return conn


EXPECTED = [(d, 100.0 + i) for i, d in enumerate(DAYS)]


def test_rank_and_pick_rule() -> None:
    assert [session_rank(x) for x in ("2026-11-27T00:00:00+00:00", "2026-11-27", "2026-11-27T14:30:00+00:00",
                                      "2026-11-27 00:00:00")] == [0, 1, 2, 2]
    rows = [("2026-11-27T16:00:00Z", 3), ("2026-11-27T15:00:00Z", 2), ("2026-11-26", 1), ("2026-11-28", 9)]
    assert pick_sessions(rows) == [("2026-11-26", 1), ("2026-11-27T16:00:00Z", 3)]  # latest among equals; no weekend


def test_session_bars_bounds_and_last() -> None:
    conn = _db()
    assert session_bars(conn, "AAA") == EXPECTED                       # weekend bar dropped
    assert session_bars(conn, "AAA", since=DAYS[1], through=DAYS[3]) == EXPECTED[1:4]
    assert session_bars(conn, "AAA", last=2) == EXPECTED[-2:]
    assert session_bars(conn, "BBB") == [("2026-11-27", 50.0)]          # bare date beats an odd stamp


def test_every_consumer_reads_the_canonical_close() -> None:
    conn = _db()
    assert fe._Closes(conn).get("AAA") == EXPECTED
    assert disc._session_closes(conn, "AAA", DAYS[0]) == EXPECTED
    bars = dp._load_bars(conn, ["AAA"], DAYS[-1])["AAA"]
    assert bars["close"].tolist() == [c for _, c in EXPECTED]
    assert list(bars.columns) == ["timestamp", "open", "high", "low", "close", "volume", "ticker"]
    dates, m, kept = pr.load_closes(conn, ["AAA"], DAYS[-1])
    assert dates == DAYS and np.allclose(m[:, kept.index("AAA")], [c for _, c in EXPECTED])
    assert disc.fear_regime(conn, DAYS[-1])["vix"] == pytest.approx(104.0)
