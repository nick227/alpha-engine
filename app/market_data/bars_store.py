"""Daily-bar persistence shared by the live and research refresh jobs."""
from __future__ import annotations

import sqlite3

TENANT = "default"
REL_EPS = 1e-9


def upsert_daily_bars(conn: sqlite3.Connection, ticker: str, rows: list[tuple]) -> tuple[int, int, int]:
    """Upsert canonical daily bars [(ts, o, h, l, c, v)] sorted ascending; returns (inserted, corrected, unchanged).

    One row per session: legacy rows use several timestamp formats for the same date. The row that
    already represents a date (canonical format preferred) is updated in place; a canonical row is
    inserted only for new dates. Never deletes rows.
    """
    if not rows:
        return 0, 0, 0
    by_date: dict[str, tuple[str, tuple]] = {}
    for r in conn.execute(
        "SELECT timestamp, open, high, low, close, volume FROM price_bars "
        "WHERE tenant_id = ? AND ticker = ? AND timeframe = '1d' AND timestamp >= ?",
        (TENANT, ticker, rows[0][0][:10]),
    ):
        d = str(r[0])[:10]
        if d not in by_date or str(r[0]).endswith("T00:00:00+00:00"):
            by_date[d] = (str(r[0]), tuple(r[1:]))
    inserted = corrected = unchanged = 0
    for row in rows:
        key, old = by_date.get(row[0][:10], (row[0], None))
        if old is None:
            inserted += 1
        elif any(abs(float(a) - b) > REL_EPS * max(1.0, abs(b)) for a, b in zip(old, row[1:])):
            corrected += 1
        else:
            unchanged += 1
            continue
        conn.execute(
            "INSERT OR REPLACE INTO price_bars (tenant_id, ticker, timeframe, timestamp, open, high, low, close, volume) "
            "VALUES (?, ?, '1d', ?, ?, ?, ?, ?, ?)",
            (TENANT, ticker, key, *row[1:]),
        )
    return inserted, corrected, unchanged


def last_bar_dates(conn: sqlite3.Connection, tickers: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for i in range(0, len(tickers), 500):
        chunk = tickers[i:i + 500]
        marks = ",".join("?" * len(chunk))
        for t, ts in conn.execute(
            f"SELECT ticker, MAX(timestamp) FROM price_bars WHERE tenant_id = ? AND timeframe = '1d' "
            f"AND close > 0 AND ticker IN ({marks}) GROUP BY ticker",
            (TENANT, *chunk),
        ):
            out[str(t)] = str(ts)[:10]
    return out


# ── One session reader for every production consumer ────────────────────────────────────────────────────
# Legacy rows store the same session under several timestamp formats, and the formats often disagree on the
# close (different adjustment basis: up to 9x on split dates in production). Readers used to pick different
# rows (first by sort = the bare-date legacy row, last by sort = an intraday-stamped row, or the canonical
# row). The rule below is the one upsert_daily_bars already writes by: the canonical midnight-UTC row wins;
# otherwise the bare-date row; otherwise the latest of any other stamp. Weekend-dated rows are not sessions.
CANONICAL_SUFFIX = "T00:00:00+00:00"


def session_rank(ts: str) -> int:
    """0 = canonical, 1 = bare date, 2 = any other stamp (lower wins)."""
    s = str(ts)
    if s.endswith(CANONICAL_SUFFIX) and len(s) == 25:
        return 0
    if len(s) == 10:
        return 1
    return 2


def pick_sessions(rows, *, ts_index: int = 0) -> list[tuple]:
    """Rows (any order) -> one row per weekday session, ascending by date, chosen by session_rank;
    among equal ranks the latest timestamp wins. Rows keep their shape; element ts_index is the timestamp."""
    from datetime import date as _date

    best: dict[str, tuple[tuple[int, str], tuple]] = {}
    for r in rows:
        ts = str(r[ts_index])
        d = ts[:10]
        key = (-session_rank(ts), ts)          # higher is better: rank first, then latest stamp
        cur = best.get(d)
        if cur is None or key > cur[0]:
            best[d] = (key, tuple(r))
    return [best[d][1] for d in sorted(best) if _date.fromisoformat(d).weekday() < 5]


def session_bars(conn: sqlite3.Connection, ticker: str, *, columns: str = "close", since: str | None = None,
                 through: str | None = None, last: int | None = None, tenant: str = TENANT) -> list[tuple]:
    """[(session_date, *columns)] for one ticker's daily bars, one row per weekday session (pick_sessions),
    ascending. `since`/`through` bound the session date (inclusive); `last` keeps the latest N sessions.
    Bars with a non-positive close are not sessions."""
    where = ["tenant_id = ?", "ticker = ?", "timeframe = '1d'", "close > 0"]
    args: list = [tenant, ticker]
    if since:
        where.append("timestamp >= ?")
        args.append(since[:10])
    if through:
        where.append("substr(timestamp, 1, 10) <= ?")
        args.append(through[:10])
    sql = f"SELECT timestamp, {columns} FROM price_bars WHERE {' AND '.join(where)} ORDER BY timestamp DESC"
    if last is not None:
        # duplicates of a session are adjacent in timestamp order; 3x + slack always covers `last` sessions
        sql += " LIMIT ?"
        args.append(int(last) * 3 + 20)
    rows = pick_sessions(conn.execute(sql, args).fetchall())
    if last is not None:
        rows = rows[-int(last):]
    return [(str(r[0])[:10], *r[1:]) for r in rows]
