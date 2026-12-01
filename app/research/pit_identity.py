"""Ticker reuse: one symbol, two companies. pit.db stores bars by symbol, so a delisted company's ticker that
is later given to another company would join two price histories into one series, with a fake move where they
meet. This module finds candidate breaks in the bars, confirms the identity on each side with Polygon's
point-in-time reference data (`/v3/reference/tickers?ticker=X&date=D`), and records confirmed breaks in
`pit_identity_breaks`. Every research reader of pit_bars goes through `read_bars`, which renames the earlier
company's rows to `X@<its last session>`, so features never span two companies.

Candidates (per common-stock symbol, the only ones the universe draws from; consecutive stored bars d0 -> d1):
  delisted   pit_tickers says the symbol was delisted on or after d0 and before d1 (it traded again later)
  gap        d1 is at least GAP_SESSIONS market sessions after d0
  jump       |close(d1) / close(d0)| >= JUMP or <= 1 / JUMP (split-adjusted bars, so not a split)
Confirmation (`confirm`): the reference records at d0 and d1 differ in CIK (or, without CIKs, in name) ->
split. Same identity -> kept as one series. No record at d0 (the earlier company is unknown to the reference
data) -> split when the candidate is `delisted` or `gap` (conservative: a wrong split only costs warm-up history,
a wrong join corrupts every feature that spans it); a `jump` alone is kept.

    python -m app.research.pit_identity detect                # list candidates (no network)
    python -m app.research.pit_identity confirm [--pace 12.5] # reference lookups for universe symbols; writes pit_identity_breaks
    python -m app.research.pit_identity jumps [--top 1000]   # same-company 3x jumps touching the universe
    python -m app.research.pit_identity report

Same-company jumps (`jumps`, after `confirm`): a 3x one-day move on a symbol that is in the research universe
within LOOKBACK sessions after it (so it would sit inside some feature window) is looked up in Polygon's splits
reference. A split within a few days whose ratio matches the move (within 25%) means the bars missed the
adjustment: earlier prices are multiplied by split_from / split_to (volume divided) via `pit_adjustments`.
Anything else (bad print, spin-off, restructuring, or a genuine extreme move) becomes a `mask`: the stock stays
one continuous series and stays in the universe, and only the price-ratio features whose window spans the jump
are set to missing (pit_features.MASK_SPANS). Volatility features already drop daily moves over 50%, and labels
spanning such a move are masked. Breaks are reserved for confirmed reused symbols.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import time
from datetime import datetime, timezone
from typing import Any, Iterable

import numpy as np
import pandas as pd

GAP_SESSIONS = 20
JUMP = 3.0
LOOKBACK = 252                                  # longest feature window (sessions)
SPLIT_MATCH = 1.25                              # a split explains a jump if the ratios agree within 25%
SEP = "@"

DDL = """
CREATE TABLE IF NOT EXISTS pit_identity_breaks (
    ticker TEXT NOT NULL, last_old TEXT NOT NULL, first_new TEXT NOT NULL, reasons TEXT NOT NULL,
    old_cik TEXT, new_cik TEXT, old_name TEXT, new_name TEXT, decision TEXT NOT NULL, checked_at TEXT NOT NULL,
    PRIMARY KEY (ticker, last_old));
CREATE TABLE IF NOT EXISTS pit_adjustments (
    ticker TEXT NOT NULL, before TEXT NOT NULL, price_factor REAL NOT NULL, source TEXT NOT NULL,
    checked_at TEXT NOT NULL, PRIMARY KEY (ticker, before));
"""


def detect(conn: sqlite3.Connection) -> pd.DataFrame:
    """Candidate breaks: one row per (ticker, last_old, first_new) with the reasons that flagged it."""
    bars = pd.read_sql("SELECT d, ticker, c FROM pit_bars WHERE ticker IN "
                       "(SELECT ticker FROM pit_tickers WHERE type = 'CS') ORDER BY ticker, d", conn)
    sessions = pd.Index(sorted(bars.d.unique()))
    bars["si"] = sessions.get_indexer(bars.d)
    g = bars.groupby("ticker", sort=False)
    prev_d, prev_si, prev_c = g.d.shift(1), g.si.shift(1), g.c.shift(1)
    out = pd.DataFrame({"ticker": bars.ticker, "last_old": prev_d, "first_new": bars.d,
                        "gap": (bars.si - prev_si) >= GAP_SESSIONS,
                        "jump": ((bars.c / prev_c) >= JUMP) | ((bars.c / prev_c) <= 1 / JUMP)})
    out["delisted"] = False
    dl = dict(conn.execute("SELECT ticker, substr(delisted_utc, 1, 10) FROM pit_tickers "
                           "WHERE delisted_utc IS NOT NULL AND delisted_utc <> ''").fetchall())
    if dl:
        when = out.ticker.map(dl)
        out["delisted"] = when.notna() & (when >= out.last_old) & (when < out.first_new)
    flags = out[["delisted", "gap", "jump"]]
    out = out[prev_d.notna() & flags.any(axis=1)].copy()
    out["reasons"] = out[["delisted", "gap", "jump"]].apply(lambda r: ",".join(k for k in r.index if r[k]), axis=1)
    return out[["ticker", "last_old", "first_new", "reasons"]].reset_index(drop=True)


def _reference(key: str, ticker: str, day: str) -> dict[str, Any] | None:
    from app.research import pit_data as P

    page = P._get(f"{P.BASE}/v3/reference/tickers?ticker={ticker}&date={day}&limit=5", key, retries=3)
    res = [r for r in page.get("results") or [] if r.get("ticker") == ticker]
    return res[0] if res else None


def decide(cands: str, old: dict[str, Any] | None, new: dict[str, Any] | None) -> str:
    reasons = set(cands.split(","))
    if old and new:
        if old.get("cik") and new.get("cik"):
            return "split" if old["cik"] != new["cik"] else "same"
        return "split" if (old.get("name") or "").lower() != (new.get("name") or "").lower() else "same"
    if reasons & {"delisted", "gap"}:
        return "split"                           # earlier company unknown: never join across a long break
    return "same"


def confirm(conn: sqlite3.Connection, key: str, *, pace: float = 12.5, log=print,
            universe: set[str] | None = None) -> dict[str, int]:
    """Reference lookups for candidates; with `universe` (symbols ever in the research universe), only those:
    a reused symbol that never enters the universe cannot affect any dataset row."""
    conn.executescript(DDL)
    cands = detect(conn)
    if universe is not None:
        cands = cands[cands.ticker.isin({base(t) for t in universe})]
    done = {(t, d) for t, d in conn.execute("SELECT ticker, last_old FROM pit_identity_breaks")}
    counts: dict[str, int] = {}
    todo = [r for r in cands.itertuples(index=False) if (r.ticker, r.last_old) not in done]
    for k, r in enumerate(todo):
        old, new = _reference(key, r.ticker, r.last_old), _reference(key, r.ticker, r.first_new)
        time.sleep(pace)
        dec = decide(r.reasons, old, new)
        with conn:
            conn.execute("INSERT OR REPLACE INTO pit_identity_breaks VALUES (?,?,?,?,?,?,?,?,?,?)",
                         (r.ticker, r.last_old, r.first_new, r.reasons, (old or {}).get("cik"), (new or {}).get("cik"),
                          (old or {}).get("name"), (new or {}).get("name"), dec,
                          datetime.now(timezone.utc).isoformat()))
        counts[dec] = counts.get(dec, 0) + 1
        if k % 25 == 0:
            log(json.dumps({"checked": f"{k + 1}/{len(todo)}", **counts}))
    return counts


def splits(conn: sqlite3.Connection) -> dict[str, list[str]]:
    """{ticker: sorted last_old dates of confirmed splits}; empty if the check was never run."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'pit_identity_breaks'").fetchone():
        return {}
    out: dict[str, list[str]] = {}
    for t, d in conn.execute("SELECT ticker, last_old FROM pit_identity_breaks WHERE decision = 'split' "
                             "ORDER BY ticker, last_old"):
        out.setdefault(t, []).append(d)
    return out


def adjustments(conn: sqlite3.Connection) -> list[tuple[str, str, float]]:
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'pit_adjustments'").fetchone():
        return []
    return conn.execute("SELECT ticker, before, price_factor FROM pit_adjustments ORDER BY ticker, before").fetchall()


def universe_jumps(conn: sqlite3.Connection, panel: pd.DataFrame) -> pd.DataFrame:
    """Same-company jump candidates (decision 'same' or not yet checked, reason includes jump) whose symbol is in
    `panel` (a research universe: d, ticker) within LOOKBACK sessions after the jump."""
    cands = detect(conn)
    cands = cands[cands.reasons.str.contains("jump")]
    if conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'pit_identity_breaks'").fetchone():
        decided = {(t, d) for t, d in conn.execute(
            "SELECT ticker, last_old FROM pit_identity_breaks WHERE decision IN ('split', 'mask', 'adjusted')")}
        cands = cands[[(t, d) not in decided for t, d in zip(cands.ticker, cands.last_old)]]
    sessions = pd.Index([r[0] for r in conn.execute("SELECT DISTINCT d FROM pit_bars ORDER BY d")])
    member = panel.assign(si=sessions.get_indexer(panel.d), base=panel.ticker.map(base)) \
        .groupby("base").si.apply(np.asarray)
    keep = []
    for r in cands.itertuples(index=False):
        si = member.get(r.ticker)
        j = sessions.get_loc(r.first_new)
        keep.append(si is not None and bool(((si >= j) & (si <= j + LOOKBACK)).any()))
    return cands[keep].reset_index(drop=True)


def _splits_near(key: str, ticker: str, a: str, b: str) -> list[dict[str, Any]]:
    from app.research import pit_data as P

    lo = (pd.Timestamp(a) - pd.Timedelta(days=5)).date().isoformat()
    hi = (pd.Timestamp(b) + pd.Timedelta(days=5)).date().isoformat()
    page = P._get(f"{P.BASE}/v3/reference/splits?ticker={ticker}&execution_date.gte={lo}"
                  f"&execution_date.lte={hi}&limit=20", key, retries=3)
    return page.get("results") or []


def resolve_jumps(conn: sqlite3.Connection, key: str, jumps: pd.DataFrame, *, pace: float = 12.5,
                  splits_fn=None, log=print) -> list[dict[str, Any]]:
    conn.executescript(DDL)
    splits_fn = splits_fn or _splits_near
    closes = {}
    out = []
    for r in jumps.itertuples(index=False):
        if r.ticker not in closes:
            closes[r.ticker] = dict(conn.execute("SELECT d, c FROM pit_bars WHERE ticker = ?", (r.ticker,)))
        ratio = closes[r.ticker][r.first_new] / closes[r.ticker][r.last_old]
        found = splits_fn(key, r.ticker, r.last_old, r.first_new)
        time.sleep(pace)
        match = [s for s in found if s.get("split_from") and s.get("split_to")
                 and abs(np.log(ratio) - np.log(s["split_from"] / s["split_to"])) < np.log(SPLIT_MATCH)]
        now = datetime.now(timezone.utc).isoformat()
        with conn:
            if match:
                f = match[0]["split_from"] / match[0]["split_to"]
                conn.execute("INSERT OR REPLACE INTO pit_adjustments VALUES (?,?,?,?,?)",
                             (r.ticker, r.first_new, f, f"polygon split {match[0].get('execution_date')}", now))
                action = "adjusted"
            else:
                action = "mask"
            conn.execute("INSERT OR REPLACE INTO pit_identity_breaks VALUES (?,?,?,?,?,?,?,?,?,?)",
                         (r.ticker, r.last_old, r.first_new, r.reasons, None, None, None, None, action, now))
        rec = {"ticker": r.ticker, "last_old": r.last_old, "first_new": r.first_new, "ratio": round(float(ratio), 4),
               "action": action}
        out.append(rec)
        log(json.dumps(rec))
    return out


def actions(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """Per-symbol record of every split, break and adjustment (for the dataset manifest)."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'pit_identity_breaks'").fetchone():
        return []
    return [dict(zip(("ticker", "last_old", "first_new", "reasons", "action"), r)) for r in conn.execute(
        "SELECT ticker, last_old, first_new, reasons, decision FROM pit_identity_breaks "
        "WHERE decision IN ('split', 'mask', 'adjusted') ORDER BY ticker, last_old")]


def masks(conn: sqlite3.Connection) -> list[tuple[str, str]]:
    """(identity, first session after the jump) for unexplained same-company jumps."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'pit_identity_breaks'").fetchone():
        return []
    rows = conn.execute("SELECT ticker, first_new FROM pit_identity_breaks WHERE decision = 'mask'").fetchall()
    if not rows:
        return []
    ids = identity(pd.Series([t for t, _ in rows]), pd.Series([d for _, d in rows]), splits(conn))
    return [(i, d) for i, (_, d) in zip(ids, rows)]


def identity(ticker: pd.Series, d: pd.Series, cuts: dict[str, list[str]]) -> pd.Series:
    """Identity per bar: the symbol, or `symbol@last_old` for rows of an earlier company (d <= its last bar)."""
    out = ticker.astype(object).copy()
    for t, ends in cuts.items():
        m = (ticker == t).to_numpy()
        if not m.any():
            continue
        dd = d[m].to_numpy()
        lab = np.array([t] * m.sum(), dtype=object)
        for end in reversed(ends):              # earliest segment wins for the oldest rows
            lab[dd <= end] = f"{t}{SEP}{end}"
        out.loc[m] = lab
    return out


def base(name: str) -> str:
    return name.split(SEP, 1)[0]


def read_bars(conn: sqlite3.Connection, columns: Iterable[str], tickers: list[str] | None = None) -> pd.DataFrame:
    """pit_bars with identity-split tickers. `tickers` may name split identities (`X@date`)."""
    cols = ", ".join(["d", "ticker", *columns])
    if tickers is None:
        bars = pd.read_sql(f"SELECT {cols} FROM pit_bars", conn)
    else:
        bases = sorted({base(t) for t in tickers})
        marks = ",".join("?" * len(bases))
        bars = pd.read_sql(f"SELECT {cols} FROM pit_bars WHERE ticker IN ({marks})", conn, params=bases)
    for t, before, f in adjustments(conn):      # splits the bars missed: earlier prices onto the later basis
        m = (bars.ticker == t) & (bars.d < before)
        for col in ("o", "h", "l", "c", "vw"):
            if col in bars:
                bars.loc[m, col] = bars.loc[m, col] * f
        if "v" in bars:
            bars.loc[m, "v"] = bars.loc[m, "v"] / f
    cuts = splits(conn)
    if cuts:
        bars["ticker"] = identity(bars.ticker, bars.d, cuts)
    if tickers is not None:
        bars = bars[bars.ticker.isin(set(tickers))]
    return bars


def report(conn: sqlite3.Connection) -> dict[str, Any]:
    cands = detect(conn)
    out: dict[str, Any] = {"candidates": int(len(cands)),
                           "by_reason": cands.reasons.value_counts().to_dict()}
    if conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'pit_identity_breaks'").fetchone():
        out["decisions"] = dict(conn.execute("SELECT decision, COUNT(*) FROM pit_identity_breaks GROUP BY 1"))
        out["splits"] = [dict(zip(("ticker", "last_old", "first_new", "reasons", "old_name", "new_name"), r))
                         for r in conn.execute("SELECT ticker, last_old, first_new, reasons, old_name, new_name "
                                               "FROM pit_identity_breaks WHERE decision = 'split' ORDER BY ticker")]
    return out


def main() -> int:
    from app.research import pit_data as P

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["detect", "confirm", "jumps", "report"])
    ap.add_argument("--pace", type=float, default=P.PACE_SECONDS)
    ap.add_argument("--top", type=int, default=1000)
    a = ap.parse_args()
    conn = sqlite3.connect(str(P.WAREHOUSE), timeout=60)
    if a.cmd == "detect":
        c = detect(conn)
        print(c.reasons.value_counts().to_string())
        print(c.head(40).to_string())
    elif a.cmd == "confirm":
        from app.research import pit_features as F

        uni = set(F.build(top=a.top, warehouse=P.WAREHOUSE, out=None).ticker)
        print(json.dumps(confirm(conn, P._key(), pace=a.pace, log=lambda m: print(m, flush=True), universe=uni)))
    elif a.cmd == "jumps":
        from app.research import pit_features as F

        panel = F.build(top=a.top, warehouse=P.WAREHOUSE, out=None)[["d", "ticker"]]
        j = universe_jumps(conn, panel)
        print(json.dumps({"universe_jumps": int(len(j)), "symbols": int(j.ticker.nunique())}), flush=True)
        res = resolve_jumps(conn, P._key(), j, pace=a.pace, log=lambda m: print(m, flush=True))
        print(json.dumps({"adjusted": sum(r["action"] == "adjusted" for r in res),
                          "mask": sum(r["action"] == "mask" for r in res)}))
    else:
        print(json.dumps(report(conn), indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
