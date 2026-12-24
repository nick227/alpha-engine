"""Point-in-time observations for series without a home elsewhere: every FRED vintage from ALFRED.

One local table, observations(series, entity, applies_at, available_at, value, vintage, meta, ingested_at).
A row says: the value for `applies_at` (the period the number describes) as first published, or as revised,
on `available_at`. `ingested_at` is the warehouse write time and is never a research join key.
Bars stay in pit_bars/price_bars; this table never copies them. Schema extensions live in warehouse.py.

`asof(rows, sessions)` gives, per session d, the value a researcher could have seen at d's close: among
rows with available_at <= d, the latest period, in its latest vintage published by d. This replaces the
fixed lags in config/factors.yaml (FEDFUNDS 7 days, M2SL 14 days), which made monthly values usable weeks
before their first release, and the latest-vintage-only macro_series, which leaked revisions.

    FRED_API_KEY=... python -m app.research.observations load-fred [--series DGS10 ...] [--start 2014-01-01]
    python -m app.research.observations lags
Local research use only; the key is sent only to api.stlouisfed.org and never printed or stored.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import numpy as np
import pandas as pd
import yaml

from app.market_data.fred import FRED_API_URL, redact
from app.research.pit_data import WAREHOUSE

ROOT = Path(__file__).resolve().parents[2]
REGISTRY = ROOT / "config" / "research_series.yaml"
DB = WAREHOUSE.parent / "observations.db"
PAGE = 100000

DDL = """
CREATE TABLE IF NOT EXISTS observations (
    series TEXT NOT NULL,
    entity TEXT NOT NULL DEFAULT '',      -- '' for market-wide series; a ticker for entity-level values
    applies_at TEXT NOT NULL,             -- the period the value describes (FRED observation date)
    available_at TEXT NOT NULL,           -- first day the value was knowable (ALFRED realtime_start)
    value REAL,                           -- NULL: published as missing ('.')
    vintage TEXT NOT NULL,                -- source vintage id (realtime_start for ALFRED)
    meta TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (series, entity, applies_at, vintage)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_obs_avail ON observations(series, entity, available_at);
"""


def registry(path: Path = REGISTRY) -> dict[str, Any]:
    return yaml.safe_load(path.read_text())


def fred_ids(reg: dict[str, Any] | None = None) -> list[str]:
    reg = reg or registry()
    return [e["id"] for e in reg["series"]["fred"]["entries"]]


def connect(path: Path = DB) -> sqlite3.Connection:
    from app.research.warehouse import ensure

    conn = sqlite3.connect(path, timeout=120)
    ensure(conn)
    return conn


def parse_alfred(series: str, payload: dict) -> list[tuple]:
    """ALFRED observations-by-real-time-period -> observation rows. Each row is one (date, vintage)."""
    out = []
    for o in payload.get("observations") or []:
        v = str(o.get("value", "")).strip()
        val = None if v in ("", ".") else float(v)
        rs = o["realtime_start"]
        out.append((series, "", o["date"], rs, val, rs, "{}"))
    return out


VINTAGE_CHUNK = 1500          # ALFRED allows at most 2,000 vintage dates per observations request


def _get(http, url: str, params: dict) -> dict:
    try:
        resp = http.get(url, timeout=60, params=params)
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:  # never let the key reach a log or traceback
        raise RuntimeError(redact(f"{type(exc).__name__}: {exc}")) from None


def dedupe_vintages(rows: list[tuple]) -> list[tuple]:
    """Keep a vintage only when it changes the period's value: requests split by real-time window repeat
    an unchanged value at each window start, which is not a new publication."""
    out, last = [], {}
    for r in sorted(rows, key=lambda r: (r[2], r[3])):
        k = r[2]
        if k in last and (last[k] == r[4] or (last[k] is None and r[4] is None)):
            continue
        last[k] = r[4]
        out.append(r)
    return out


def fetch_alfred(series: str, start: str, *, key: str, session=None) -> list[tuple]:
    """All vintages of `series` for observations from `start`, requested in windows of VINTAGE_CHUNK
    vintage dates (ALFRED's limit), then de-duplicated (dedupe_vintages)."""
    import requests

    http = session or requests
    base = FRED_API_URL.rsplit("/", 1)[0]
    vintages: list[str] = []
    while True:
        page = _get(http, f"{base}/vintagedates", {"series_id": series, "api_key": key, "file_type": "json",
                                                    "limit": 10000, "offset": len(vintages)})
        got = page.get("vintage_dates") or []
        vintages.extend(got)
        if len(got) < 10000:
            break
    rows: list[tuple] = []
    for i in range(0, len(vintages), VINTAGE_CHUNK):
        lo = vintages[i]
        hi = vintages[i + VINTAGE_CHUNK] if i + VINTAGE_CHUNK < len(vintages) else "9999-12-31"
        offset = 0
        while True:
            page = parse_alfred(series, _get(http, FRED_API_URL, {
                "series_id": series, "api_key": key, "file_type": "json", "observation_start": start,
                "realtime_start": lo, "realtime_end": hi, "limit": PAGE, "offset": offset}))
            rows.extend(page)
            if len(page) < PAGE:
                break
            offset += PAGE
        time.sleep(0.5)
    return dedupe_vintages(rows)


def upsert(conn: sqlite3.Connection, rows: Iterable[tuple]) -> int:
    from app.research.warehouse import write_observations

    return write_observations(conn, rows)


def load(conn: sqlite3.Connection, series: str, entity: str = "") -> pd.DataFrame:
    return pd.read_sql("SELECT applies_at, available_at, value FROM observations WHERE series = ? AND entity = ? "
                       "ORDER BY available_at, applies_at", conn, params=(series, entity))


def asof(rows: pd.DataFrame, sessions: list[str], *, strict: bool = True) -> pd.Series:
    """Value knowable at each session's close: the latest period published before d, in its latest vintage
    published before d. ALFRED gives a vintage's day, not its time (daily series' first vintage is often
    dated the observation day itself), so by default (strict) a vintage counts only from the next session:
    available_at < d. strict=False uses available_at <= d. A period whose latest known vintage is missing
    ('.') yields NaN rather than an older period's value."""
    out = np.full(len(sessions), np.nan)
    if rows.empty:
        return pd.Series(out, index=sessions)
    r = rows.sort_values(["available_at", "applies_at"]).reset_index(drop=True)
    avail, applies, vals = r.available_at.to_numpy(str), r.applies_at.to_numpy(str), r.value.to_numpy(float)
    known: dict[str, float] = {}
    latest_period = ""
    i = 0
    for k, d in enumerate(sessions):          # sessions ascending
        while i < len(r) and (avail[i] < d if strict else avail[i] <= d):
            known[applies[i]] = vals[i]
            latest_period = max(latest_period, applies[i])
            i += 1
        if latest_period:
            out[k] = known[latest_period]
    return pd.Series(out, index=sessions)


def release_lags(conn: sqlite3.Connection, series: str) -> dict[str, Any]:
    """Calendar days from period to first publication, measured from the first vintage of each period."""
    df = pd.read_sql("SELECT applies_at, MIN(available_at) first FROM observations WHERE series = ? "
                     "GROUP BY applies_at", conn, params=(series,))
    if df.empty:
        return {"periods": 0}
    lag = (pd.to_datetime(df["first"]) - pd.to_datetime(df.applies_at)).dt.days
    revised = conn.execute("SELECT COUNT(*) FROM (SELECT applies_at FROM observations WHERE series = ? "
                           "GROUP BY applies_at HAVING COUNT(*) > 1)", (series,)).fetchone()[0]
    return {"periods": int(len(df)), "first_period": df.applies_at.min(), "last_period": df.applies_at.max(),
            "first_release_lag_days": {"p10": float(lag.quantile(0.1)), "median": float(lag.median()),
                                       "p90": float(lag.quantile(0.9))},
            "periods_revised": int(revised)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    lf = sub.add_parser("load-fred")
    lf.add_argument("--series", nargs="*")
    lf.add_argument("--start", default="2014-01-01")
    sub.add_parser("lags")
    a = ap.parse_args()
    conn = connect()
    ids = fred_ids()
    if a.cmd == "load-fred":
        key = os.environ.get("FRED_API_KEY", "").strip()
        if not key:
            raise SystemExit("FRED_API_KEY is not set")
        for s in a.series or ids:
            n = upsert(conn, fetch_alfred(s, a.start, key=key))
            conn.commit()
            print(json.dumps({"series": s, "rows": n, "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}))
    else:
        print(json.dumps({s: release_lags(conn, s) for s in ids}, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
