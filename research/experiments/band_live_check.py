"""Pre-declared live check of the band-adjusted range (docs/research/2026-12-01-band-live-check.md).

    PYTHONPATH=. python research/experiments/band_live_check.py --db <read-only alpha.db copy> [--no-record]
"""
from __future__ import annotations

import argparse
import json
import sqlite3

import pandas as pd

from app.forecast import price_range as P
from app.forecast import range_band as RB

BANDS = [("<1σ", 0.0, 1.0), ("1–2.5σ", 1.0, 2.5), ("≥2.5σ", 2.5, float("inf"))]
WEEKS_REQUIRED, TARGET = 12, 0.80


def independent_weeks(sessions: list[str], every: int = 5) -> int:
    kept, last = 0, -10 ** 9
    for i, _ in enumerate(sorted(sessions)):
        if i - last >= every:
            kept, last = kept + 1, i
    return kept


def evaluate(conn: sqlite3.Connection) -> dict:
    q = ("SELECT ticker, feature_session, inside80, state_json FROM price_range_forecasts WHERE method = ? "
         "AND horizon_sessions = 5 AND evaluated_at IS NOT NULL")
    served = pd.read_sql(q, conn, params=(RB.SERVED_METHOD,))
    v2 = pd.read_sql(q, conn, params=(P.METHOD,))
    if served.empty:
        return {"status": "waiting", "independent_weeks": 0}
    start = served.feature_session.min()
    both = served.merge(v2[v2.feature_session >= start], on=["ticker", "feature_session"], suffixes=("_s", "_v"))
    both["move1"] = [json.loads(s)["move1"] if s else None for s in both.state_json_s]
    both = both.dropna(subset=["move1"])
    weeks = independent_weeks(sorted(both.feature_session.unique()))
    out = {"start": start, "rows": int(len(both)), "independent_weeks": weeks}
    if weeks < WEEKS_REQUIRED:
        return {**out, "status": "waiting"}
    bands = {}
    for name, lo, hi in BANDS:
        b = both[(both.move1 >= lo) & (both.move1 < hi)]
        bands[name] = {"rows": int(len(b)), "served": float(b.inside80_s.mean()), "v2": float(b.inside80_v.mean())}
    gap = lambda k: max(abs(v[k] - TARGET) for v in bands.values() if v["rows"])   # noqa: E731
    keep = gap("served") < gap("v2")
    return {**out, "status": "decided", "bands": bands, "worst_gap_served": gap("served"), "worst_gap_v2": gap("v2"),
            "decision": "keep" if keep else "revert to price_range/v2"}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--no-record", action="store_true")
    a = ap.parse_args()
    res = evaluate(sqlite3.connect(f"file:{a.db}?mode=ro", uri=True))
    if res["status"] == "decided" and not a.no_record:
        from app.research import lab as L

        conn = L._ledger()
        res["run_id"] = L.record(conn, scenario_id="band_live_check", family="live_checks", target="range_5s",
                                 stage="decision", scenario_hash="docs/research/2026-12-01-band-live-check.md",
                                 dataset_hash="production", folds_n=0, metrics=res, baseline={}, oof=None)
    print(json.dumps(res, indent=1, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
