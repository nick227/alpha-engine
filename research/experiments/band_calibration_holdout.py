"""Single pre-declared holdout run: band calibration of state_cluster_range5 vs price_range/v2.
See docs/research/2026-12-01-band-calibration-predeclared.md. Refuses to run twice or on a changed scenario.

    PYTHONPATH=. python research/experiments/band_calibration_holdout.py
"""
from __future__ import annotations

import json
import math

import numpy as np
import pandas as pd

from app.research import evaluation as EV
from app.research import lab as L
from app.research.pit_data import WAREHOUSE

SCENARIO = "state_cluster_range5"
FROZEN_HASH = "a51a27a23bbe9bc42c653a602f1a5a0a6f595176875e1cfa62da184a6a93d3ee"
BANDS = [("<1σ", 0.0, 1.0), ("1–2.5σ", 1.0, 2.5), ("≥2.5σ", 2.5, math.inf)]
TARGET, GUARD = 0.80, 0.005
OUT = WAREHOUSE.parent / "band_calibration_holdout.json"


def _score(o: pd.DataFrame) -> pd.Series:
    return (o.hi - o.lo) + (2 / L.ALPHA) * ((o.lo - o.ret).clip(lower=0) + (o.ret - o.hi).clip(lower=0))


def _bands(o: pd.DataFrame) -> dict:
    out = {}
    for name, lo, hi in BANDS:
        b = o[(o.m1 >= lo) & (o.m1 < hi)]
        cov = float(((b.ret >= b.lo) & (b.ret <= b.hi)).mean())
        out[name] = {"rows": int(len(b)), "dates": int(b.d.nunique()), "coverage80": cov, "gap": abs(cov - TARGET)}
    return out


def main() -> int:
    import sys

    dry = "--dry-run" in sys.argv          # same code on the already-seen walk-forward folds; no holdout, no ledger
    conn = L._ledger()
    if conn.execute("SELECT 1 FROM runs WHERE scenario_id = ? AND stage = 'holdout'", (SCENARIO,)).fetchone():
        raise SystemExit("already run on the holdout: this test is single-use")
    sc = L.load_scenario(SCENARIO)
    if sc.hash() != FROZEN_HASH:
        raise SystemExit(f"scenario changed since pre-declaration ({sc.hash()})")
    data = L.Data.load("pit_v4")
    lab = L.labels(sc, data)
    if dry:
        cand, _ = L.run_oof(sc, data, stage="full", lab=lab)
        base = L._baseline_oof(data, sc.target, lab, L._fold_list(sc, data, "full"), sc.baseline)
        rec = {"run_id": "dry-run"}
    else:
        rec = L.run_scenario(sc, data, stage="holdout", conn=conn, allow_holdout=True)   # the single ledgered access
        path = conn.execute("SELECT oof_path FROM runs WHERE run_id = ?", (rec["run_id"],)).fetchone()[0]
        cand = pd.read_parquet(path)
        base = L._baseline_oof(data, sc.target, lab, L._fold_list(sc, data, "holdout"), sc.baseline)
    m1 = data.panel.assign(m1=(data.panel.r1 / data.panel.sigma_v2).abs())[["d", "ticker", "m1"]]
    rows = []
    for name, o in (("candidate", cand), ("v2", base)):
        o = o.merge(m1, on=["d", "ticker"]).dropna(subset=["ret", "lo", "hi", "m1"])
        rows.append(o)
    keys = rows[0][["d", "ticker"]].merge(rows[1][["d", "ticker"]])
    cand, base = (o.merge(keys) for o in rows)
    bc, bv = _bands(cand), _bands(base)
    worst_c, worst_v = max(b["gap"] for b in bc.values()), max(b["gap"] for b in bv.values())
    sc_c, sc_v = _score(cand).groupby(cand.d).mean(), _score(base).groupby(base.d).mean()
    diff = (sc_c - sc_v).dropna().sort_index()
    mean, t, n = EV.newey_west_t(EV.thin(diff, 5))
    se = abs(mean / t) if t and np.isfinite(t) and t != 0 else float("nan")
    upper = mean + 1.645 * se
    limit = GUARD * float(sc_v.mean())
    # informational: date-block bootstrap of the worst-band gap difference
    dates = sorted(cand.d.unique())
    rng = np.random.default_rng(0)
    gc, gv = cand.groupby("d"), base.groupby("d")
    boots = []
    for _ in range(500):
        starts = rng.integers(0, max(1, len(dates) - 5), math.ceil(len(dates) / 5))
        pick = [dates[i] for s in starts for i in range(s, min(s + 5, len(dates)))]
        c_ = pd.concat([gc.get_group(d) for d in pick]); v_ = pd.concat([gv.get_group(d) for d in pick])
        boots.append(max(b["gap"] for b in _bands(c_).values()) - max(b["gap"] for b in _bands(v_).values()))
    primary = worst_c < worst_v
    guard_ok = bool(np.isfinite(upper) and upper <= limit)
    res = {"scenario": SCENARIO, "scenario_hash": FROZEN_HASH, "holdout_start": data.holdout_start,
           "holdout_run_id": rec["run_id"], "rows": int(len(cand)), "dates": int(cand.d.nunique()),
           "bands": {"candidate": bc, "v2": bv},
           "primary": {"worst_gap_candidate": worst_c, "worst_gap_v2": worst_v, "improves": primary,
                       "gap_difference_ci95_bootstrap": [float(np.percentile(boots, 2.5)), float(np.percentile(boots, 97.5))]},
           "guardrail": {"mean_diff": float(mean), "se": float(se), "upper_one_sided_95": float(upper), "limit": float(limit),
                         "v2_mean_score": float(sc_v.mean()), "independent_dates": int(n), "holds": guard_ok},
           "overall": {"candidate_score": float(sc_c.mean()), "v2_score": float(sc_v.mean()),
                       "candidate_coverage": float(((cand.ret >= cand.lo) & (cand.ret <= cand.hi)).mean()),
                       "v2_coverage": float(((base.ret >= base.lo) & (base.ret <= base.hi)).mean())},
           "verdict": "PASS" if primary and guard_ok else "FAIL"}
    if dry:
        res["dry_run"] = "walk-forward test folds (already seen), not the holdout"
    else:
        OUT.write_text(json.dumps(res, indent=1))
    print(json.dumps(res, indent=1, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
