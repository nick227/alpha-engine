"""Portfolio range honesty check for POST /api/portfolio/risk (pit_v4, survivorship-free, holdout locked).

On every lab test date (the 3 walk-forward test blocks, 2025-08-28 .. 2026-05-27; the holdout from 2026-05-28 is
not touched): draw N random portfolios of 5-15 stocks from that date's universe with Dirichlet(1) dollar
weights, compute the 5-session 80% range exactly as the endpoint does (app.portfolio.risk: v2 sigma per stock,
Ledoit-Wolf correlation of the 63 daily log returns ending at the date, v2's pooled z10/z90 from outcomes
realized by the date), and check whether the realized 5-session portfolio return fell inside.

Reports coverage overall, by year, and in calm vs big-market-move windows (realized size of the cross-section's
average 5-session move: descriptive only), with a date-clustered bootstrap interval. Writes
~/alpha-research/warehouse/pit_portfolio_range.json and the `portfolio_range` key of the findings file.

    PYTHONPATH=. python research/experiments/portfolio_range_check.py [--n 1000]
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from app.portfolio import risk as R
from app.research import findings as FND
from app.research import lab as L
from app.research import pit_features as F
from app.research.pit_data import WAREHOUSE

DATASET = "pit_v4"
OUT = WAREHOUSE.parent / "pit_portfolio_range.json"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=1000)
    a = ap.parse_args()
    df, manifest = F.load_dataset(DATASET)
    data = L.Data.from_frame(df, manifest["content_sha256"])
    test_dates = sorted({d for _, test in L.folds(data.dates, data.holdout_start, 5) for d in test})
    dates = data.dates
    pos = {d: i for i, d in enumerate(dates)}
    lr = np.log1p(df.pivot(index="d", columns="ticker", values="r1").reindex(dates))
    sig = df.pivot(index="d", columns="ticker", values="sigma_v2").reindex(dates)
    y5 = df.pivot(index="d", columns="ticker", values="y5").reindex(dates)
    z5 = df.pivot(index="d", columns="ticker", values="z5").reindex(dates)
    rng = np.random.default_rng(20261201)
    rows = []
    for d in test_dates:
        i = pos[d]
        if i < R.CORR_WINDOW or d >= data.holdout_start:
            continue
        known = z5.iloc[: i - 5 + 1].to_numpy().ravel()          # z of windows ending by d (realized by d)
        known = known[np.isfinite(known)]
        z10, z90 = np.quantile(known, [0.10, 0.90])
        win = lr.iloc[i - R.CORR_WINDOW + 1: i + 1]
        ok_cols = (win.notna().sum() >= R.CORR_MIN_OBS) & sig.iloc[i].notna() & y5.iloc[i].notna()
        names = ok_cols[ok_cols].index.to_numpy()
        mkt = float(np.nanmean(y5.iloc[i].to_numpy()))
        for _ in range(a.n):
            k = int(rng.integers(5, 16))
            pick = rng.choice(names, size=k, replace=False)
            w = rng.dirichlet(np.ones(k))
            corr = R.correlation(win[pick].to_numpy())
            sp = R.portfolio_sigma(w, sig.iloc[i][pick].to_numpy(), corr)
            lo, hi = R.range_move(sp, z10, z90)
            ret = float(w @ y5.iloc[i][pick].to_numpy())
            rows.append((d, k, lo, hi, ret, mkt))
    o = pd.DataFrame(rows, columns=["d", "k", "lo", "hi", "ret", "mkt"])
    o["inside"] = (o.ret >= o.lo) & (o.ret <= o.hi)
    o["below"], o["above"] = o.ret < o.lo, o.ret > o.hi
    per = o.groupby("d").agg(inside=("inside", "mean"), mkt=("mkt", "first"))
    big = per.mkt.abs() > per.mkt.abs().median()

    def ci(x: pd.Series) -> list[float]:
        b = np.random.default_rng(0)
        v = x.to_numpy()
        boots = [v[b.integers(0, len(v), len(v))].mean() for _ in range(2000)]
        return [float(np.percentile(boots, 2.5)), float(np.percentile(boots, 97.5))]

    res = {"check": "portfolio_range/v1", "dataset": DATASET, "dataset_hash": manifest["content_sha256"][:12],
           "computed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "method": "app.portfolio.risk: v2 sigma x Ledoit-Wolf correlation (63 sessions), v2 pooled z10/z90, 5 sessions",
           "portfolios_per_date": a.n, "dates": int(per.shape[0]), "portfolios": int(len(o)),
           "test_window": [per.index.min(), per.index.max()], "holdout_opened": False,
           "coverage80": float(o.inside.mean()), "coverage80_ci95": ci(per.inside),
           "below": float(o.below.mean()), "above": float(o.above.mean()),
           "calm_windows": {"coverage80": float(per.inside[~big].mean()), "dates": int((~big).sum())},
           "big_move_windows": {"coverage80": float(per.inside[big].mean()), "dates": int(big.sum())},
           "by_year": {y: float(g.inside.mean()) for y, g in per.groupby(per.index.str[:4])},
           "by_size": {f"{lo}-{hi}": float(o[(o.k >= lo) & (o.k <= hi)].inside.mean()) for lo, hi in ((5, 8), (9, 12), (13, 15))},
           "worst_dates": {d: float(v) for d, v in per.inside.nsmallest(5).items()},
           "single_stock_reference_coverage80": None}
    # the same dates' single-stock v2 coverage, for comparison
    s_in = []
    for d in per.index:
        i = pos[d]
        known = z5.iloc[: i - 5 + 1].to_numpy().ravel()
        known = known[np.isfinite(known)]
        z10, z90 = np.quantile(known, [0.10, 0.90])
        zz = z5.iloc[i].to_numpy()
        zz = zz[np.isfinite(zz)]
        s_in.append(float(((zz >= z10) & (zz <= z90)).mean()))
    res["single_stock_reference_coverage80"] = float(np.mean(s_in))
    OUT.write_text(json.dumps(res, indent=1))
    f = json.loads(FND.FILE.read_text())
    f["portfolio_range"] = res
    FND.FILE.write_text(json.dumps(f, indent=1, default=str))
    print(json.dumps(res, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
