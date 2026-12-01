"""Portfolio range corrections, pre-declared after the honesty check found 70.9% coverage (target 80%).

Same random portfolios as portfolio_range_check.py (5-15 stocks, Dirichlet weights, pit_v4, holdout locked), drawn
on EVERY date with 63 sessions of history so that calibration can use earlier portfolios; scored on the lab test
dates only. Point in time: a portfolio formed at session j is used for calibration at session i only if j <= i - 5.

  A  v2       sigma_p = sqrt(s'Rs) (v2 sigma x Ledoit-Wolf correlation); z = v2's pooled stock z10/z90 (as built)
  B  pooled   same sigma_p; z = pooled z10/z90 of past PORTFOLIO outcomes ret / (sigma_p sqrt 5)
  C_sym       as C, but symmetric: +-q, q = 80th percentile of past |ret / (sigma_p sqrt 5)| (no drift in the range)
  C  market   sigma_p = sqrt(beta_p^2 VIXd^2 + sum w_i^2 idio_i^2) (beta_p = w.beta63, VIXd = VIX / 100 / sqrt 252,
              prior-session VIX), z pooled from past portfolio outcomes as in B

Splits: calm vs big-move use the REALIZED market move (descriptive; any calibrated range under-covers big-move
windows chosen in hindsight); VIX high vs low at the forecast date is the split known in advance.
Winner: lowest 80% interval score on the test dates, with coverage reported overall and in calm vs big-move windows.

    PYTHONPATH=. python research/experiments/portfolio_range_corrections.py [--n 1000]
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd

from app.portfolio import risk as R
from app.research import evaluation as EV
from app.research import lab as L
from app.research import pit_features as F
from app.research.pit_data import WAREHOUSE

DATASET = "pit_v4"
OUT = WAREHOUSE.parent / "pit_portfolio_range_corrections.json"
ALPHA = 0.2


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=1000)
    ap.add_argument("--dataset", default=DATASET)
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args()
    df, manifest = F.load_dataset(a.dataset)
    data = L.Data.from_frame(df, manifest["content_sha256"])
    test = sorted({d for _, t in L.folds(data.dates, data.holdout_start, 5) for d in t})
    dates = [d for d in data.dates if d < data.holdout_start]
    pos = {d: i for i, d in enumerate(data.dates)}
    piv = lambda c: df.pivot(index="d", columns="ticker", values=c).reindex(data.dates)  # noqa: E731
    lr, sig, y5, z5, beta, idio = (np.log1p(piv("r1")), piv("sigma_v2"), piv("y5"), piv("z5"), piv("beta63"),
                                   piv("idio63"))
    vix = df.groupby("d").mac_VIXCLS.first().reindex(data.dates)
    rng = np.random.default_rng(20261201)
    rows = []
    for d in dates:
        i = pos[d]
        if i < R.CORR_WINDOW or not np.isfinite(vix.iloc[i]):
            continue
        win = lr.iloc[i - R.CORR_WINDOW + 1: i + 1]
        ok = ((win.notna().sum() >= R.CORR_MIN_OBS) & sig.iloc[i].notna() & y5.iloc[i].notna()
              & beta.iloc[i].notna() & idio.iloc[i].notna())
        names = ok[ok].index.to_numpy()
        if len(names) < 15:
            continue
        mkt = float(np.nanmean(y5.iloc[i].to_numpy()))
        vixd = vix.iloc[i] / 100 / math.sqrt(252)
        for _ in range(a.n):
            k = int(rng.integers(5, 16))
            pick = rng.choice(names, size=k, replace=False)
            w = rng.dirichlet(np.ones(k))
            sp_a = R.portfolio_sigma(w, sig.iloc[i][pick].to_numpy(), R.correlation(win[pick].to_numpy()))
            bp = float(w @ beta.iloc[i][pick].to_numpy())
            sp_c = math.sqrt(bp ** 2 * vixd ** 2 + float((w ** 2) @ (idio.iloc[i][pick].to_numpy() ** 2)))
            ret = float(w @ y5.iloc[i][pick].to_numpy())
            rows.append((i, d, sp_a, sp_c, ret, mkt))
    o = pd.DataFrame(rows, columns=["i", "d", "sp_a", "sp_c", "ret", "mkt"])
    o["za"], o["zc"] = o.ret / (o.sp_a * math.sqrt(5)), o.ret / (o.sp_c * math.sqrt(5))
    out = []
    for d in test:
        i = pos[d]
        cur = o[o.i == i]
        if cur.empty:
            continue
        past = o[o.i <= i - 5]
        zs = z5.iloc[: i - 5 + 1].to_numpy().ravel()
        zs = zs[np.isfinite(zs)]
        qa = np.quantile(zs, [0.1, 0.9])
        if len(past) < 2000:
            continue
        qb = np.quantile(past.za, [0.1, 0.9])
        qc = np.quantile(past.zc, [0.1, 0.9])
        qs = float(np.quantile(past.zc.abs(), 0.8))                # symmetric: 80% of |standardized moves|
        for m, sp, q in (("A_v2", cur.sp_a, qa), ("B_pooled", cur.sp_a, qb), ("C_market", cur.sp_c, qc),
                         ("C_sym", cur.sp_c, (-qs, qs))):
            lo, hi = q[0] * sp * math.sqrt(5), q[1] * sp * math.sqrt(5)
            score = (hi - lo) + (2 / ALPHA) * ((lo - cur.ret).clip(lower=0) + (cur.ret - hi).clip(lower=0))
            out.append(pd.DataFrame({"d": d, "m": m, "inside": (cur.ret >= lo) & (cur.ret <= hi),
                                     "score": score, "width": hi - lo, "mkt": cur.mkt, "vix": vix.iloc[i],
                                     "down": cur.ret < 0, "below": cur.ret < lo, "above": cur.ret > hi}))
    r = pd.concat(out, ignore_index=True)
    per = r.groupby(["m", "d"]).agg(inside=("inside", "mean"), score=("score", "mean"), width=("width", "median"),
                                    mkt=("mkt", "first"), vix=("vix", "first")).reset_index()
    vmed = per[per.m == "A_v2"].vix.median()
    med = per[per.m == "A_v2"].mkt.abs().median()
    res = {"dataset": a.dataset, "test_dates": int(per.d.nunique()), "portfolios_per_date": a.n, "holdout_opened": False}
    base = per[per.m == "A_v2"].set_index("d").score
    rows_by_m = {m: g for m, g in r.groupby("m")}
    for m, g in per.groupby("m"):
        g = g.set_index("d")
        big = g.mkt.abs() > med
        diff = (g.score - base).dropna()
        _, t, n = EV.newey_west_t(EV.thin(diff, 5)) if m != "A_v2" else (0, float("nan"), 0)
        res[m] = {"coverage80": float(g.inside.mean()), "calm": float(g.inside[~big].mean()),
                  "big_move": float(g.inside[big].mean()),
                  "vix_high_at_forecast": float(g.inside[g.vix > vmed].mean()),
                  "vix_low_at_forecast": float(g.inside[g.vix <= vmed].mean()), "interval_score": float(g.score.mean()),
                  "median_width": float(g.width.median()), "score_vs_A": float(diff.mean()), "t_vs_A": float(t),
                  "by_year": {y: float(x.inside.mean()) for y, x in g.groupby(g.index.str[:4])},
                  "down_weeks": float(rows_by_m[m][rows_by_m[m].down].inside.mean()),
                  "up_weeks": float(rows_by_m[m][~rows_by_m[m].down].inside.mean()),
                  "below_range": float(rows_by_m[m].below.mean()), "above_range": float(rows_by_m[m].above.mean())}
    # Fixed calibration constants for the endpoint (method C), from EVERY random portfolio realized before the
    # locked holdout (formed at sessions <= holdout start - 5). Changed only by rerunning this check via the lab.
    last = pos[data.holdout_start] - 5
    cal = o[o.i <= last]
    z10, z90 = np.quantile(cal.zc, [0.10, 0.90])
    q80 = float(np.quantile(cal.zc.abs(), 0.80))
    res["asymmetric_constants_reference"] = {"z10": float(z10), "z90": float(z90), "mean_z": float(cal.zc.mean()),
                                             "note": "not served: z90 > |z10| embeds the sample's upward drift"}
    res["constants"] = {"method": "portfolio_range/C-market-sym/v1", "q80_abs": q80, "z10": -q80, "z90": q80,
                        "symmetric": True,
                        "portfolios": int(len(cal)), "sample_window": [cal.d.min(), cal.d.max()],
                        "dataset": a.dataset, "dataset_hash": manifest["content_sha256"][:12],
                        "as_of": cal.d.max(), "selected": "C chosen over A (as specified) and B after comparing "
                        "them on the same test dates (interval score and coverage); the selection used those dates. "
                        "Then made symmetric (80th percentile of |standardized moves|) so the range carries no drift"}
    from datetime import datetime, timezone

    res["computed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    Path(a.out).write_text(json.dumps(res, indent=1))
    print(json.dumps(res, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
