"""Run the pre-registered hypotheses (config/research_hypotheses.yaml) on the point-in-time panel.

Every hypothesis is evaluated the same way (app.research.evaluation): per-date rank IC on
non-overlapping dates with Newey-West t, decile spread with a block-bootstrap interval, hit rate
against the cross-sectional median, split-half sign stability; p-values adjusted across ALL
registered tests (Holm, Benjamini-Hochberg). Models are walk-forward (retrain every 21 sessions on
the trailing 252, purge = horizon) and add magnitude (out-of-sample R^2 vs zero) and calibrated
P(outperform) (isotonic fit on the training window only; Brier vs 0.25, reliability).

    python -m app.research.experiments run
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from app.research.evaluation import benjamini_hochberg, evaluate, holm, per_date, rank_ic, thin
from app.research.pit_features import FEATURES, OUT as PANEL

ROOT = Path(__file__).resolve().parents[2]
REGISTRY = ROOT / "config" / "research_hypotheses.yaml"
RESULTS = PANEL.parent / "pit_results.json"
RETRAIN_EVERY = 21
TRAIN_SESSIONS = 252


def _ranked(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    return df.groupby("d")[cols].rank(pct=True).sub(0.5).fillna(0.0)


def _frame(df: pd.DataFrame, score: pd.Series, h: int, pred: pd.Series | None = None) -> pd.DataFrame:
    out = pd.DataFrame({"d": df.d.values, "ticker": df.ticker.values, "score": score.values,
                        "ret": df[f"y{h}_dm"].values})
    if pred is not None:
        out["pred"] = pred.values
    return out.dropna(subset=["score", "ret"])


def _halves(frame: pd.DataFrame) -> list[float]:
    dates = sorted(frame.d.unique())
    mid = dates[len(dates) // 2]
    return [float(per_date(frame[frame.d < mid], rank_ic).mean()), float(per_date(frame[frame.d >= mid], rank_ic).mean())]


def walk_forward(df: pd.DataFrame, h: int, kind: str) -> tuple[pd.Series, pd.Series, dict]:
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.isotonic import IsotonicRegression
    from sklearn.linear_model import Ridge

    X = _ranked(df, FEATURES)
    y = df[f"y{h}_dm"]
    y_clip = y.clip(y.quantile(0.01), y.quantile(0.99))
    dates = np.array(sorted(df.d.unique()))
    pred = pd.Series(np.nan, index=df.index)
    prob = pd.Series(np.nan, index=df.index)
    for k in range(TRAIN_SESSIONS + h, len(dates), RETRAIN_EVERY):
        train_dates = dates[k - TRAIN_SESSIONS - h:k - h]          # purge: labels end before the test window
        test_dates = dates[k:k + RETRAIN_EVERY]
        tr = df.d.isin(train_dates) & y.notna()
        te = df.d.isin(test_dates)
        if tr.sum() < 5000 or te.sum() == 0:
            continue
        model = (Ridge(alpha=10.0) if kind == "ridge" else
                 HistGradientBoostingRegressor(max_depth=3, learning_rate=0.05, max_iter=150, min_samples_leaf=500,
                                               random_state=0))
        model.fit(X[tr], y_clip[tr])
        p_tr, p_te = model.predict(X[tr]), model.predict(X[te])
        pred[te] = p_te
        # calibrated P(outperform the date's average), fit on the training window only
        iso = IsotonicRegression(out_of_bounds="clip").fit(p_tr, (y[tr] > 0).astype(float))
        prob[te] = iso.predict(p_te)
    m = prob.notna() & y.notna()
    outcome = (y[m] > 0).astype(float)
    cal = {"brier": float(((prob[m] - outcome) ** 2).mean()), "brier_baseline": float(((outcome.mean() - outcome) ** 2).mean()),
           "reliability": []}
    bins = pd.qcut(prob[m], 5, duplicates="drop")
    for b, g in outcome.groupby(bins, observed=True):
        cal["reliability"].append({"predicted": round(float(b.mid), 3), "realized": round(float(g.mean()), 3), "n": int(len(g))})
    cal["brier_skill"] = 1 - cal["brier"] / cal["brier_baseline"] if cal["brier_baseline"] else None
    return pred, prob, cal


def run() -> dict:
    reg = yaml.safe_load(REGISTRY.read_text())
    df = pd.read_pickle(PANEL)
    results: dict[str, dict] = {}
    for hyp in reg["single_factor"]:
        h = hyp["horizon"]
        fr = _frame(df, hyp["sign"] * df[hyp["feature"]], h)
        ev = evaluate(fr, hyp["name"], h).as_dict()
        ev["halves_ic"] = _halves(fr)
        results[hyp["id"]] = {"hypothesis": hyp, **ev}
    for hyp in reg["composite"]:
        h = hyp["horizon"]
        parts = [p["sign"] * df.groupby("d")[p["feature"]].rank(pct=True) for p in hyp["parts"]]
        fr = _frame(df, sum(parts) / len(parts), h)
        ev = evaluate(fr, hyp["name"], h).as_dict()
        ev["halves_ic"] = _halves(fr)
        results[hyp["id"]] = {"hypothesis": hyp, **ev}
    for hyp in reg["models"]:
        h = hyp["horizon"]
        pred, prob, cal = walk_forward(df, h, hyp["kind"])
        fr = _frame(df, pred, h, pred)
        ev = evaluate(fr, f"{hyp['name']} ({h})", h).as_dict()
        ev["halves_ic"] = _halves(fr) if len(fr) else [None, None]
        results[hyp["id"]] = {"hypothesis": hyp, **ev, "calibration": cal}
    pvals = {k: v["p_value"] for k, v in results.items() if v.get("p_value") is not None}
    adj_h, adj_bh = holm(pvals), benjamini_hochberg(pvals)
    alpha = reg["alpha"]
    for k, v in results.items():
        v["p_holm"], v["p_bh"] = adj_h.get(k), adj_bh.get(k)
        sp = v.get("spread", {}).get("ci95_block") or (None, None)
        halves = v.get("halves_ic") or [None, None]
        v["supported"] = bool(v["p_holm"] is not None and v["p_holm"] < alpha and sp[0] is not None and
                              (sp[0] > 0 or sp[1] < 0) and None not in halves and np.sign(halves[0]) == np.sign(halves[1]))
    out = {"registry": str(REGISTRY), "registered": reg["registered"], "panel": {
        "rows": int(len(df)), "dates": int(df.d.nunique()), "first": str(df.d.min()), "last": str(df.d.max()),
        "names_per_date": float(df.groupby("d").size().mean()),
        "later_delisted_share": float(df.later_delisted.mean())}, "tests": len(results), "results": results}
    RESULTS.write_text(json.dumps(out, indent=1, default=str))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("run")
    ap.parse_args()
    out = run()
    for k, v in out["results"].items():
        ic = v.get("ic", {})
        print(f"{k} {v['hypothesis']['name'][:38]:38} h{v['horizon']:<3} IC {ic.get('mean', float('nan')):+.4f} "
              f"t {ic.get('t_nw', float('nan')):+.2f} p_holm {v.get('p_holm')} supported={v['supported']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
