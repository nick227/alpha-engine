"""Historical base rates for the current situation: what followed situations like today's, with sample sizes.
Not a forecast. Built in the lab from the survivorship-free panel; served read-only by research-context.

States (fixed menu; no other slicing). Built from pit_v4 columns, so ticker-reuse splits and jump masks apply
(rows whose r1 was masked around an unexplained jump drop out):
  move1  r1 / sigma_v2                              <= -2.5 | -2.5..-1 | -1..1 | 1..2.5 | >= 2.5
  volst  percentile of sigma_v2 within the stock's own trailing 252 sessions (min 126)   low < 20 | normal | high > 80
  dhigh  close / trailing 126-session high (pit_v4 dist_high126 + 1)                  >= 0.95 | 0.80..0.95 | < 0.80
  mkt    VIX                                                                               < 15 | 15..25 | > 25
Views: move1, and move1 x volst x dhigh x mkt ("today's cell").

Outcomes per cell and horizon h in (1, 5, 21) sessions, close t -> close t+h (raw): n rows, independent episodes
(distinct dates, greedily thinned to >= h sessions apart), % up, median, p10, p90, mean, and the difference from
the all-days mean with a date-block bootstrap 95% CI over the episode dates (research.evaluation). Stability:
the pre-holdout dates are split in two halves; "differs from normal" only if both halves' CIs exclude 0 on the
same side; otherwise "no reliable difference". Spread: (cell p90 - p10) / (all-days p90 - p10), with a date-block
bootstrap CI; "wider" / "narrower than normal" only when the CI excludes 1. Standardized spread: the same ratio on
outcomes divided by sigma_v2 x sqrt(h) (the stock's own expected range), so a cell of volatile stocks is not "wider"
merely because its stocks are volatile; "more" / "less than its usual range" only when its CI excludes 1. Cells under MIN_EPISODES are served as
counts only.

Holdout: rows whose outcome window reaches the locked last 6 months are excluded, so the vault stays clean.

    python -m app.research.base_rates build [--dataset pit_v4]
"""
from __future__ import annotations

import argparse
import json
import math
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any

import numpy as np

STORE = Path(__file__).resolve().parent / "findings_data"
MANIFEST = STORE / "base_rates.json"
HORIZONS = (1, 5, 21)
MIN_EPISODES = 30
VOL_WINDOW, VOL_MIN = 252, 126
HIGH_WINDOW, HIGH_MIN = 126, 60
EDGES = {
    "move1": ([-2.5, -1.0, 1.0, 2.5], ["<=-2.5", "-2.5..-1", "-1..1", "1..2.5", ">=2.5"]),
    "volst": ([20.0, 80.0], ["low", "normal", "high"]),
    "dhigh": ([0.80, 0.95], ["<0.80", "0.80-0.95", ">=0.95"]),
    "mkt": ([15.0, 25.0], ["<15", "15-25", ">25"]),
}
VIEWS = {"move1": ("move1",), "full": ("move1", "volst", "dhigh", "mkt")}
LABEL_DIFFERS, LABEL_NONE, LABEL_FEW = "differs from normal", "no reliable difference", "too few episodes"


def bucket(name: str, value: float | None) -> str | None:
    """Bucket label for a state value (None when the value is missing), exactly as the menu reads:
    move1 tails are inclusive (<= -2.5, >= 2.5); volst and mkt middles are inclusive (low < 20, high > 80;
    < 15, > 25); dhigh: < 0.80, 0.80..0.95, >= 0.95."""
    if value is None or not math.isfinite(value):
        return None
    edges, labels = EDGES[name]
    if name == "move1":
        if value <= edges[0]:
            return labels[0]
        if value >= edges[-1]:
            return labels[-1]
        return labels[1 + int(np.searchsorted(edges[1:-1], value, side="right"))]
    if name in ("volst", "mkt"):
        return labels[0] if value < edges[0] else labels[2] if value > edges[1] else labels[1]
    return labels[int(np.searchsorted(edges, value, side="right"))]


def episodes(session_idx: np.ndarray, h: int) -> np.ndarray:
    """Distinct session indices thinned greedily so consecutive kept dates are >= h sessions apart."""
    kept, last = [], -10 ** 9
    for i in np.unique(session_idx):
        if i - last >= h:
            kept.append(i)
            last = i
    return np.asarray(kept, dtype=int)


# ── build (lab) ─────────────────────────────────────────────────────────────────────────────────────

def _states(df):
    import pandas as pd

    df = df.sort_values(["ticker", "d"]).reset_index(drop=True)
    g = df.groupby("ticker", sort=False)
    df["move1_v"] = df.r1 / df.sigma_v2
    df["volst_v"] = g.sigma_v2.transform(lambda s: s.rolling(VOL_WINDOW, min_periods=VOL_MIN).rank(pct=True) * 100)
    df["dhigh_v"] = df.dist_high126 + 1.0
    df["mkt_v"] = df.mac_VIXCLS
    for k in EDGES:
        df[k] = [bucket(k, v) for v in df[f"{k}_v"].to_numpy(dtype=float)]
    nxt_d, nxt_r1 = g.d.shift(-1), g.r1.shift(-1)
    df["y1"] = nxt_r1.where(nxt_d.notna())
    df["z1"] = df.y1 / df.sigma_v2                         # outcomes in the stock's own expected-range units
    return df, pd


def spread_ci(dates_idx: np.ndarray, y: np.ndarray, h: int, spread_all: float, *, reps: int = 400,
              seed: int = 0) -> tuple[float, float]:
    """95% CI of (cell p90 - p10) / spread_all: resample blocks of h consecutive cell dates (h-session outcomes on
    nearby dates overlap) and recompute the cell's spread from all rows on the drawn dates."""
    order = np.argsort(dates_idx, kind="stable")
    d, v = dates_idx[order], y[order]
    uniq, start = np.unique(d, return_index=True)
    end = np.r_[start[1:], len(d)]
    k, block = len(uniq), max(2, h)
    rng = np.random.default_rng(seed)
    out = []
    for _ in range(reps):
        firsts = rng.integers(0, max(1, k - block + 1), int(math.ceil(k / block)))
        pick = np.concatenate([np.arange(f, min(f + block, k)) for f in firsts])[:k]
        sample = np.concatenate([v[start[i]:end[i]] for i in pick])
        q10, q90 = np.quantile(sample, [0.10, 0.90])
        out.append((q90 - q10) / spread_all)
    return float(np.percentile(out, 2.5)), float(np.percentile(out, 97.5))


def _cell_stats(rows, dates_idx, y, h, mean_all, half_split, reps=1000, spread_all=None, z=None,
                zspread_all=None) -> dict[str, Any]:
    from app.research import evaluation as EV

    ep = episodes(dates_idx, h)
    out: dict[str, Any] = {"n": int(len(y)), "episodes": int(len(ep))}
    if len(ep) < MIN_EPISODES:
        out["label"] = LABEL_FEW
        return out
    import pandas as pd

    per = pd.Series(y).groupby(dates_idx).mean()
    out.update(pct_up=float((y > 0).mean()), median=float(np.median(y)), p10=float(np.quantile(y, 0.10)),
               p90=float(np.quantile(y, 0.90)), mean=float(y.mean()))
    diff = (per.loc[ep] - mean_all).to_numpy()
    lo, hi = EV.block_bootstrap_ci(diff, block=2, reps=reps)
    out.update(diff_from_normal=float(diff.mean()), diff_ci95=[lo, hi])
    side = []
    for half in (ep[ep < half_split], ep[ep >= half_split]):
        if len(half) < 5:
            side.append(0)
            continue
        a, b = EV.block_bootstrap_ci((per.loc[half] - mean_all).to_numpy(), block=2, reps=reps)
        side.append(1 if a > 0 else -1 if b < 0 else 0)
    out["label"] = LABEL_DIFFERS if side[0] == side[1] != 0 else LABEL_NONE
    if spread_all:
        out["spread_ratio"] = float((out["p90"] - out["p10"]) / spread_all)
        lo, hi = spread_ci(dates_idx, y, h, spread_all)
        out["spread_ci_low"], out["spread_ci_high"] = lo, hi
        out["spread_label"] = ("wider than normal" if lo > 1 else "narrower than normal" if hi < 1
                               else "no reliable spread difference")
    if zspread_all is not None and z is not None:
        ok = np.isfinite(z)
        zz, dz = z[ok], dates_idx[ok]
        if len(zz) and len(np.unique(dz)) >= 2:
            q10, q90 = np.quantile(zz, [0.10, 0.90])
            out["std_spread_ratio"] = float((q90 - q10) / zspread_all)
            lo, hi = spread_ci(dz, zz, h, zspread_all)
            out["std_spread_ci_low"], out["std_spread_ci_high"] = lo, hi
            out["std_spread_label"] = ("more than its usual range" if lo > 1 else "less than its usual range"
                                       if hi < 1 else "no reliable difference from its usual range")
    return out


def build(dataset: str = "pit_v4", *, record_ledger: bool = True, datasets_dir: Path | None = None,
          store: Path | None = None) -> dict[str, Any]:
    from app.research import lab as L
    from app.research import pit_features as F

    store = store or STORE
    df, manifest = F.load_dataset(dataset, datasets_dir) if datasets_dir else F.load_dataset(dataset)
    holdout = L.Data.from_frame(df, manifest["content_sha256"]).holdout_start
    df, pd = _states(df)
    sessions = pd.Index(sorted(df.d.unique()))
    df["si"] = sessions.get_indexer(df.d)
    cut = sessions.get_loc(holdout)
    df = df[df.si < cut]
    half_split = int(np.median(np.unique(df.si)))
    labels = {"y1": "y1", 5: "y5", 21: "y21"}
    recs, trials = [], 0
    for h in HORIZONS:
        col = "y1" if h == 1 else labels[h]
        base = df[(df.si + h < cut) & df[col].notna()]
        mean_all = float(base[col].mean())
        q10, q90 = np.quantile(base[col].to_numpy(dtype=float), [0.10, 0.90])
        spread_all = float(q90 - q10)
        zcol = f"z{h}"
        zall = base[zcol].to_numpy(dtype=float)
        zall = zall[np.isfinite(zall)]
        zq10, zq90 = np.quantile(zall, [0.10, 0.90])
        zspread_all = float(zq90 - zq10)
        for view, dims in VIEWS.items():
            sub = base.dropna(subset=list(dims))
            for key, grp in sub.groupby(list(dims)):
                key = key if isinstance(key, tuple) else (key,)
                stats = _cell_stats(grp, grp.si.to_numpy(), grp[col].to_numpy(dtype=float), h, mean_all, half_split,
                                    spread_all=spread_all, z=grp[zcol].to_numpy(dtype=float), zspread_all=zspread_all)
                recs.append({"view": view, "cell": "|".join(f"{d}={k}" for d, k in zip(dims, key)), "horizon": h,
                             **{k: v for k, v in stats.items() if k != "diff_ci95"},
                             "diff_ci_low": (stats.get("diff_ci95") or [None, None])[0],
                             "diff_ci_high": (stats.get("diff_ci95") or [None, None])[1],
                             "all_days_mean": mean_all, "all_days_spread": spread_all,
                             "all_days_std_spread": zspread_all})
                trials += 1
    table = pd.DataFrame(recs)
    as_of = sessions[cut - 1]
    path = store / f"base_rates_{as_of}.parquet"
    for old in store.glob("base_rates_*.parquet"):
        old.unlink()
    table.to_parquet(path, index=False)
    survive = table[table.label == LABEL_DIFFERS]
    man = {"table": path.name, "tableAsOf": as_of, "dataset": dataset, "dataset_hash": manifest["content_sha256"][:12],
           "holdout_start": holdout, "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "horizons": list(HORIZONS), "min_episodes": MIN_EPISODES, "views": {k: list(v) for k, v in VIEWS.items()},
           "edges": {k: {"edges": e, "labels": lab} for k, (e, lab) in EDGES.items()},
           "windows": {"volst": [VOL_WINDOW, VOL_MIN], "dhigh": [HIGH_WINDOW, HIGH_MIN]},
           "cells": int(len(table)), "cells_with_enough_episodes": int((table.label != LABEL_FEW).sum()),
           "cells_differ_from_normal": int(len(survive)),
           "cells_spread_differs": int(table.get("spread_label", pd.Series(dtype=str)).isin(
               ["wider than normal", "narrower than normal"]).sum()),
           "cells_std_spread_differs": int(table.get("std_spread_label", pd.Series(dtype=str)).isin(
               ["more than its usual range", "less than its usual range"]).sum()),
           "trials": trials,
           "stability_rule": "differs from normal only if the CI excludes 0 on the same side in both halves"}
    (store / MANIFEST.name).write_text(json.dumps(man, indent=1))
    load.cache_clear()
    if record_ledger:                                       # every view x cell x horizon is a trial
        conn = L._ledger()
        for r in recs:
            L.record(conn, scenario_id=f"base_rates:{r['view']}:{r['cell']}", family="base_rates",
                     target=f"ret_{r['horizon']}s", stage="build", scenario_hash=man["dataset_hash"],
                     dataset_hash=manifest["content_sha256"], folds_n=2, metrics={k: r[k] for k in r
                     if k in ("n", "episodes", "pct_up", "diff_from_normal", "label")}, baseline={}, oof=None)
        conn.close()
    return man


# ── serve (production, read-only) ───────────────────────────────────────────────────────────────────

@lru_cache(maxsize=1)
def load() -> tuple[dict[str, Any], Any] | None:
    import pandas as pd

    try:
        man = json.loads(MANIFEST.read_text(encoding="utf-8"))
        return man, pd.read_parquet(STORE / man["table"])
    except (OSError, ValueError, KeyError):
        return None


def state_from_closes(closes: list[float]) -> dict[str, float | None]:
    """move1, volst, dhigh values at the last close, from that stock's stored closes up to the session only.
    sigma_v2 = price_range/v2's daily volatility (discontinuities over 40% removed, so r1 is None there)."""
    from app.forecast import price_range as PR

    c = np.asarray(closes, dtype=float)[:, None]
    rets, sig = PR.daily_vol(c)
    r1, s = rets[-1, 0], sig[-1, 0]
    out: dict[str, float | None] = {"move1": float(r1 / s) if np.isfinite(r1) and np.isfinite(s) and s > 0 else None}
    hist = sig[-VOL_WINDOW:, 0]
    hist = hist[np.isfinite(hist)]
    out["volst"] = float((hist <= s).mean() * 100) if len(hist) >= VOL_MIN and np.isfinite(s) else None
    hw = c[-HIGH_WINDOW:, 0]
    out["dhigh"] = float(c[-1, 0] / np.nanmax(hw)) if np.isfinite(hw).sum() >= HIGH_MIN else None
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["build"])
    ap.add_argument("--dataset", default="pit_v4")
    a = ap.parse_args()
    print(json.dumps(build(a.dataset), indent=1))
