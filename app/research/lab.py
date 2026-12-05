"""Research lab: hypotheses as small YAML scenarios, tested walk-forward against a baseline, all runs ledgered.

Workflow
  1. clues      series land in observations.db / the dataset (pit_features build-dataset)
  2. guess      research/scenarios/<id>.yaml             (lab new <id>)
  3. test       walk-forward on fixed folds vs a baseline  (lab run --screen | --full)
  4. record     one ledger row per run + out-of-fold predictions (~/alpha-research/warehouse/lab.db, oof/)
  5. combine    equal-weight average of stored predictions, no retraining (lab combine)
  6. final exam the last 6 months of the dataset are locked (lab run --holdout logs every access as a trial)

Scenario fields: id, hypothesis (one sentence), family, inputs (feature expressions, see lab_features),
target (range_5s | range_21s | rank_5s | bigmove_5s), method (scale | ridge | lightgbm | lightgbm_quantile),
baseline (price_range_v2 | zero | base_rate | <scenario id>), horizon (sessions; must match the target).
Range targets may set params.calibration (static | rolling | running | aci | by_vol; see calibration.py).

Folds are fixed for every scenario: expanding training window (first 126 sessions), 63-session test blocks,
training labels purged one horizon before each block. Reproducible: scenario hash + dataset content hash +
code commit are stored on every run, and every random choice is seeded from the scenario hash.

    python -m app.research.lab new <id> [--target T --family F]
    python -m app.research.lab run [ids...] [--screen | --full] [--changed] [--holdout]
    python -m app.research.lab board [--target T]
    python -m app.research.lab combine --target T --members a,b,c
    python -m app.research.lab noise <id>
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import yaml

from app.research import evaluation as EV
from app.research.lab_features import Evaluator, columns_used, normalize
from app.research.pit_data import WAREHOUSE

ROOT = Path(__file__).resolve().parents[2]
SCENARIOS = ROOT / "research" / "scenarios"
LEDGER = WAREHOUSE.parent / "lab.db"
OOF_DIR = WAREHOUSE.parent / "oof"
CACHE_DIR = WAREHOUSE.parent / "lab_cache"
DATASET = "pit_v1"
MIN_TRAIN = 126
TEST_BLOCK = 63
HOLDOUT_MONTHS = 6
ALPHA = 0.2                                   # 80% intervals
TARGETS: dict[str, dict[str, Any]] = {
    "range_1s": {"kind": "range", "h": 1, "ret": "y1", "baselines": ("price_range_v2",)},
    "range_5s": {"kind": "range", "h": 5, "ret": "y5", "baselines": ("price_range_v2",)},
    "range_21s": {"kind": "range", "h": 21, "ret": "y21", "baselines": ("price_range_v2",)},
    "range_63s": {"kind": "range", "h": 63, "ret": "y63", "baselines": ("price_range_v2",)},
    "rank_5s": {"kind": "rank", "h": 5, "ret": "y5", "baselines": ("zero",)},
    "rank_21s": {"kind": "rank", "h": 21, "ret": "y21", "baselines": ("zero",)},
    "bigmove_5s": {"kind": "binary", "h": 5, "ret": "y5", "baselines": ("base_rate",)},
}
METHODS = ("scale", "ridge", "lightgbm", "lightgbm_quantile", "knn")
REQUIRED = ("id", "hypothesis", "family", "inputs", "target", "method", "baseline", "horizon")

LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    scenario_id TEXT NOT NULL,
    family TEXT NOT NULL,
    target TEXT NOT NULL,
    stage TEXT NOT NULL,                 -- screen | full | holdout | noise | combine
    scenario_hash TEXT NOT NULL,
    dataset_hash TEXT NOT NULL,
    code_commit TEXT,
    folds INTEGER NOT NULL,
    metrics_json TEXT NOT NULL,
    baseline_json TEXT NOT NULL,
    oof_path TEXT,
    created_at TEXT NOT NULL
);
CREATE VIEW IF NOT EXISTS family_trials AS
    SELECT family, COUNT(*) AS trials, SUM(stage = 'holdout') AS holdout_trials FROM runs GROUP BY family;
"""


class LabError(RuntimeError):
    pass


class HoldoutLocked(LabError):
    pass


# ── scenarios ──────────────────────────────────────────────────────────────────────────────────────────

@dataclass
class Scenario:
    id: str
    hypothesis: str
    family: str
    inputs: list[str]
    target: str
    method: str
    baseline: str
    horizon: int
    params: dict[str, Any] = field(default_factory=dict)
    lane: str = "stock"                     # stock | macro | any (lab_rules); not part of the hash

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Scenario":
        missing = [k for k in REQUIRED if k not in d]
        if missing:
            raise LabError(f"scenario {d.get('id')!r} is missing {missing}")
        sc = cls(id=str(d["id"]), hypothesis=str(d["hypothesis"]), family=str(d["family"]),
                 inputs=[normalize(x) for x in d["inputs"]], target=str(d["target"]), method=str(d["method"]),
                 baseline=str(d["baseline"]), horizon=int(d["horizon"]), params=dict(d.get("params") or {}),
                 lane=str(d.get("lane", "stock")))
        from app.research.lab_rules import LANES
        if sc.lane not in LANES:
            raise LabError(f"{sc.id}: lane must be one of {LANES}")
        if sc.target not in TARGETS:
            raise LabError(f"{sc.id}: unknown target {sc.target!r} ({sorted(TARGETS)})")
        if sc.horizon != TARGETS[sc.target]["h"]:
            raise LabError(f"{sc.id}: horizon {sc.horizon} does not match target {sc.target}")
        if sc.method not in METHODS:
            raise LabError(f"{sc.id}: unknown method {sc.method!r} ({METHODS})")
        if sc.method == "knn" and TARGETS[sc.target]["kind"] != "range":
            raise LabError(f"{sc.id}: method 'knn' takes a range target")
        if sc.method == "scale" and (TARGETS[sc.target]["kind"] != "range" or len(sc.inputs) != 1):
            raise LabError(f"{sc.id}: method 'scale' takes exactly one daily-volatility input and a range target")
        if not sc.inputs:
            raise LabError(f"{sc.id}: no inputs")
        if "calibration" in sc.params and TARGETS[sc.target]["kind"] != "range":
            raise LabError(f"{sc.id}: params.calibration applies to range targets only")
        return sc

    def hash(self) -> str:
        body = json.dumps({k: getattr(self, k) for k in (*REQUIRED, "params")}, sort_keys=True)
        return hashlib.sha256(body.encode()).hexdigest()

    def seed(self) -> int:
        return int(self.hash()[:8], 16)


def load_scenario(ident: str, root: Path = SCENARIOS) -> Scenario:
    p = Path(ident) if str(ident).endswith((".yaml", ".yml")) else root / f"{ident}.yaml"
    if not p.exists():
        raise LabError(f"no scenario {ident!r} at {p}")
    return Scenario.from_dict(yaml.safe_load(p.read_text()))


def all_scenarios(root: Path = SCENARIOS) -> list[Scenario]:
    return [Scenario.from_dict(yaml.safe_load(p.read_text())) for p in sorted(root.glob("*.yaml"))]


def new_scenario(ident: str, *, target: str = "rank_5s", family: str = "misc", root: Path = SCENARIOS) -> Path:
    p = root / f"{ident}.yaml"
    if p.exists():
        raise LabError(f"{p} already exists")
    t = TARGETS[target]
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(yaml.safe_dump({
        "id": ident, "hypothesis": "One sentence: what should predict what, and why.", "family": family,
        "inputs": ["rank_within_day(zscore(r5, 60))"], "target": target,
        "method": "ridge", "baseline": t["baselines"][0], "horizon": t["h"]}, sort_keys=False))
    return p


# ── dataset, folds, holdout ────────────────────────────────────────────────────────────────────────────

@dataclass
class Data:
    panel: pd.DataFrame            # sorted by d, ticker; RangeIndex
    dataset_hash: str
    evaluator: Evaluator
    dates: list[str]
    holdout_start: str
    lane: str = "stock"
    rolling: bool = False                   # stock-panel rolling holdout (lab_rules); False = fixed last-N-months
    spent: frozenset = frozenset()

    @classmethod
    def from_frame(cls, df: pd.DataFrame, dataset_hash: str, *, cache_dir: Path | None = None,
                   holdout_months: int = HOLDOUT_MONTHS, lane: str = "stock", rolling: bool = False,
                   spent: set[str] | None = None) -> "Data":
        from app.research import lab_rules as R

        panel = df.sort_values(["d", "ticker"]).reset_index(drop=True)
        dates = sorted(panel.d.unique())
        if rolling:
            holdout_start = R.boundary(dates, set(spent or ()))
        else:
            cutoff = (pd.Timestamp(dates[-1]) - pd.DateOffset(months=holdout_months)).date().isoformat()
            holdout_start = next(d for d in dates if d > cutoff)
        return cls(panel, dataset_hash, Evaluator(panel, dataset_hash=dataset_hash, cache_dir=cache_dir), dates,
                   holdout_start, lane, rolling, frozenset(spent or ()))

    @classmethod
    def load(cls, name: str = DATASET, *, conn: sqlite3.Connection | None = None) -> "Data":
        """Stock-lane datasets use the rolling holdout (spent periods read from the ledger); a manifest with
        holdout_months (the sandbox) keeps a fixed holdout."""
        from app.research import lab_rules as R
        from app.research.pit_features import load_dataset

        df, manifest = load_dataset(name)
        lane = manifest.get("lane", "stock")
        if "holdout_months" in manifest:
            return cls.from_frame(df, manifest["content_sha256"], cache_dir=CACHE_DIR,
                                  holdout_months=int(manifest["holdout_months"]), lane=lane)
        conn = conn or _ledger()
        return cls.from_frame(df, manifest["content_sha256"], cache_dir=CACHE_DIR, lane=lane, rolling=True,
                              spent=R.spent(conn))


def folds(dates: list[str], holdout_start: str, h: int, *, holdout: bool = False) -> list[tuple[list[str], list[str]]]:
    """[(train dates, test dates)]. Boundaries are the same for every scenario; training dates end one
    horizon before the test block (labels look h sessions ahead, so they would overlap the block)."""
    pre = [d for d in dates if d < holdout_start]
    if holdout:
        test = [d for d in dates if d >= holdout_start]
        return [(dates[:max(0, len(pre) - h)], test)]
    out = []
    for start in range(MIN_TRAIN, len(pre), TEST_BLOCK):
        test = pre[start:start + TEST_BLOCK]
        train = pre[:max(0, start - h)]
        if test and train:
            out.append((train, test))
    return out


# ── targets ────────────────────────────────────────────────────────────────────────────────────────────

def target_frame(data: Data, target: str) -> pd.DataFrame:
    """Per row: label columns for the target (NaN where the outcome is unknown or broken)."""
    t = TARGETS[target]
    p = data.panel
    h = t["h"]
    out = pd.DataFrame({"d": p.d, "ticker": p.ticker})
    ret = p[t["ret"]].astype(float)
    if t["kind"] == "range":
        out["ret"] = ret
        out["scale0"] = p["sigma_v2"].astype(float) * math.sqrt(h)      # price_range/v2 sigma over the horizon
    elif t["kind"] == "rank":
        out["ret"] = ret
        out["y"] = ret.groupby(p.d.to_numpy()).rank(pct=True) - 0.5
    else:
        z = ret / (p["sigma_v2"].astype(float) * math.sqrt(h))
        out["y"] = (z.abs() > 2).astype(float).where(z.notna())
    return out


# ── methods ────────────────────────────────────────────────────────────────────────────────────────────

def _matrix(X: pd.DataFrame, rows: np.ndarray, med: pd.Series | None = None) -> tuple[np.ndarray, pd.Series]:
    sub = X.loc[rows]
    med = sub.median() if med is None else med
    return sub.fillna(med).fillna(0.0).to_numpy(), med


def _lightgbm(kind: str, seed: int, params: dict[str, Any], *, quantile: float | None = None):
    try:
        import lightgbm as lgb
    except ImportError:
        raise LabError("lightgbm is not installed (methods lightgbm / lightgbm_quantile need it)") from None
    base = {"n_estimators": 200, "learning_rate": 0.05, "num_leaves": 15, "min_child_samples": 200,
            "subsample": 0.8, "subsample_freq": 1, "colsample_bytree": 0.8, "random_state": seed, "verbose": -1,
            **params}
    if quantile is not None:
        return lgb.LGBMRegressor(objective="quantile", alpha=quantile, **base)
    return lgb.LGBMClassifier(**base) if kind == "binary" else lgb.LGBMRegressor(**base)


def _fit_predict(sc: Scenario, X: pd.DataFrame, lab: pd.DataFrame, tr: np.ndarray, te: np.ndarray,
                 kind: str) -> dict[str, np.ndarray]:
    """Fit on training rows only, predict test rows. Range: returns lo/hi of the 80% interval."""
    from sklearn.linear_model import LogisticRegression, Ridge
    from sklearn.preprocessing import StandardScaler

    alpha = float(sc.params.get("alpha", 10.0))
    if kind == "range":
        ret, scale0 = lab["ret"].to_numpy(), lab["scale0"].to_numpy()
        if sc.method == "scale":                                  # input is a daily vol: scale it to the horizon
            scale = X.iloc[:, 0].to_numpy() * math.sqrt(sc.horizon)
        elif sc.method == "knn":                                  # nearest past situations set the width
            scale = scale0 * _knn_multiplier(X, ret / scale0, tr, int(sc.params.get("k", 200)))
        elif sc.method == "lightgbm_quantile":
            Xtr, med = _matrix(X, tr)
            Xte, _ = _matrix(X, te, med)
            ok = np.isfinite(ret[tr])
            lo = _lightgbm(kind, sc.seed(), sc.params, quantile=ALPHA / 2).fit(Xtr[ok], ret[tr][ok]).predict(Xte)
            hi = _lightgbm(kind, sc.seed(), sc.params, quantile=1 - ALPHA / 2).fit(Xtr[ok], ret[tr][ok]).predict(Xte)
            return {"lo": np.minimum(lo, hi), "hi": np.maximum(lo, hi)}
        else:                                                     # learn log(|move| / v2 scale) from the inputs
            y = np.log(np.abs(ret) / scale0 + 1e-4)
            ok = np.isfinite(y)
            ok[~np.isin(np.arange(len(y)), tr)] = False
            Xtr, med = _matrix(X, np.flatnonzero(ok))
            Xall, _ = _matrix(X, np.arange(len(X)), med)
            if sc.method == "ridge":
                ss = StandardScaler().fit(Xtr)
                model = Ridge(alpha=alpha).fit(ss.transform(Xtr), y[ok])
                pred = model.predict(ss.transform(Xall))
            else:
                pred = _lightgbm("reg", sc.seed(), sc.params).fit(Xtr, y[ok]).predict(Xall)
            scale = scale0 * np.exp(pred - np.nanmean(pred[tr]))
        if "calibration" in sc.params:                            # sequential recalibration (calibration.py)
            from app.research.calibration import calibrate

            dates = np.sort(lab["d"].unique())
            di = np.searchsorted(dates, lab["d"].to_numpy())
            try:
                return calibrate(ret, scale, di, tr, te, sc.horizon, ALPHA, sc.params)
            except ValueError as exc:
                raise LabError(str(exc)) from None
        return _calibrated_interval(ret, scale, tr, te)
    yv = lab["y"].to_numpy()
    ok = np.isfinite(yv[tr])
    Xtr, med = _matrix(X, tr[ok])
    Xte, _ = _matrix(X, te, med)
    if sc.method in ("lightgbm", "lightgbm_quantile"):
        model = _lightgbm(kind, sc.seed(), sc.params).fit(Xtr, yv[tr][ok] if kind != "binary" else yv[tr][ok].astype(int))
        pred = model.predict_proba(Xte)[:, 1] if kind == "binary" else model.predict(Xte)
    else:
        ss = StandardScaler().fit(Xtr)
        if kind == "binary":
            pred = LogisticRegression(C=1.0 / alpha, max_iter=500).fit(ss.transform(Xtr), yv[tr][ok].astype(int)) \
                .predict_proba(ss.transform(Xte))[:, 1]
        else:
            pred = Ridge(alpha=alpha).fit(ss.transform(Xtr), yv[tr][ok]).predict(ss.transform(Xte))
    return {"pred": pred}


def _knn_multiplier(X: pd.DataFrame, z: np.ndarray, tr: np.ndarray, k: int) -> np.ndarray:
    """Per row: sqrt(mean z^2 of its k nearest TRAINING rows) / sqrt(mean z^2 of all training rows), where z is the
    outcome in v2-scale units. Inputs are standardized on the training rows (median-filled). Training rows use
    their k nearest OTHER training rows (leave-self-out), so the calibration step never sees a row's own outcome."""
    from sklearn.neighbors import NearestNeighbors

    ok = np.zeros(len(z), dtype=bool)
    ok[tr] = np.isfinite(z[tr])
    pool = np.flatnonzero(ok)
    Xtr, med = _matrix(X, pool)
    mu, sd = Xtr.mean(axis=0), Xtr.std(axis=0)
    sd[sd == 0] = 1.0
    Xall, _ = _matrix(X, np.arange(len(X)), med)
    Ztr, Zall = (Xtr - mu) / sd, (Xall - mu) / sd
    z2 = z[pool] ** 2
    base = float(np.mean(z2))
    nn = NearestNeighbors(n_neighbors=min(k + 1, len(pool))).fit(Ztr)
    _, idx = nn.kneighbors(Zall)
    in_pool = np.full(len(z), -1)
    in_pool[pool] = np.arange(len(pool))
    out = np.empty(len(z))
    for i in range(len(z)):
        nb = idx[i]
        nb = nb[nb != in_pool[i]][:k]                         # leave self out (training rows)
        out[i] = math.sqrt(float(np.mean(z2[nb])) / base)
    return out


def _calibrated_interval(ret: np.ndarray, scale: np.ndarray, tr: np.ndarray, te: np.ndarray) -> dict[str, np.ndarray]:
    """80% interval = scale x the training rows' empirical 10%/90% standardized-move quantiles."""
    z = ret[tr] / scale[tr]
    z = z[np.isfinite(z)]
    if z.size < 100:
        raise LabError("too few training outcomes to calibrate an interval")
    q_lo, q_hi = np.quantile(z, [ALPHA / 2, 1 - ALPHA / 2])
    s = scale[te]
    return {"lo": q_lo * s, "hi": q_hi * s}


# ── scoring ────────────────────────────────────────────────────────────────────────────────────────────

def _per_date(oof: pd.DataFrame, kind: str) -> pd.Series:
    """Per-date score: interval score (range, lower is better), rank IC (rank), Brier (binary, lower is better)."""
    if kind == "range":
        miss = (2 / ALPHA) * ((oof.lo - oof.ret).clip(lower=0) + (oof.ret - oof.hi).clip(lower=0))
        return ((oof.hi - oof.lo) + miss).groupby(oof.d).mean()
    if kind == "rank":
        frame = oof.rename(columns={"pred": "score"})[["d", "ticker", "score", "ret"]]
        return EV.per_date(frame, EV.rank_ic)
    return ((oof.pred - oof.y) ** 2).groupby(oof.d).mean()


def summarize(oof: pd.DataFrame, kind: str, h: int) -> dict[str, Any]:
    o = oof.dropna(subset=["ret"] if kind != "binary" else ["y"])
    o = o[np.isfinite(o.lo) & np.isfinite(o.hi)] if kind == "range" else o[np.isfinite(o.pred)]
    if o.empty:
        return {"rows": 0}
    pd_ = _per_date(o, kind)
    thin = EV.thin(pd_, h)
    mean, t, n = EV.newey_west_t(thin)
    out: dict[str, Any] = {"rows": int(len(o)), "dates": int(pd_.size), "independent_dates": int(n)}
    if kind == "range":
        inside = (o.ret >= o.lo) & (o.ret <= o.hi)
        out.update(interval_score=float(pd_.mean()), coverage80=float(inside.mean()),
                   median_width=float((o.hi - o.lo).median()))
    elif kind == "rank":
        out.update(rank_ic=float(pd_.mean()), rank_ic_t=float(t))
    else:
        out.update(brier=float(pd_.mean()), event_rate=float(o.y.mean()))
    out["per_date"] = {str(k): float(v) for k, v in pd_.items()}
    return out


def compare(model: dict[str, Any], base: dict[str, Any], kind: str, h: int) -> dict[str, Any]:
    """Model minus baseline per date (thinned to independent dates), with a Newey-West t.
    Range/binary: negative diff = better (lower score); rank: positive = better. `better` needs |t| >= 2
    in the right direction; it is not adjusted for the family's trial count (shown on the board)."""
    a, b = pd.Series(model.get("per_date", {})), pd.Series(base.get("per_date", {}))
    diff = (a - b).dropna().sort_index()
    if diff.size < 3:
        return {"diff": None}
    mean, t, n = EV.newey_west_t(EV.thin(diff, h))
    signed_t = -t if kind in ("range", "binary") else t        # positive = model better than the baseline
    return {"diff": float(diff.mean()), "t": float(t), "independent_dates": int(n),
            "better": bool(np.isfinite(signed_t) and signed_t >= 2.0)}   # direction AND |t| >= 2 (not luck-adjusted)


# ── running ────────────────────────────────────────────────────────────────────────────────────────────

def _baseline_oof(data: Data, target: str, lab: pd.DataFrame, fold_list, name: str) -> pd.DataFrame:
    kind = TARGETS[target]["kind"]
    parts = []
    idx_by_date = data.panel.groupby("d").indices
    for k, (train, test) in enumerate(fold_list):
        tr = np.concatenate([idx_by_date[d] for d in train])
        te = np.concatenate([idx_by_date[d] for d in test])
        if kind == "range":
            res = _calibrated_interval(lab["ret"].to_numpy(), lab["scale0"].to_numpy(), tr, te)
        elif kind == "binary":
            res = {"pred": np.full(len(te), np.nanmean(lab["y"].to_numpy()[tr]))}
        else:
            res = {"pred": np.zeros(len(te))}
        parts.append(_oof_part(lab, te, k, res))
    return pd.concat(parts, ignore_index=True)


def _oof_part(lab: pd.DataFrame, te: np.ndarray, k: int, res: dict[str, np.ndarray]) -> pd.DataFrame:
    part = lab.iloc[te][[c for c in ("d", "ticker", "ret", "y") if c in lab]].copy()
    part["fold"] = k
    for c, v in res.items():
        part[c] = v
    return part.reset_index(drop=True)


def _fold_list(sc: Scenario, data: Data, stage: str, period: str | None = None) -> list[tuple[list[str], list[str]]]:
    if stage == "holdout" and data.rolling:
        from app.research import lab_rules as R

        if period is None:
            raise HoldoutLocked("the stock panel's holdout is rolling: name one locked period (--period YYYY-MM)")
        first, last = R.confirmatory_period(data.dates, period, set(data.spent))
        h = TARGETS[sc.target]["h"]
        pre = [d for d in data.dates if d < first]
        return [(pre[:max(0, len(pre) - h)], [d for d in data.dates if first <= d <= last])]
    fold_list = folds(data.dates, data.holdout_start, TARGETS[sc.target]["h"], holdout=(stage == "holdout"))
    if stage == "screen":
        fold_list = fold_list[-1:]
    if not fold_list:
        raise LabError("no folds: dataset too short")
    if stage != "holdout" and any(d >= data.holdout_start for _, test in fold_list for d in test):
        raise HoldoutLocked("a fold reaches into the locked holdout")
    return fold_list


def labels(sc: Scenario, data: Data, *, shuffle: bool = False) -> pd.DataFrame:
    """Target labels; with shuffle, outcomes are permuted among the stocks of each date (seeded by the
    scenario hash), keeping each date's distribution but breaking any link to the stock's inputs."""
    lab = target_frame(data, sc.target)
    if shuffle:
        rng = np.random.default_rng(sc.seed())
        cols = [c for c in ("ret", "y") if c in lab]
        for _, rows in lab.groupby("d").indices.items():
            lab.loc[rows, cols] = lab.loc[rng.permutation(rows), cols].to_numpy()
    return lab


def run_oof(sc: Scenario, data: Data, *, stage: str, shuffle_labels: bool = False,
            lab: pd.DataFrame | None = None, period: str | None = None) -> tuple[pd.DataFrame, int]:
    kind = TARGETS[sc.target]["kind"]
    fold_list = _fold_list(sc, data, stage, period)
    lab = labels(sc, data, shuffle=shuffle_labels) if lab is None else lab
    X = pd.DataFrame({e: data.evaluator(e) for e in sc.inputs})
    idx_by_date = data.panel.groupby("d").indices
    parts = []
    for k, (train, test) in enumerate(fold_list):
        tr = np.concatenate([idx_by_date[d] for d in train])
        te = np.concatenate([idx_by_date[d] for d in test])
        parts.append(_oof_part(lab, te, k, _fit_predict(sc, X, lab, tr, te, kind)))
    return pd.concat(parts, ignore_index=True), len(fold_list)


def _ledger(path: Path = LEDGER) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.executescript(LEDGER_DDL)
    return conn


def _commit() -> str | None:
    from app.research.pit_features import _commit as c

    info = c()
    return (info["commit"] + ("+dirty" if info["dirty"] else "")) if info["commit"] else None


def record(conn: sqlite3.Connection, *, scenario_id: str, family: str, target: str, stage: str, scenario_hash: str,
           dataset_hash: str, folds_n: int, metrics: dict, baseline: dict, oof: pd.DataFrame | None,
           oof_dir: Path = OOF_DIR) -> str:
    run_id = f"run_{uuid.uuid4().hex[:12]}"
    path = None
    if oof is not None:
        oof_dir.mkdir(parents=True, exist_ok=True)
        path = oof_dir / f"{run_id}.parquet"
        oof.to_parquet(path, index=False)
    slim = lambda m: {k: v for k, v in m.items() if k != "per_date"}   # noqa: E731 (per-date series live in the oof)
    conn.execute("INSERT INTO runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                 (run_id, scenario_id, family, target, stage, scenario_hash, dataset_hash, _commit(), folds_n,
                  json.dumps(slim(metrics)), json.dumps(slim(baseline)), str(path) if path else None,
                  datetime.now(timezone.utc).isoformat(timespec="seconds")))
    conn.commit()
    return run_id


def run_scenario(sc: Scenario, data: Data, *, stage: str = "full", conn: sqlite3.Connection | None = None,
                 oof_dir: Path = OOF_DIR, shuffle_labels: bool = False, allow_holdout: bool = False,
                 period: str | None = None) -> dict[str, Any]:
    """stage: screen (last fold) | full (all folds) | noise (full, labels shuffled within dates) | holdout
    (train on everything before the locked period, test on it: only with allow_holdout, always ledgered)."""
    if stage == "holdout" and not allow_holdout:
        raise HoldoutLocked(f"dates from {data.holdout_start} onward are locked; "
                            "pass --holdout to open them (every access is recorded as a trial)")
    if stage == "holdout" and conn is None:
        raise HoldoutLocked("holdout runs must be recorded in the ledger")
    from app.research import lab_rules as R

    try:
        R.check_lane(sc.lane, sc.id, data.lane, set().union(*(columns_used(e) for e in sc.inputs)))
    except R.RuleError as exc:
        raise LabError(str(exc)) from None
    t = TARGETS[sc.target]
    lab = labels(sc, data, shuffle=shuffle_labels)               # model and baseline see the same labels
    try:
        oof, n_folds = run_oof(sc, data, stage=stage, lab=lab, period=period)
    except R.RuleError as exc:
        raise HoldoutLocked(str(exc)) from None
    m = summarize(oof, t["kind"], t["h"])
    base = _resolve_baseline(sc, data, stage, conn, lab, period)
    cmp_ = compare(m, base, t["kind"], t["h"])
    rec = {"scenario": sc.id, "target": sc.target, "stage": stage, "folds": n_folds,
           "metrics": {k: v for k, v in m.items() if k != "per_date"},
           "baseline": {"name": sc.baseline, **{k: v for k, v in base.items() if k != "per_date"}}, "vs_baseline": cmp_}
    if conn is not None:
        rec["run_id"] = record(conn, scenario_id=sc.id, family=sc.family, target=sc.target, stage=stage,
                               scenario_hash=sc.hash(), dataset_hash=data.dataset_hash, folds_n=n_folds,
                               metrics={**m, "vs_baseline": cmp_}, baseline={"name": sc.baseline, **base},
                               oof=oof, oof_dir=oof_dir)
        if stage == "holdout" and data.rolling:                   # one confirmatory test per locked period
            first, last = R.confirmatory_period(data.dates, period, set(data.spent))
            R.spend(conn, period, first, last, rec["run_id"], sc.id)
            rec["period"] = period
    return rec


def _resolve_baseline(sc: Scenario, data: Data, stage: str, conn: sqlite3.Connection | None,
                      lab: pd.DataFrame | None = None, period: str | None = None) -> dict[str, Any]:
    t = TARGETS[sc.target]
    if sc.baseline in ("price_range_v2", "zero", "base_rate"):
        lab = target_frame(data, sc.target) if lab is None else lab
        oof = _baseline_oof(data, sc.target, lab, _fold_list(sc, data, stage, period), sc.baseline)
        if sc.baseline == "zero":   # no ranking information: a rank IC of exactly 0 on every test date
            dates = sorted(oof.dropna(subset=["ret"]).d.unique())
            return {"rows": int(len(oof)), "dates": len(dates), "rank_ic": 0.0, "per_date": {d: 0.0 for d in dates}}
        return summarize(oof, t["kind"], t["h"])
    if conn is None:
        raise LabError(f"baseline {sc.baseline!r} is a scenario: it needs the ledger")
    if stage == "noise":
        raise LabError("noise runs need a built-in baseline (the stored scenario run was not shuffled)")
    row = conn.execute("SELECT oof_path FROM runs WHERE scenario_id = ? AND target = ? AND stage = ? AND oof_path IS NOT NULL "
                       "ORDER BY created_at DESC LIMIT 1", (sc.baseline, sc.target, stage)).fetchone()
    if row is None:
        raise LabError(f"baseline scenario {sc.baseline!r} has no {stage} run on {sc.target}: run it first")
    return summarize(pd.read_parquet(row[0]), t["kind"], t["h"])


def already_run(conn: sqlite3.Connection, sc: Scenario, dataset_hash: str, stage: str) -> bool:
    return conn.execute("SELECT 1 FROM runs WHERE scenario_id = ? AND scenario_hash = ? AND dataset_hash = ? "
                        "AND stage = ?", (sc.id, sc.hash(), dataset_hash, stage)).fetchone() is not None


# ── board, combine ─────────────────────────────────────────────────────────────────────────────────────

def board(conn: sqlite3.Connection, target: str | None = None) -> pd.DataFrame:
    trials = dict(conn.execute("SELECT family, trials FROM family_trials").fetchall())
    rows = conn.execute("SELECT r.scenario_id, r.family, r.target, r.stage, r.metrics_json, r.baseline_json, r.created_at "
                        "FROM runs r JOIN (SELECT scenario_id, target, stage, MAX(created_at) m FROM runs "
                        "GROUP BY scenario_id, target, stage) x ON x.scenario_id = r.scenario_id "
                        "AND x.target = r.target AND x.stage = r.stage AND x.m = r.created_at "
                        "WHERE r.stage IN ('full', 'screen', 'combine', 'noise')"
                        + (" AND r.target = ?" if target else "") + " ORDER BY r.target, r.stage",
                        (target,) if target else ()).fetchall()
    recs = []
    for sid, fam, tgt, stage, mj, bj, created in rows:
        m, b = json.loads(mj), json.loads(bj)
        key = {"range": "interval_score", "rank": "rank_ic", "binary": "brier"}[TARGETS[tgt]["kind"]]
        vs = m.get("vs_baseline") or {}
        recs.append({"target": tgt, "scenario": sid, "family": fam, "stage": stage, key: m.get(key),
                     f"baseline_{key}": b.get(key), "diff": vs.get("diff"), "t": vs.get("t"),
                     "better": vs.get("better"), "coverage80": m.get("coverage80"), "width": m.get("median_width"),
                     "family_trials": trials.get(fam, 0), "run_at": created})
    return pd.DataFrame(recs)


def combine(conn: sqlite3.Connection, target: str, members: list[str], *, oof_dir: Path = OOF_DIR,
            dataset_hash: str | None = None) -> dict[str, Any]:
    t = TARGETS[target]
    frames, runs = [], []
    for sid in members:
        row = conn.execute("SELECT run_id, oof_path, dataset_hash FROM runs WHERE scenario_id = ? AND target = ? "
                           "AND stage = 'full' AND oof_path IS NOT NULL ORDER BY created_at DESC LIMIT 1",
                           (sid, target)).fetchone()
        if row is None:
            raise LabError(f"{sid} has no full run on {target}")
        runs.append(row[0])
        dataset_hash = dataset_hash or row[2]
        frames.append(pd.read_parquet(row[1]).set_index(["d", "ticker"]))
    cols = ["lo", "hi"] if t["kind"] == "range" else ["pred"]
    common = frames[0].index
    for f in frames[1:]:
        common = common.intersection(f.index)
    out = frames[0].loc[common, [c for c in ("ret", "y", "fold") if c in frames[0]]].copy()
    for c in cols:
        out[c] = np.mean([f.loc[common, c].to_numpy() for f in frames], axis=0)
    out = out.reset_index()
    m = summarize(out, t["kind"], t["h"])
    sid = "combine:" + "+".join(members)
    h = hashlib.sha256("|".join(sorted(runs)).encode()).hexdigest()
    run_id = record(conn, scenario_id=sid, family="combine", target=target, stage="combine", scenario_hash=h,
                    dataset_hash=dataset_hash or "", folds_n=int(out.fold.nunique()), metrics=m,
                    baseline={"members": runs},
                    oof=out, oof_dir=oof_dir)
    return {"run_id": run_id, "scenario": sid, "members": runs, "metrics": {k: v for k, v in m.items() if k != "per_date"}}


# ── CLI ────────────────────────────────────────────────────────────────────────────────────────────────

def _print(rec: dict[str, Any]) -> None:
    print(json.dumps(rec, default=lambda x: round(x, 6) if isinstance(x, float) else str(x)))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    n = sub.add_parser("new")
    n.add_argument("id")
    n.add_argument("--target", default="rank_5s", choices=sorted(TARGETS))
    n.add_argument("--family", default="misc")
    r = sub.add_parser("run")
    r.add_argument("ids", nargs="*")
    g = r.add_mutually_exclusive_group()
    g.add_argument("--screen", action="store_true")
    g.add_argument("--full", action="store_true")
    r.add_argument("--changed", action="store_true", help="skip scenarios already run with this hash and dataset")
    r.add_argument("--holdout", action="store_true", help="test on the locked holdout (logged as a trial)")
    r.add_argument("--period", help="stock panel: the locked period for a confirmatory test (YYYY-MM; one test each)")
    b = sub.add_parser("board")
    b.add_argument("--target", choices=sorted(TARGETS))
    c = sub.add_parser("combine")
    c.add_argument("--target", required=True, choices=sorted(TARGETS))
    c.add_argument("--members", required=True)
    z = sub.add_parser("noise")
    z.add_argument("id")
    for sp in (r, z):
        sp.add_argument("--dataset", default=DATASET, help=f"dataset name under datasets/ (default {DATASET})")
    a = ap.parse_args()
    if a.cmd == "new":
        print(new_scenario(a.id, target=a.target, family=a.family))
        return 0
    conn = _ledger()
    if a.cmd == "board":
        df = board(conn, a.target)
        print(df.drop(columns=["run_at"]).to_string(index=False) if len(df) else "no runs yet")
        print("trials per family:", dict(conn.execute("SELECT family, trials FROM family_trials").fetchall()))
        return 0
    if a.cmd == "combine":
        _print(combine(conn, a.target, [m.strip() for m in a.members.split(",") if m.strip()]))
        return 0
    data = Data.load(a.dataset, conn=conn)
    if a.cmd == "noise":
        _print(run_scenario(load_scenario(a.id), data, stage="noise", conn=conn, shuffle_labels=True))
        return 0
    stage = "holdout" if a.holdout else ("screen" if a.screen else "full")
    scs = [load_scenario(i) for i in a.ids] if a.ids else all_scenarios()
    for sc in scs:
        if a.changed and already_run(conn, sc, data.dataset_hash, stage):
            print(f"skip {sc.id}: unchanged")
            continue
        _print(run_scenario(sc, data, stage=stage, conn=conn, allow_holdout=a.holdout, period=a.period))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
