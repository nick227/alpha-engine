"""Discovery audit on the survivorship-free panel (pre-registered: config/discovery_hypotheses.yaml).

Replays production discovery point in time over the local Polygon warehouse and asks four questions:
Q1 do candidates (and scores) predict demeaned returns; Q2 do they add anything beyond their inputs,
or to the validated price range; Q3 are the seven strategies independent; Q4 what does the broad tier add.

Candidates come from the production code (app.discovery.autonomous.score_all on ExtendedFeatureRow);
only the feature arithmetic is vectorized here, and `check` measures it against the production
build_feature_snapshot on sampled dates.

    python -m app.research.discovery_audit build [--vix vix.csv]   # discovery_panel.pkl
    python -m app.research.discovery_audit check [--samples 8]     # vectorized vs production features
    python -m app.research.discovery_audit run                     # discovery_results.json

--vix: CSV with columns d, vix, vix3m (e.g. exported from production price_bars ^VIX / ^VIX3M).
Without it the fear regime is unknown, sniper_coil cannot fire and is reported untestable.
"""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
import tempfile
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import yaml

from app.research.evaluation import block_bootstrap_ci, holm, per_date, rank_ic, thin
from app.research.pit_data import WAREHOUSE
from app.research.pit_identity import read_bars

ROOT = Path(__file__).resolve().parents[2]
REGISTRY = ROOT / "config" / "discovery_hypotheses.yaml"
PANEL = WAREHOUSE.parent / "discovery_panel.pkl"
RESULTS = WAREHOUSE.parent / "discovery_results.json"

LABEL_HORIZONS = (1, 5, 20)
RANGE_HORIZONS = (5, 21)
MAX_MOVE = 0.40            # forward_evaluation / price_range discontinuity rule
WARMUP = 260               # sessions before the first feature date (252-session windows + slack)
BROAD = {"min_close": 10.0, "min_dollar_volume": 5_000_000.0, "max_symbols": 3000}  # config/market_data.yaml
MIN_CALIBRATION = 2000


# ── data ──────────────────────────────────────────────────────────────────────

def _panels(warehouse: Path) -> dict[str, pd.DataFrame]:
    conn = sqlite3.connect(f"file:{warehouse}?mode=ro", uri=True)
    try:
        cs = {r[0] for r in conn.execute("SELECT DISTINCT ticker FROM pit_tickers WHERE type = 'CS'")}
        bars = read_bars(conn, ["h", "l", "c", "v"])  # reused symbols split by company
    finally:
        conn.close()
    bars = bars[bars.ticker.isin(cs | {"SPY"})]
    return {k: bars.pivot(index="d", columns="ticker", values=k).sort_index() for k in ("h", "l", "c", "v")}


def _active() -> set[str]:
    """Static active universe (target stocks ∪ consumer 150). Admitted candidates are excluded: the
    autonomous lifecycle never admits any. Today's list, so it carries hindsight selection — Q4 says so."""
    from app.core.active_universe import get_consumer_universe_tickers
    from app.core.target_stocks import get_target_stocks

    return set(get_target_stocks()) | set(get_consumer_universe_tickers())


def _vix(path: Path | None) -> pd.DataFrame | None:
    if path is None:
        return None
    df = pd.read_csv(path, dtype={"d": str})
    return df.set_index("d")[["vix", "vix3m"]]


# ── features (production definitions, app.discovery.feature_snapshot + autonomous._trend_features) ──

LOOKBACK_DAYS = 420        # build_feature_snapshot(lookback_days=420) and autonomous._bars: calendar days
FULL_ROWS = 253            # rows the longest feature needs (return_252d); with >= this many rows inside the
                           # window, "last N stored rows" and "rows within 420 days" give identical features


def _window_start(dates: np.ndarray) -> np.ndarray:
    """Per row: index of the first row production loads, i.e. the first row dated >= decision_date - 420 days,
    where decision_date is the weekday after the row's session (autonomous.decision_date)."""
    d = dates.astype("datetime64[D]")
    nxt = np.busday_offset(d, 1, roll="forward")             # next weekday after the session
    return np.searchsorted(d, nxt - np.timedelta64(LOOKBACK_DAYS, "D"), side="left")


def _scalar_features(c: np.ndarray, v: np.ndarray, h: np.ndarray, lo: np.ndarray) -> dict[str, float]:
    """Production formulas (build_feature_snapshot + autonomous._trend_features) on exactly the rows it loads."""
    nan = float("nan")
    n = len(c)
    close, vol = c[-1], v[-1]
    dvs = c * v
    out: dict[str, float] = {"close": close, "volume": vol, "dollar_volume": close * vol}
    for k in (1, 5, 20, 63, 252):
        out[f"return_{k}d"] = close / c[-(k + 1)] - 1.0 if n > k else nan
    r1 = pd.Series(c).pct_change().to_numpy()
    r20 = r1[-20:] if n >= 20 else r1
    out["volatility_20d"] = float(np.nanstd(r20, ddof=1)) if r20.size >= 2 else nan
    w = c[-252:] if n >= 252 else c
    out["max_drawdown_252d"] = float(-min(np.min(w / np.maximum.accumulate(w) - 1.0), 0.0)) if w.size >= 2 else nan
    out["price_percentile_252d"] = float(np.mean(w <= (c[-2] if n >= 2 else close)))
    dv20 = dvs[-20:] if n >= 20 else dvs
    out["avg_dollar_volume_20d"] = float(np.nanmean(dv20))
    for name, a, last in (("volume_zscore_20d", v, vol), ("dollar_volume_zscore_20d", dvs, close * vol)):
        a20 = a[-20:] if n >= 20 else a
        sd = float(np.nanstd(a20, ddof=1)) if a20.size >= 2 else nan
        out[name] = (last - float(np.nanmean(a20))) / sd if np.isfinite(sd) and sd > 0 else nan
    out["ma50"] = float(c[-50:].mean()) if n >= 50 else nan
    out["ma200"] = float(c[-200:].mean()) if n >= 200 else nan
    if n >= 15:
        tr = np.maximum(h[1:] - lo[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(lo[1:] - c[:-1])))
        out["atr"] = float(tr[-14:].mean())
    else:
        out["atr"] = nan
    return out


def _row_features(c: np.ndarray, v: np.ndarray, h: np.ndarray, lo: np.ndarray,
                  dates: np.ndarray | None = None) -> dict[str, np.ndarray]:
    """One stock's own stored rows, oldest first; row j uses rows <= j only (production row semantics).
    With `dates`, row j also uses only rows inside production's 420-calendar-day window: vectorized where
    that window holds >= FULL_ROWS rows (identical results), production's formulas row by row elsewhere."""
    n = len(c)
    s = lambda a: pd.Series(a)
    r = s(c).pct_change().to_numpy()
    dv = c * v
    out: dict[str, np.ndarray] = {"close": c, "volume": v, "dollar_volume": dv,
                                  "avg_dollar_volume_20d": s(dv).rolling(20, min_periods=1).mean().to_numpy()}
    for k in (1, 5, 20, 63, 252):
        x = np.full(n, np.nan)
        x[k:] = c[k:] / c[:-k] - 1.0
        out[f"return_{k}d"] = x
    out["volatility_20d"] = s(r).rolling(20, min_periods=2).std().to_numpy()
    for name, a in (("volume_zscore_20d", v), ("dollar_volume_zscore_20d", dv)):
        m, sd = s(a).rolling(20, min_periods=2).mean().to_numpy(), s(a).rolling(20, min_periods=2).std().to_numpy()
        with np.errstate(invalid="ignore", divide="ignore"):
            out[name] = np.where(sd > 0, (a - m) / sd, np.nan)
    out["ma50"] = s(c).rolling(50).mean().to_numpy()
    out["ma200"] = s(c).rolling(200).mean().to_numpy()
    tr = np.full(n, np.nan)
    tr[1:] = np.maximum(h[1:] - lo[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(lo[1:] - c[:-1])))
    atr = s(tr).rolling(14, min_periods=14).mean().to_numpy()
    out["atr"] = np.where(np.arange(n) >= 14, atr, np.nan)
    pct, mdd = np.full(n, np.nan), np.full(n, np.nan)
    for j in range(1, n):
        w = c[max(0, j - 251):j + 1]
        pct[j] = float(np.mean(w <= c[j - 1]))
        pk = np.maximum.accumulate(w)
        mdd[j] = float(-min(np.min(w / pk - 1.0), 0.0))
    out["price_percentile_252d"], out["max_drawdown_252d"] = pct, mdd
    rr = np.where(np.abs(r) > MAX_MOVE, np.nan, r)
    s63 = s(rr).rolling(63, min_periods=40).std().to_numpy()
    s252 = s(rr).rolling(252, min_periods=120).std().to_numpy()
    out["sigma_v2"] = np.sqrt(0.5 * s63 ** 2 + 0.5 * np.where(np.isfinite(s252), s252, s63) ** 2)
    if dates is not None:   # sigma_v2 is price_range's own session-based estimate: left as is
        out = {k: np.array(a, dtype=float, copy=True) for k, a in out.items()}
        k0 = _window_start(dates)
        j_all = np.arange(n)
        for j in j_all[(k0 > 0) & (j_all - k0 + 1 < FULL_ROWS)]:
            sl = slice(k0[j], j + 1)
            for k, val in _scalar_features(c[sl], v[sl], h[sl], lo[sl]).items():
                out[k][j] = val
    return out


def _features(P: dict[str, pd.DataFrame], tickers: set[str] | None = None) -> dict[str, pd.DataFrame]:
    """Wide (date x ticker) frames of production discovery features, computed per stock on its own rows."""
    c = P["c"]
    cols = [t for t in c.columns if tickers is None or t in tickers]
    acc: dict[str, dict[str, pd.Series]] = {}
    for t in cols:
        ok = c[t].notna().to_numpy()
        if ok.sum() < 2:
            continue
        idx = c.index[ok]
        f = _row_features(*(P[k][t].to_numpy(dtype=float)[ok] for k in ("c", "v", "h", "l")),
                          dates=np.array(idx, dtype="datetime64[D]"))
        for k, a in f.items():
            acc.setdefault(k, {})[t] = pd.Series(a, index=idx)
    return {k: pd.DataFrame(d).reindex(index=c.index, columns=cols) for k, d in acc.items()}


def _ever_eligible(P: dict[str, pd.DataFrame], active: set[str]) -> set[str]:
    dv = P["c"] * P["v"]
    mc = P["c"].rolling(20, min_periods=1).median()
    md = dv.rolling(20, min_periods=1).median()
    ok = ((mc >= BROAD["min_close"]) & (md >= BROAD["min_dollar_volume"])).iloc[WARMUP:].any()
    return (set(ok[ok].index) | (active & set(P["c"].columns))) - {"SPY"}


def _broad(c: pd.DataFrame, dv: pd.DataFrame, i: int) -> set[str]:
    """liquid_db_tickers at row i: median of the last 20 stored sessions, close and dollar volume."""
    mc = c.iloc[max(0, i - 19):i + 1].median()
    md = dv.iloc[max(0, i - 19):i + 1].median()
    ok = (mc >= BROAD["min_close"]) & (md >= BROAD["min_dollar_volume"])
    return set(md[ok].sort_values(ascending=False).index[:BROAD["max_symbols"]])


# ── build ─────────────────────────────────────────────────────────────────────

def build(warehouse: Path = WAREHOUSE, vix_path: Path | None = None) -> pd.DataFrame:
    from app.discovery.autonomous import ExtendedFeatureRow, score_all
    from app.discovery.strategies.registry import STRATEGIES
    from app.discovery.scoring import bucket_price

    P = _panels(warehouse)
    active = _active()
    F = _features(P, _ever_eligible(P, active))
    c = P["c"]
    dv = c * P["v"]
    dates = list(c.index)
    vix = _vix(vix_path)
    fields = [k for k in ExtendedFeatureRow.__dataclass_fields__ if k not in ("symbol", "as_of_date")]
    rows: list[dict[str, Any]] = []
    for i in range(WARMUP, len(dates) - 1):
        T = dates[i]
        current = set(c.columns[np.isfinite(c.iloc[i].to_numpy(dtype=float))]) - {"SPY"}
        universe = (_broad(c, dv, i) | active) & current
        if not universe:
            continue
        syms = sorted(universe)
        frame = {k: F[k].iloc[i].reindex(syms) for k in F}
        syms = [t for t in syms if np.isfinite(frame["close"][t])]
        feats: dict[str, ExtendedFeatureRow] = {}
        for s in syms:
            vals = {k: (None if not np.isfinite(frame[k][s]) else float(frame[k][s]))
                    for k in fields if k in frame}
            feats[s] = ExtendedFeatureRow(
                symbol=s, as_of_date=T, **{k: vals.get(k) for k in fields if k in vals},
                revenue_ttm=None, revenue_growth=None, shares_outstanding=None, shares_growth=None,
                sector=None, industry=None, sector_return_63d=None, peer_relative_return_63d=None,
                price_bucket=bucket_price(vals.get("close")))
        fear = None
        if vix is not None and T in vix.index:
            fear = bool(vix.loc[T, "vix"] > vix.loc[T, "vix3m"])
        picks = score_all(feats, {"fear_regime": bool(fear)})
        cand = {(st, cnd.symbol): cnd for st, lst in picks.items() for cnd in lst}
        # raw (pre-rank) score for every name that passes a strategy's own gates, for score IC
        raw: dict[tuple[str, str], float] = {}
        for st, fn in STRATEGIES.items():
            ctx = {"fear_regime": bool(fear)} if st == "sniper_coil" else {}
            for s, fr in feats.items():
                sc, _, _ = fn(fr, config=None, context=ctx)
                if sc is not None:
                    raw[(st, s)] = float(sc)
        for s, fr in feats.items():
            base = {"d": T, "ticker": s, "in_active": s in active, "fear_regime": fear,
                    **{k: getattr(fr, k) for k in ("close", "dollar_volume", "return_5d", "return_63d",
                                                   "volatility_20d", "volume_zscore_20d", "price_percentile_252d",
                                                   "ma50", "ma200", "atr")},
                    "sigma_v2": None if not np.isfinite(frame["sigma_v2"][s]) else float(frame["sigma_v2"][s])}
            for st in STRATEGIES:
                cnd = cand.get((st, s))
                base[f"raw__{st}"] = raw.get((st, s))
                base[f"cand__{st}"] = cnd is not None
                base[f"sign__{st}"] = (-1 if cnd is not None and cnd.metadata.get("trend_direction") == "bear" else 1)
            rows.append(base)
    df = pd.DataFrame(rows)
    df["atr_ratio"] = df["atr"] / df["close"]
    df["price_vs_ma50"] = (df["close"] - df["ma50"]) / df["ma50"]
    # labels: entry = close of row i+1 (first session after T), exit row i+1+h; demeaned per date
    r = c.pct_change(fill_method=None)
    idx = {d: k for k, d in enumerate(dates)}
    cv = c.to_numpy(dtype=float)
    bad = (r.abs() > MAX_MOVE).to_numpy()
    col = {t: j for j, t in enumerate(c.columns)}
    di = df["d"].map(idx).to_numpy()
    tj = df["ticker"].map(col).to_numpy()
    for hz in LABEL_HORIZONS:
        e, x = di + 1, di + 1 + hz
        okx = x < len(dates)
        y = np.full(len(df), np.nan)
        y[okx] = cv[x[okx], tj[okx]] / cv[e[okx], tj[okx]] - 1.0
        for k in range(hz):
            y[okx] = np.where(bad[np.minimum(e[okx] + 1 + k, len(dates) - 1), tj[okx]], np.nan, y[okx])
        df[f"y{hz}"] = y
        df[f"y{hz}_dm"] = df[f"y{hz}"] - df.groupby("d")[f"y{hz}"].transform("mean")
    for hz in RANGE_HORIZONS:   # range reference = close at T (price_range), not the entry close
        x = di + hz
        okx = x < len(dates)
        z = np.full(len(df), np.nan)
        z[okx] = (cv[x[okx], tj[okx]] / cv[di[okx], tj[okx]] - 1.0) / (df["sigma_v2"].to_numpy(dtype=float)[okx] * math.sqrt(hz))
        for k in range(hz):
            z[okx] = np.where(bad[np.minimum(di[okx] + 1 + k, len(dates) - 1), tj[okx]], np.nan, z[okx])
        df[f"z{hz}"] = z
    df.attrs["vix"] = vix is not None
    df.to_pickle(PANEL)
    return df


# ── fidelity check against the production feature builder ────────────────────

def check(warehouse: Path = WAREHOUSE, samples: int = 8, names: int = 40, seed: int = 0) -> dict[str, Any]:
    from app.discovery.autonomous import _trend_features
    from app.discovery.feature_snapshot import build_feature_snapshot

    P = _panels(warehouse)
    c = P["c"]
    dates = list(c.index)
    rng = np.random.default_rng(seed)
    diffs: dict[str, list[float]] = {}
    keys = ["close", "dollar_volume", "avg_dollar_volume_20d", "return_1d", "return_5d", "return_20d", "return_63d",
            "return_252d", "volatility_20d", "max_drawdown_252d", "price_percentile_252d", "volume_zscore_20d",
            "dollar_volume_zscore_20d"]
    for i in rng.choice(np.arange(WARMUP, len(dates) - 1), size=min(samples, len(dates) - WARMUP - 1), replace=False):
        T = dates[i]
        cur = c.columns[np.isfinite(c.iloc[i].to_numpy(dtype=float))]
        syms = list(rng.choice(sorted(set(cur) - {"SPY"}), size=min(names, len(cur) - 1), replace=False))
        F = _features(P, set(syms))
        as_of = date.fromisoformat(T) + timedelta(days=1)
        while as_of.weekday() >= 5:
            as_of += timedelta(days=1)
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "x.db"
            conn = sqlite3.connect(db)
            conn.execute("CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, "
                         "high REAL, low REAL, close REAL, volume REAL)")
            conn.execute("CREATE TABLE fundamentals_snapshot (tenant_id TEXT, ticker TEXT, as_of_date TEXT)")
            lo = max(0, i - 300)
            for s in syms:
                for d in dates[lo:i + 1]:
                    cl = P["c"].at[d, s]
                    if np.isfinite(cl):
                        conn.execute("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, ?, ?, ?, ?)",
                                     (s, f"{d}T00:00:00+00:00", float(P["h"].at[d, s]), float(P["l"].at[d, s]),
                                      float(cl), float(P["v"].at[d, s])))
            conn.commit()
            prod = build_feature_snapshot(db_path=db, as_of=as_of.isoformat(), symbols=syms)
            bars = {s: [(str(t)[:10], h, l, cl) for t, h, l, cl in conn.execute(
                "SELECT timestamp, high, low, close FROM price_bars WHERE ticker = ? ORDER BY timestamp", (s,))]
                for s in syms}
            conn.close()
        for s, fr in prod.items():
            pv = asdict(fr)
            ma50, ma200, atr = _trend_features(bars[s])
            pv.update(ma50=ma50, ma200=ma200, atr=atr)
            for k in keys + ["ma50", "ma200", "atr"]:
                a, b = pv.get(k), F[k].at[T, s]
                if a is None and not np.isfinite(b):
                    continue
                if a is None or not np.isfinite(b):
                    diffs.setdefault(k, []).append(float("inf"))
                    continue
                diffs.setdefault(k, []).append(abs(a - b) / max(1e-9, abs(a)))
    return {k: {"n": len(v), "max_rel": float(np.max(v)), "p99_rel": float(np.percentile(v, 99)),
                "mismatched_share": float(np.mean(np.array(v) > 1e-6))} for k, v in sorted(diffs.items())}


# ── tests ─────────────────────────────────────────────────────────────────────

def _halves(s: pd.Series) -> list[float | None]:
    if len(s) < 4:
        return [None, None]
    mid = len(s) // 2
    return [float(s.iloc[:mid].mean()), float(s.iloc[mid:].mean())]


def _t_p(t: float, n: int) -> float:
    """Two-sided Student-t p (df = n - 1): with 15-50 independent dates the normal approximation is too liberal."""
    from scipy import stats

    return float(2 * stats.t.sf(abs(t), max(1, n - 1))) if np.isfinite(t) and n > 1 else float("nan")


def _plain_t(x: pd.Series) -> tuple[float, float, int]:
    """(mean, t, n) with the ordinary standard error. The thinned series has non-overlapping windows, so no
    autocorrelation correction is needed, and Newey-West with ~30 observations understates the standard
    error (synthetic-null calibration: P(|t| > 3) 1.3-2.0% with NW vs 0.3-0.7% plain; Student-t says 0.6%)."""
    x = np.asarray(x, dtype=float)
    x = x[np.isfinite(x)]
    n = len(x)
    if n < 3 or x.std(ddof=1) == 0:
        return (float(x.mean()) if n else float("nan")), float("nan"), n
    return float(x.mean()), float(x.mean() / (x.std(ddof=1) / math.sqrt(n))), n


def _series_test(s: pd.Series, h: int) -> dict[str, Any]:
    st = thin(s.sort_index(), h)
    m, t, n = _plain_t(st)
    return {"mean": m, "t_nw": t, "n_nonoverlapping": n, "ci95_block": block_bootstrap_ci(st), "p": _t_p(t, n),
            "halves": _halves(st)}


def q1_selection(df: pd.DataFrame, st: str, h: int, mask: pd.Series | None = None) -> dict[str, Any]:
    sel = df[df[f"cand__{st}"] & df[f"y{h}_dm"].notna()]
    if mask is not None:
        sel = sel[mask.reindex(sel.index).fillna(False)]
    per = (sel[f"y{h}_dm"] * sel[f"sign__{st}"]).groupby(sel["d"]).mean()
    out = _series_test(per, h)
    out.update(candidates=int(len(sel)), dates_with_candidates=int(per.size))
    return out


def q1_score_ic(df: pd.DataFrame, st: str, h: int) -> dict[str, Any]:
    fr = df[df[f"raw__{st}"].notna()]
    fr = pd.DataFrame({"d": fr.d, "ticker": fr.ticker, "score": fr[f"raw__{st}"], "ret": fr[f"y{h}_dm"]}).dropna()
    series = per_date(fr, rank_ic) if len(fr) else pd.Series(dtype=float)
    out = _series_test(series, h)
    out["names_per_date"] = float(fr.groupby("d").size().mean()) if len(fr) else None
    return out


def q2_incremental(df: pd.DataFrame, st: str, h: int, inputs: list[str]) -> dict[str, Any]:
    slopes = {}
    for d, g in df[df[f"y{h}_dm"].notna()].groupby("d"):
        dummy = g[f"cand__{st}"].astype(float) * g[f"sign__{st}"]
        if dummy.abs().sum() < 1 or len(g) < 50:
            continue
        X = np.column_stack([np.ones(len(g)), dummy.to_numpy()] +
                            [g[k].rank(pct=True).fillna(0.5).to_numpy() - 0.5 for k in inputs])
        beta, *_ = np.linalg.lstsq(X, g[f"y{h}_dm"].to_numpy(), rcond=None)
        slopes[d] = beta[1]
    out = _series_test(pd.Series(slopes), h)
    return out


def q2_range(df: pd.DataFrame, st: str, h: int, inputs: list[str]) -> dict[str, Any]:
    """Does candidacy change price_range/v2 coverage beyond what the strategy's own inputs and the stock's
    sigma already explain? Per date: inside-80%-range (0/1) regressed on the candidate dummy plus within-date
    ranks of the inputs and of sigma_v2; the dummy's slope is the statistic. Pooled range quantiles are
    walk-forward (only outcomes realized by T). Without the controls, any selection on recent extreme moves
    shows over-coverage, because such moves inflate the volatility estimate (synthetic-null finding)."""
    d_sorted = sorted(df.d.unique())
    pos = {d: k for k, d in enumerate(d_sorted)}
    zcol = f"z{h}"
    hist = df[["d", zcol]].dropna()
    hist_pos = hist.d.map(pos).to_numpy()
    zvals = hist[zcol].to_numpy()
    slopes, cand_cov, rest_cov = {}, [], []
    for d, g in df[df[zcol].notna()].groupby("d"):
        realized = zvals[hist_pos + h <= pos[d]]   # outcome windows closed by T
        if len(realized) < MIN_CALIBRATION:
            continue
        lo, hi = np.quantile(realized, 0.10), np.quantile(realized, 0.90)
        inside = ((g[zcol] >= lo) & (g[zcol] <= hi)).astype(float).to_numpy()
        cm = g[f"cand__{st}"].to_numpy()
        if cm.sum() == 0 or (~cm).sum() == 0 or len(g) < 50:
            continue
        X = np.column_stack([np.ones(len(g)), cm.astype(float)] +
                            [g[k].rank(pct=True).fillna(0.5).to_numpy() - 0.5 for k in [*inputs, "sigma_v2"]])
        beta, *_ = np.linalg.lstsq(X, inside, rcond=None)
        slopes[d] = beta[1]
        cand_cov.append(float(inside[cm].mean()))
        rest_cov.append(float(inside[~cm].mean()))
    out = _series_test(pd.Series(slopes), h)
    out.update(candidate_coverage=float(np.mean(cand_cov)) if cand_cov else None,
               other_coverage=float(np.mean(rest_cov)) if rest_cov else None)
    return out


def q3_overlap(df: pd.DataFrame, strategies: list[str]) -> dict[str, Any]:
    out = {}
    for a_i, a in enumerate(strategies):
        for b in strategies[a_i + 1:]:
            jac = []
            for _, g in df.groupby("d"):
                A, B = set(g.ticker[g[f"cand__{a}"]]), set(g.ticker[g[f"cand__{b}"]])
                if A and B:
                    jac.append(len(A & B) / len(A | B))
            both = df[[f"raw__{a}", f"raw__{b}"]].dropna()
            rho = float(both.rank().corr().iloc[0, 1]) if len(both) > 30 else None
            out[f"{a}|{b}"] = {"jaccard_mean": float(np.mean(jac)) if jac else None, "dates_both": len(jac),
                               "score_spearman": rho}
    return out


# ── corrected scoring of production forward evidence (read-only, research side) ──

def rescore(db: Path) -> dict[str, Any]:
    """Re-score autonomous discovery outcomes in a copy of production alpha.db.

    Production (forward_evaluation.compute_performance) scores a discovery candidate's hit as ret > 0
    and its baseline as "always up" (ret > 0) over the same windows: identical by construction, so no
    discovery strategy can ever validate. It also scores bear volatility_breakout candidates as longs.
    Corrected here: return signed by the candidate's direction, minus the mean return of that day's
    eligible universe over the same entry/exit sessions. The eligible universe is read from the
    feature_snapshot rows autonomous discovery writes for the feature session (its only record).
    Inference is per date (dates are the independent unit), Newey-West over non-overlapping dates.
    """
    from app.discovery.autonomous import SOURCE

    conn = sqlite3.connect(f"file:{Path(db).resolve()}?mode=ro", uri=True)
    try:
        c = pd.read_sql(
            "SELECT c.as_of_date, c.symbol, c.strategy_type, json_extract(c.metadata_json, '$.feature_session') AS fs, "
            "json_extract(c.metadata_json, '$.trend_direction') AS dir, o.horizon_days AS h, o.entry_date, o.exit_date, "
            "o.return_pct FROM discovery_candidates c JOIN discovery_candidate_outcomes o ON o.tenant_id = c.tenant_id "
            "AND o.as_of_date = c.as_of_date AND o.symbol = c.symbol AND o.strategy_type = c.strategy_type "
            "WHERE json_extract(c.metadata_json, '$.source') = ? AND o.exit_close IS NOT NULL", conn, params=(SOURCE,))
        if c.empty:
            return {"candidates_scored": 0, "note": "no completed autonomous discovery outcomes yet"}
        uni = pd.read_sql("SELECT DISTINCT symbol, as_of_date AS fs FROM feature_snapshot WHERE as_of_date IN (%s)"
                          % ",".join("?" * c.fs.nunique()), conn, params=list(c.fs.unique()))
        lo, hi = c.entry_date.min(), c.exit_date.max()
        bars = pd.read_sql("SELECT ticker, substr(timestamp, 1, 10) AS d, close FROM price_bars WHERE tenant_id = 'default' "
                           "AND timeframe = '1d' AND substr(timestamp, 1, 10) BETWEEN ? AND ? AND close > 0", conn,
                           params=(lo, hi))
    finally:
        conn.close()
    px = bars.drop_duplicates(["ticker", "d"], keep="last").pivot(index="d", columns="ticker", values="close")
    members = uni.groupby("fs").symbol.apply(lambda x: [t for t in x if t in px.columns]).to_dict()
    bench: dict[tuple, float] = {}
    for (fs, e, x), _ in c.groupby(["fs", "entry_date", "exit_date"]):
        if e in px.index and x in px.index and members.get(fs):
            r = px.loc[x, members[fs]] / px.loc[e, members[fs]] - 1.0
            bench[(fs, e, x)] = float(r[r.abs() <= MAX_MOVE * 3].mean())  # crude guard on bad windows
    c["universe_ret"] = [bench.get(k) for k in zip(c.fs, c.entry_date, c.exit_date)]
    c["sign"] = np.where(c.dir == "bear", -1, 1)
    c["signed_dm"] = c.sign * (c.return_pct - c.universe_ret)
    out: dict[str, Any] = {"candidates_scored": int(c.universe_ret.notna().sum()), "strategies": {}}
    for (st, h), g in c.groupby(["strategy_type", "h"]):
        prod_hit = float((g.return_pct > 0).mean())
        per = g.dropna(subset=["signed_dm"]).groupby("fs").signed_dm.mean()
        test = _series_test(per, int(h))
        out["strategies"][f"{st}@{h}"] = {
            "n": int(len(g)), "dates": int(per.size), "bear_rows": int((g.sign < 0).sum()),
            "production_hit_rate": prod_hit, "production_baseline": prod_hit,  # identical by construction
            "corrected_mean_demeaned_signed": test["mean"], "t_nw": test["t_nw"],
            "n_nonoverlapping": test["n_nonoverlapping"], "ci95_block": test["ci95_block"],
            "mde": 2.80 * abs(test["mean"] / test["t_nw"]) if test["t_nw"] and np.isfinite(test["t_nw"]) else None}
    return out


PRIMARY = {"Q1_selection": (5, 20), "Q1_score_ic": (5, 20), "Q2_incremental": (5, 20), "Q2_range": (5, 21)}


def feature_overlap(inputs: dict[str, list[str]]) -> dict[str, float]:
    """Jaccard of the raw inputs each strategy's score is built from (registry, from the code)."""
    names = list(inputs)
    return {f"{a}|{b}": len(set(inputs[a]) & set(inputs[b])) / len(set(inputs[a]) | set(inputs[b]))
            for i, a in enumerate(names) for b in names[i + 1:]}


def _best_q1_t(st: str, res: dict) -> float:
    ts = [res[q][f"{st}@{h}"].get("t_nw") for q in ("Q1_selection", "Q1_score_ic") for h in (5, 20)]
    ts = [t for t in ts if t is not None and np.isfinite(t)]
    return max(ts) if ts else float("-inf")


def decide(st: str, res: dict, redundant: list[str]) -> dict[str, Any]:
    """Applies config/discovery_hypotheses.yaml decision_table; returns decision + the tests that drove it."""
    cell = {q: {h: res[q][f"{st}@{h}"] for h in hs} for q, hs in PRIMARY.items()}
    flat = [v for q in cell.values() for v in q.values()]
    has = lambda q, verdict: any(v["verdict"] == verdict for v in cell[q].values())
    partners = [x for p in redundant if st in p.split("|") for x in p.split("|") if x != st]
    stronger = [p for p in partners if _best_q1_t(p, res) > _best_q1_t(st, res)]
    if any(v["verdict"] == "significant_harmful" for v in flat):
        d, why = "retire", "significant harmful result"
    elif has("Q2_range", "supported") or ((has("Q1_selection", "supported") or has("Q1_score_ic", "supported"))
                                         and has("Q2_incremental", "supported")):
        d, why = "incorporate_into_forecasting", "Q2 supported"
    elif has("Q1_selection", "supported") or has("Q1_score_ic", "supported"):
        d, why = "retain", "Q1 supported, no incremental value"
    elif stronger:
        d, why = "consolidate", f"redundant with {', '.join(stronger)}"
    elif all(v["powered"] for v in flat):
        d, why = "retire", "every primary test powered, none supported"
    else:
        unpowered = [f"{q}@{h}" for q, hs in cell.items() for h, v in hs.items() if not v["powered"]]
        d, why = "insufficient_evidence", f"not powered: {', '.join(unpowered)}"
    return {"decision": d, "reason": why, "redundant_with": partners}


def table(out: dict[str, Any]) -> str:
    """Markdown decision table with the quantitative justification for each strategy."""
    res = out["results"]
    f = lambda v: "—" if v is None or not np.isfinite(v) else f"{v:+.4f}"
    lines = ["| Method | Decision | Q1 selection @5 / @20 (mean, t, MDE) | Score IC @5 | Incremental @5 | "
             "Range coverage diff @5 | Candidates (share in active) | Why |", "|---|---|---|---|---|---|---|---|"]
    for st, dec in out["decisions"].items():
        s5, s20 = res["Q1_selection"][f"{st}@5"], res["Q1_selection"][f"{st}@20"]
        ic, inc, rg = res["Q1_score_ic"][f"{st}@5"], res["Q2_incremental"][f"{st}@5"], res["Q2_range"][f"{st}@5"]
        u = out["universe"][st]
        cell = lambda v: f"{f(v.get('mean'))}, t {v.get('t_nw') or float('nan'):+.1f}, MDE {f(v.get('mde'))}"
        lines.append(f"| {st} | **{dec['decision']}** | {cell(s5)} / {cell(s20)} | {f(ic.get('mean'))} "
                     f"(t {ic.get('t_nw') or float('nan'):+.1f}) | {f(inc.get('mean'))} (t {inc.get('t_nw') or float('nan'):+.1f}) | "
                     f"{f(rg.get('mean'))} | {u['candidates']} ({(u['share_in_active'] or 0):.0%}) | {dec['reason']} |")
    return "\n".join(lines)


def run() -> dict[str, Any]:
    reg = yaml.safe_load(REGISTRY.read_text())
    df = pd.read_pickle(PANEL)
    strategies, alpha, Q = reg["strategies"], reg["alpha"], reg["questions"]
    res: dict[str, dict[str, Any]] = {q: {} for q in ("Q1_selection", "Q1_score_ic", "Q2_incremental", "Q2_range")}
    for st in strategies:
        for h in Q["Q1_selection"]["horizons"]:
            res["Q1_selection"][f"{st}@{h}"] = q1_selection(df, st, h)
            res["Q1_score_ic"][f"{st}@{h}"] = q1_score_ic(df, st, h)
            res["Q2_incremental"][f"{st}@{h}"] = q2_incremental(df, st, h, Q["Q2_incremental"]["inputs"][st])
        for h in Q["Q2_range"]["horizons"]:
            res["Q2_range"][f"{st}@{h}"] = q2_range(df, st, h, Q["Q2_incremental"]["inputs"][st])
    min_dates = Q["Q1_selection"]["min_nonoverlapping_dates"]
    # one Holm family over every testable primary test: each decision combines several questions
    pv = {f"{q}/{k}": v["p"] for q, tests in res.items() for k, v in tests.items()
          if v.get("p") is not None and np.isfinite(v["p"]) and (v.get("n_nonoverlapping") or 0) >= min_dates}
    adj = holm(pv)
    for q, tests in res.items():
        for k, v in tests.items():
            n = v.get("n_nonoverlapping") or 0
            v["p_holm"] = adj.get(f"{q}/{k}")
            if n < min_dates:
                v["verdict"] = "untestable"
                continue
            lo, hi = v.get("ci95_block") or (None, None)
            halves = v.get("halves")
            same_sign = bool(halves) and None not in halves and np.sign(halves[0]) == np.sign(halves[1])
            material = q != "Q2_range" or abs(v.get("mean") or 0) >= Q["Q2_range"]["material_difference"]
            # Q1/Q2_incremental are signed so that "useful" is positive; Q2_range is useful either way
            useful = q == "Q2_range" or (lo is not None and lo > 0)
            sig = v["p_holm"] is not None and v["p_holm"] < alpha and lo is not None and (lo > 0 or hi < 0)
            v["verdict"] = ("supported" if sig and same_sign and material and useful else
                            "significant_harmful" if sig and same_sign and not useful else "not_supported")
    overlap = q3_overlap(df, strategies)
    universe = {}
    for st in strategies:
        c = df[df[f"cand__{st}"]]
        universe[st] = {"candidates": int(len(c)), "share_in_active": float(c.in_active.mean()) if len(c) else None,
                        "in_active@5": q1_selection(df, st, 5, df.in_active),
                        "outside_active@5": q1_selection(df, st, 5, ~df.in_active)}
    red = reg["questions"]["Q3_overlap"]["redundant_if"]
    redundant = [k for k, v in overlap.items() if (v["jaccard_mean"] or 0) >= red["jaccard"]
                 or (v["score_spearman"] or 0) >= red["score_spearman"]]
    mat = reg["material_effects"]
    for q, tests in res.items():
        for k, v in tests.items():
            h = int(k.split("@")[1])
            se = abs(v["mean"] / v["t_nw"]) if v.get("t_nw") and np.isfinite(v["t_nw"]) and v["t_nw"] != 0 else None
            v["mde"] = 2.80 * se if se is not None else None
            v["material"] = mat[q][h]
            v["powered"] = v["verdict"] != "untestable" and v["mde"] is not None and v["mde"] <= v["material"]
    decisions = {st: decide(st, res, redundant) for st in strategies}
    out = {"registry": str(REGISTRY), "registered": reg["registered"],
           "panel": {"rows": int(len(df)), "dates": int(df.d.nunique()), "first": str(df.d.min()),
                     "last": str(df.d.max()), "names_per_date": float(df.groupby("d").size().mean()),
                     "vix_available": bool(df.attrs.get("vix", False))},
           "results": res, "overlap": overlap, "redundant_pairs": redundant, "universe": universe,
           "feature_overlap": feature_overlap(Q["Q2_incremental"]["inputs"]), "decisions": decisions}
    RESULTS.write_text(json.dumps(out, indent=1, default=str))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--warehouse", type=Path, default=WAREHOUSE)
    b.add_argument("--vix", type=Path)
    k = sub.add_parser("check")
    k.add_argument("--warehouse", type=Path, default=WAREHOUSE)
    k.add_argument("--samples", type=int, default=8)
    sub.add_parser("run")
    sub.add_parser("table")
    r = sub.add_parser("rescore")
    r.add_argument("--db", type=Path, required=True, help="a COPY of the production alpha.db (opened read-only)")
    a = ap.parse_args()
    if a.cmd == "build":
        df = build(a.warehouse, a.vix)
        print(json.dumps({"rows": len(df), "dates": int(df.d.nunique()), "out": str(PANEL)}))
    elif a.cmd == "check":
        print(json.dumps(check(a.warehouse, a.samples), indent=1))
    elif a.cmd == "table":
        print(table(json.loads(RESULTS.read_text())))
    elif a.cmd == "rescore":
        print(json.dumps(rescore(a.db), indent=1, default=str))
    else:
        out = run()
        for q, tests in out["results"].items():
            for key, v in tests.items():
                print(f"{q:15} {key:32} mean {v.get('mean') or float('nan'):+.4f} t {v.get('t_nw') or float('nan'):+.2f} "
                      f"n {v.get('n_nonoverlapping')} {v['verdict']}")
        print(table(out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
