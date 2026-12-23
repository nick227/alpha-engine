"""Point-in-time universe, stock-specific features and forward labels from survivorship-free bars.

Universe on date d: common stocks (Polygon type CS, active or later delisted) with close >= $5, at least
60 sessions of history and the top N by median 20-session dollar volume — all measured with data <= d.
Features at d use data <= d only; labels are close(d+h)/close(d) - 1 (raw) and the same demeaned
across the date's universe. Windows containing a one-day move beyond +/-50% are excluded from labels
(corporate-action or data discontinuities).

    python -m app.research.pit_features build [--top 1000]
    python -m app.research.pit_features build-dataset [--top 1000] [--snapshot railway-copy.db] [--name pit_v1]

build-dataset adds, on the same rows and with the same leakage rules, every series in
config/research_series.yaml: cross-asset returns (pit_bars), FRED values as known at each session
(observations.asof over ALFRED vintages), production discovery features (feature_snapshot from a verified
Railway snapshot), the price_range/v2 sigma and standardized-move labels z{h} for range coverage. Output:
yearly Parquet partitions plus manifest.json (code commit, registry hash, input hashes, columns, coverage,
row counts and a content hash), so every Phase 2 result names the exact dataset it used.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from app.research.pit_data import WAREHOUSE

OUT = WAREHOUSE.parent / "pit_panel.pkl"
HORIZONS = (5, 21)
MAX_MOVE = 0.50
# Price-ratio features whose window spans an unexplained same-company 3x jump (pit_identity `mask`) are set to
# missing for sessions s in [j + start, j + end] (j = first session after the jump). Volatility features drop
# daily moves over MAX_MOVE already; labels spanning such a move are masked below.
MASK_SPANS = {"r1": (0, 0), "r5": (0, 4), "r21": (0, 20), "r63": (0, 62), "r126": (0, 125),
              "mom_12_1": (21, 251), "dist_high126": (0, 124), "gap21": (0, 20), "z20": (0, 19),
              "rsi14": (0, 62)}       # rsi14: exponential smoothing (alpha 1/14) keeps < 1% of the jump after 63
FEATURES = ["r1", "r5", "r21", "r63", "r126", "mom_12_1", "vol21", "vol63", "beta63", "idio63", "max21",
            "log_dv", "dv_trend", "gap21", "range21", "dist_high126", "rsi14", "z20"]


def load_panels(conn: sqlite3.Connection) -> dict[str, pd.DataFrame]:
    cs = {r[0] for r in conn.execute("SELECT DISTINCT ticker FROM pit_tickers WHERE type = 'CS'")}
    from app.research.pit_identity import base, read_bars

    bars = read_bars(conn, ["o", "h", "l", "c", "v"])          # reused symbols split by company (pit_identity)
    keep = bars[bars.ticker.map(base).isin(cs | {"SPY"})]
    panels = {k: keep.pivot(index="d", columns="ticker", values=k).sort_index() for k in ("o", "h", "l", "c", "v")}
    return panels


def build(top: int = 1000, *, warehouse: Path = WAREHOUSE, out: Path | None = OUT) -> pd.DataFrame:
    conn = sqlite3.connect(f"file:{warehouse}?mode=ro", uri=True)
    P = load_panels(conn)
    c, o, h, l, v = P["c"], P["o"], P["h"], P["l"], P["v"]
    r = c.pct_change(fill_method=None)
    r = r.mask(r.abs() > MAX_MOVE)
    spy = r["SPY"] if "SPY" in r else r.mean(axis=1)
    dv = c * v
    med_dv20 = dv.rolling(20, min_periods=15).median()
    hist = c.notna().cumsum()
    elig = (c >= 5) & (hist >= 60) & med_dv20.notna()
    if "SPY" in elig:
        elig["SPY"] = False
    rank = med_dv20.where(elig).rank(axis=1, ascending=False)
    in_univ = rank <= top

    feats: dict[str, pd.DataFrame] = {}
    for k in (1, 5, 21, 63, 126):
        feats[f"r{k}"] = c / c.shift(k) - 1
    feats["mom_12_1"] = c.shift(21) / c.shift(252) - 1
    feats["vol21"] = r.rolling(21, min_periods=15).std()
    feats["vol63"] = r.rolling(63, min_periods=40).std()
    cov = r.rolling(63, min_periods=40).cov(spy)
    var = spy.rolling(63, min_periods=40).var()
    beta = cov.div(var, axis=0)
    feats["beta63"] = beta
    resid = r - beta.mul(spy, axis=0)
    feats["idio63"] = resid.rolling(63, min_periods=40).std()
    feats["max21"] = r.rolling(21, min_periods=15).max()
    feats["log_dv"] = np.log(med_dv20)
    feats["dv_trend"] = np.log(dv.rolling(5, min_periods=3).mean() / dv.rolling(63, min_periods=40).mean())
    feats["gap21"] = (o / c.shift(1) - 1).rolling(21, min_periods=15).mean()
    feats["range21"] = ((h - l) / c).rolling(21, min_periods=15).mean()
    feats["dist_high126"] = c / c.rolling(126, min_periods=60).max() - 1
    delta = c.diff()
    up = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    dn = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    feats["rsi14"] = 100 - 100 / (1 + up / dn)
    feats["z20"] = (c - c.rolling(20).mean()) / c.rolling(20).std()

    from app.research.pit_identity import masks as _jump_masks

    for ident, first_new in _jump_masks(conn):
        if ident not in c or first_new not in c.index:
            continue
        j = c.index.get_loc(first_new)
        for name, (a, b) in MASK_SPANS.items():
            feats[name].iloc[j + a:j + b + 1, feats[name].columns.get_loc(ident)] = np.nan

    labels = {}
    for hz in HORIZONS:
        fwd = c.shift(-hz) / c - 1
        bad = r.abs().rolling(hz).max().shift(-hz) > MAX_MOVE  # never true after masking, kept for clarity
        gap = r.isna().astype(int).rolling(hz).sum().shift(-hz) > 0
        labels[f"y{hz}"] = fwd.mask(bad | gap)

    stacked = {"in_univ": in_univ.stack()}
    long = pd.DataFrame(stacked)
    long = long[long.in_univ].drop(columns="in_univ")
    for name, df in {**feats, **labels}.items():
        long[name] = df.stack().reindex(long.index)
    long["close"] = c.stack().reindex(long.index)
    long.index.names = ["d", "ticker"]
    long = long.reset_index()
    for hz in HORIZONS:
        long[f"y{hz}_dm"] = long[f"y{hz}"] - long.groupby("d")[f"y{hz}"].transform("mean")
    delisted = {r[0] for r in conn.execute("SELECT ticker FROM pit_tickers WHERE active = 0")}
    long["later_delisted"] = long.ticker.isin(delisted)
    if out is not None:
        long.to_pickle(out)
    return long


# ── multivariate dataset ────────────────────────────────────────────────────────────────────────────
DATASETS = WAREHOUSE.parent / "datasets"
KEYS = ["d", "ticker"]


def _closes(conn: sqlite3.Connection, tickers: list[str]) -> pd.DataFrame:
    from app.research.pit_identity import read_bars

    bars = read_bars(conn, ["c"], tickers)
    return bars.pivot(index="d", columns="ticker", values="c").sort_index()


def _sha256(path: Path) -> str:
    import hashlib

    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 22), b""):
            h.update(chunk)
    return h.hexdigest()


def content_hash(df: pd.DataFrame) -> str:
    """Order-independent of storage: rows sorted by (d, ticker), columns sorted, values hashed exactly."""
    import hashlib

    frame = df.sort_values(KEYS).reset_index(drop=True)[sorted(df.columns)]
    h = hashlib.sha256(",".join(frame.columns).encode())
    h.update(pd.util.hash_pandas_object(frame, index=False).to_numpy().tobytes())
    return h.hexdigest()


def _commit() -> dict[str, Any]:
    import subprocess

    root = Path(__file__).resolve().parents[2]
    try:
        head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True).stdout.strip()
        dirty = bool(subprocess.run(["git", "status", "--porcelain", "--", "app", "config"], cwd=root,
                                    capture_output=True, text=True).stdout.strip())
        return {"commit": head or None, "dirty": dirty}
    except OSError:
        return {"commit": None, "dirty": None}


def ohlc_vols(conn: sqlite3.Connection, tickers: list[str], sessions: list[str]) -> dict[str, pd.DataFrame]:
    """Daily volatility from four estimators on pit.db OHLC, each in price_range/v2's form so only the
    estimator differs: sqrt(0.5 e63^2 + 0.5 e252^2), e252 falling back to e63 before 120 observations.
    Sessions whose close-to-close move exceeds price_range's MAX_DAILY_MOVE are dropped (as v2 does).

      vol_cc  close-to-close: std of log close returns
      vol_pk  Parkinson: mean(ln(H/L)^2) / (4 ln 2)                          (intraday range only)
      vol_gk  Garman-Klass: mean(0.5 ln(H/L)^2 - (2 ln 2 - 1) ln(C/O)^2)      (intraday only)
      vol_yz  Yang-Zhang: overnight var + k open-to-close var + (1 - k) Rogers-Satchell
    Every window ends at the row's own session: no future data."""
    from app.forecast import price_range as PR

    from app.research.pit_identity import read_bars

    bars = read_bars(conn, ["o", "h", "l", "c"], tickers)
    P = {k: bars.pivot(index="d", columns="ticker", values=k).reindex(index=sessions, columns=tickers) for k in "ohlc"}
    o, h, l, c = (np.log(P[k].where(P[k] > 0)) for k in "ohlc")
    cc = c - c.shift(1)
    bad = (np.exp(cc) - 1).abs() > PR.MAX_DAILY_MOVE
    cc, on = cc.mask(bad), (o - c.shift(1)).mask(bad)
    hl, co = (h - l).mask(bad), (c - o).mask(bad)
    rs = ((h - c) * (h - o) + (l - c) * (l - o)).mask(bad)
    ln2 = np.log(2.0)

    def blend(var_fn) -> pd.DataFrame:
        short = var_fn(PR.VOL_WINDOW, PR.VOL_MIN_OBS)
        long = var_fn(PR.LONG_VOL_WINDOW, PR.LONG_VOL_MIN_OBS)
        return np.sqrt(0.5 * short + 0.5 * long.where(long.notna(), short))

    def yz(w: int, m: int) -> pd.DataFrame:
        n = on.rolling(w, min_periods=m).count()
        k = 0.34 / (1.34 + (n + 1) / (n - 1))
        return (on.rolling(w, min_periods=m).var() + k * co.rolling(w, min_periods=m).var()
                + (1 - k) * rs.rolling(w, min_periods=m).mean())

    return {
        "vol_cc": blend(lambda w, m: cc.rolling(w, min_periods=m).var()),
        "vol_pk": blend(lambda w, m: (hl ** 2).rolling(w, min_periods=m).mean() / (4 * ln2)),
        "vol_gk": blend(lambda w, m: (0.5 * hl ** 2 - (2 * ln2 - 1) * co ** 2).rolling(w, min_periods=m).mean()),
        "vol_yz": blend(yz),
    }


def _entity_asof(oconn: sqlite3.Connection, series: str, sessions: list[str], *, strict: bool) -> pd.DataFrame:
    """Long (d, entity, value): per entity, observations.asof over that entity's vintages."""
    from app.research import observations as O

    rows = pd.read_sql("SELECT entity, applies_at, available_at, value FROM observations WHERE series = ? "
                       "AND available_at <= ?", oconn, params=(series, sessions[-1]))
    out = []
    for ent, g in rows.groupby("entity", sort=True):
        v = O.asof(g[["applies_at", "available_at", "value"]], sessions, strict=strict)
        out.append(pd.DataFrame({"d": sessions, "entity": ent, "value": v.to_numpy()}))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame(columns=["d", "entity", "value"])


def _join_entities(df: pd.DataFrame, oconn: sqlite3.Connection, reg: dict[str, Any],
                   sessions: list[str]) -> tuple[pd.DataFrame, list[str]]:
    """Registry `entity_series`: each joined on (d, ticker) or (d, industry). `attributes.industry` comes from
    ticker_attributes and is static over the panel (documented assumption)."""
    cols: list[str] = []
    spec = reg["series"].get("attributes") or {}
    has_attr = oconn.execute("SELECT 1 FROM sqlite_master WHERE name = 'ticker_attributes'").fetchone()
    if spec.get("industry") and has_attr:
        ind = dict(oconn.execute("SELECT ticker, industry FROM ticker_attributes WHERE industry IS NOT NULL"))
        df["industry"] = df.ticker.map(ind)
        cols.append("industry")
    for e in reg["series"].get("entity_series") or []:
        if e.get("join", True) is False:     # collected forward-only; not joined until it has history
            continue
        long = _entity_asof(oconn, e["id"], sessions, strict=bool(e.get("strict", True)))
        if long.empty:
            continue
        key = {"ticker": "ticker", "industry": "industry"}[e["entity"]]
        if key not in df:
            raise ValueError(f"{e['id']} joins on {key}, which the dataset does not have")
        long = long.rename(columns={"entity": key, "value": e["column"]})
        df = df.merge(long, on=["d", key], how="left")
        cols.append(e["column"])
    return df, cols


def build_dataset(top: int = 1000, *, warehouse: Path = WAREHOUSE, observations: Path | None = None,
                  snapshot: Path | None = None, out_dir: Path = DATASETS, name: str = "pit_v1",
                  registry_path: Path | None = None) -> dict[str, Any]:
    from app.forecast import price_range as PR
    from app.research import observations as O

    reg_path = Path(registry_path or O.REGISTRY)
    reg = O.registry(reg_path)
    df = build(top, warehouse=warehouse, out=None)
    conn = sqlite3.connect(f"file:{warehouse}?mode=ro", uri=True)
    sessions = [r[0] for r in conn.execute("SELECT DISTINCT d FROM pit_bars ORDER BY d")]
    pos = {d: i for i, d in enumerate(sessions)}
    from app.research.pit_identity import actions as _identity_actions
    from app.research.pit_identity import splits as _identity_splits

    identity_splits = {t: ends for t, ends in _identity_splits(conn).items()}
    identity_actions = _identity_actions(conn)

    # cross-asset returns: market-wide, known at each session's close
    xa_ids = [e["id"] for e in reg["series"]["cross_asset"]["entries"]]
    xa = _closes(conn, xa_ids).reindex(sessions)
    date_cols: dict[str, pd.Series] = {}
    for t in xa_ids:
        if t in xa:
            for k in (5, 21):
                date_cols[f"xa_{t}_r{k}"] = xa[t] / xa[t].shift(k) - 1
    if "SPY" in xa:                                            # index realized volatility, known at the close
        lr = np.log(xa["SPY"] / xa["SPY"].shift(1))
        for w, m in ((21, 15), (63, 40), (252, 120)):
            date_cols[f"mkt_rv{w}"] = lr.rolling(w, min_periods=m).std()

    # FRED as known at each session (vintages; next-session rule), level and 21-session change
    inputs: list[dict[str, Any]] = [{"role": "bars", "path": str(warehouse), "sha256": _sha256(warehouse)}]
    if observations is not None:
        oconn = sqlite3.connect(f"file:{observations}?mode=ro", uri=True)
        for sid in O.fred_ids(reg):
            v = O.asof(O.load(oconn, sid), sessions)
            if v.notna().any():
                date_cols[f"mac_{sid}"] = v
                date_cols[f"mac_{sid}_chg21"] = v - v.shift(21)
        oconn.close()
        from app.research.warehouse import logical_sha256
        inputs.append({"role": "observations", "path": str(observations), "sha256": logical_sha256(observations)})
    dates = pd.DataFrame(date_cols, index=pd.Index(sessions, name="d")).reset_index()
    df = df.merge(dates, on="d", how="left")

    # price_range/v2 sigma (trailing) and standardized forward moves: the inputs of range coverage
    tick = sorted(df.ticker.unique())
    cm = _closes(conn, tick).reindex(index=sessions, columns=tick)
    rets, sig = PR.daily_vol(cm.to_numpy())
    sig_df = pd.DataFrame(sig, index=sessions, columns=tick)
    disc = pd.DataFrame(np.isnan(rets), index=sessions, columns=tick)
    extra = {"sigma_v2": sig_df, **ohlc_vols(conn, tick, sessions)}
    for hz in HORIZONS:
        fwd = cm.shift(-hz) / cm - 1
        broken = disc.astype(int).rolling(hz).sum().shift(-hz) > 0
        extra[f"z{hz}"] = (fwd / (sig_df * np.sqrt(hz))).mask(broken)
    idx = pd.MultiIndex.from_frame(df[KEYS])
    for k, frame in extra.items():
        df[k] = frame.stack(future_stack=True).reindex(idx).to_numpy()
    conn.close()

    # per-stock and per-industry series (observations.entity), and static ticker attributes (industry)
    entity_cols: list[str] = []
    if observations is not None:
        oconn = sqlite3.connect(f"file:{observations}?mode=ro", uri=True)
        df, entity_cols = _join_entities(df, oconn, reg, sessions)
        oconn.close()

    # production discovery features, joined on the feature session they describe
    fs_cols: list[str] = []
    if snapshot is not None:
        spec = reg["series"]["production_feature_snapshot"]
        sconn = sqlite3.connect(f"file:{snapshot}?mode=ro", uri=True)
        cols = spec["columns"]
        fs = pd.read_sql(f"SELECT id, symbol AS ticker, as_of_date AS d, {', '.join(cols)} FROM feature_snapshot "
                         f"WHERE as_of_date BETWEEN ? AND ?", sconn, params=(sessions[0], sessions[-1]))
        sconn.close()
        fs = fs.sort_values("id").drop_duplicates(KEYS, keep="last").drop(columns="id")
        fs = fs.rename(columns={c: f"fs_{c}" for c in cols})
        fs["fs_in_universe"] = True
        df = df.merge(fs, on=KEYS, how="left")
        df["fs_in_universe"] = df["fs_in_universe"].fillna(False).astype(bool)
        fs_cols = [f"fs_{c}" for c in cols] + ["fs_in_universe"]
        inputs.append({"role": "production_snapshot", "path": str(snapshot), "sha256": _sha256(snapshot)})

    df = df.sort_values(KEYS).reset_index(drop=True)
    labels = [c for c in df.columns if c.startswith("y") and c[1:].split("_")[0].isdigit()] + [f"z{h}" for h in HORIZONS]
    features = [c for c in df.columns if c not in KEYS + labels + ["later_delisted"]]
    target = Path(out_dir) / name
    if target.exists():
        import shutil

        shutil.rmtree(target)
    years = {}
    for y, g in df.groupby(df.d.str[:4]):
        part = target / f"year={y}"
        part.mkdir(parents=True, exist_ok=True)
        g.to_parquet(part / "part-0.parquet", index=False)
        years[y] = int(len(g))
    manifest = {
        "name": name, "schema": "alpha-engine-research-dataset/v1",
        "created_at": pd.Timestamp.now(tz="UTC").isoformat(timespec="seconds"),
        "code": _commit(), "registry": {"path": str(reg_path), "sha256": _sha256(reg_path), "version": reg.get("version")},
        "inputs": inputs, "universe": {"top_by_median_dollar_volume": top, "min_close": 5, "min_history_sessions": 60,
                                       "survivorship_free": True},
        "identity_splits": {"symbols": len(identity_splits),
                            "segments": sum(len(v) for v in identity_splits.values()),
                            "rule": "pit_identity: reused symbols split at confirmed identity changes; same-company "
                                    "3x jumps in the universe adjusted for a matching split or broken",
                            "actions": identity_actions},
        "adjustment_basis": "pit.db: split-adjusted, not dividend-adjusted; feature_snapshot: yfinance split+dividend",
        "knowable_rules": {"bars": "session_close", "fred": "ALFRED realtime_start, used from the next session",
                           "feature_snapshot": "close of as_of_date"},
        "keys": KEYS, "features": features, "labels": labels, "production_snapshot_columns": fs_cols,
        "entity_columns": entity_cols,
        "rows": int(len(df)), "rows_by_year": years, "sessions": int(df.d.nunique()), "tickers": int(df.ticker.nunique()),
        "first": df.d.min(), "last": df.d.max(),
        "coverage": {c: round(float(df[c].notna().mean()), 4) for c in features + labels},
        "content_sha256": content_hash(df),
    }
    (target / "manifest.json").write_text(json.dumps(manifest, indent=1, default=str))
    return manifest


def load_dataset(name: str = "pit_v1", out_dir: Path = DATASETS) -> tuple[pd.DataFrame, dict[str, Any]]:
    target = Path(out_dir) / name
    manifest = json.loads((target / "manifest.json").read_text())
    parts = sorted(target.glob("year=*/part-0.parquet"))
    df = pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)
    if content_hash(df) != manifest["content_sha256"]:
        raise ValueError(f"dataset {name} does not match its manifest content hash")
    return df, manifest


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--top", type=int, default=1000)
    bd = sub.add_parser("build-dataset")
    bd.add_argument("--top", type=int, default=1000)
    bd.add_argument("--name", default="pit_v1")
    bd.add_argument("--snapshot", type=Path, help="verified read-only copy of the Railway alpha.db")
    bd.add_argument("--observations", type=Path, default=None)
    a = ap.parse_args()
    if a.cmd == "build-dataset":
        from app.research.observations import DB

        obs = a.observations or (DB if DB.exists() else None)
        m = build_dataset(a.top, observations=obs, snapshot=a.snapshot, name=a.name)
        print(json.dumps({k: m[k] for k in ("name", "rows", "sessions", "tickers", "first", "last", "content_sha256")}))
        print(json.dumps({"features": len(m["features"]), "labels": m["labels"],
                          "low_coverage": {k: v for k, v in m["coverage"].items() if v < 0.5}}))
        return 0
    df = build(a.top)
    print(json.dumps({"rows": len(df), "dates": int(df.d.nunique()), "tickers": int(df.ticker.nunique()),
                      "later_delisted_rows": int(df.later_delisted.sum()), "first": df.d.min(), "last": df.d.max(),
                      "out": str(OUT)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
