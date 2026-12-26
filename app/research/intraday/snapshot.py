"""Frozen, content-addressed snapshots of one-minute bars: the dataset version a study runs on.

A snapshot is one Parquet file per ticker plus manifest.json:
  data_hash  sha256 over the bar values (ts, OHLCV, vwap, trade count) in order. Fetch times are provenance, not
             data, so re-fetching identical history yields the same snapshot id.
  files      sha256 of each Parquet file, verified on every load.
  source     provider, endpoint, feed, adjustment, timeframe and stored window.
  quality    the quality report (app.research.intraday.quality) for the snapshot's window.
Snapshots are immutable: freezing the same data again returns the existing snapshot.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import pandas as pd

from app.market_data import intraday_bars as store
from app.research.intraday import paths, quality

COLUMNS = ["ts", "session", "open", "high", "low", "close", "volume", "vwap", "trade_count"]
SOURCE = {
    "provider": "alpaca",
    "endpoint": "GET /v2/stocks/{symbol}/bars",
    "timeframe": "1Min",
    "adjustment": "all",
    "window_et": "08:00-17:00",
    "ingestion": "app.jobs.intraday_bars (incremental upsert, never deleted)",
}


class SnapshotError(RuntimeError):
    pass


def code_commit() -> dict:
    try:
        sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=paths.REPO, capture_output=True, text=True, check=True).stdout.strip()
        dirty = bool(subprocess.run(["git", "status", "--porcelain", "--", "app", "config", "research"], cwd=paths.REPO,
                                    capture_output=True, text=True, check=True).stdout.strip())
        return {"sha": sha, "dirty": dirty}
    except (OSError, subprocess.CalledProcessError):
        return {"sha": None, "dirty": None}


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _data_hash(df: pd.DataFrame) -> str:
    h = hashlib.sha256()
    h.update(pd.util.hash_pandas_object(df[COLUMNS], index=False).values.tobytes())
    return h.hexdigest()


def _frame(conn: sqlite3.Connection, ticker: str, start: str, end: str, feed: str) -> tuple[pd.DataFrame, tuple[str, str]]:
    df = pd.read_sql_query(
        "SELECT ts, session, open, high, low, close, volume, vwap, trade_count, fetched_at FROM intraday_bars "
        "WHERE ticker = ? AND feed = ? AND session >= ? AND session <= ? ORDER BY ts",
        conn, params=(ticker, feed, start, end))
    fetched = (df["fetched_at"].min(), df["fetched_at"].max()) if len(df) else (None, None)
    df = df.drop(columns=["fetched_at"])
    df["trade_count"] = df["trade_count"].astype("Int64")
    return df, fetched


def freeze(db_path: str | Path, tickers: Iterable[str], start: str, end: str, *, feed: str = "sip",
           daily: quality.DailyLookup | None = None, require_complete: bool = True) -> dict:
    """Freeze [start, end] (sessions, inclusive) for tickers. Returns the manifest."""
    tickers = list(dict.fromkeys(t.upper() for t in tickers))
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        q = quality.report(conn, tickers, start, end, feed=feed, daily=daily)
        if require_complete and q["totals"]["missing"]:
            missing = [w for w in q["worst"] if w["status"] == "missing"][:5]
            raise SnapshotError(f"{q['totals']['missing']} scheduled sessions have no bars (e.g. {missing}); run ingestion first")
        frames, fetched, per = {}, [], {}
        for t in tickers:
            df, f = _frame(conn, t, start, end, feed)
            frames[t] = df
            fetched += [x for x in f if x]
            per[t] = {"rows": int(len(df)), "sessions": int(df["session"].nunique()), "data_hash": _data_hash(df),
                      "first_ts": df["ts"].iloc[0] if len(df) else None, "last_ts": df["ts"].iloc[-1] if len(df) else None}
    finally:
        conn.close()
    combined = hashlib.sha256("".join(f"{t}:{per[t]['data_hash']};" for t in tickers).encode()).hexdigest()
    snapshot_id = f"ib_{feed}_{start}_{end}_{combined[:12]}"
    folder = paths.snapshots() / snapshot_id
    manifest_path = folder / "manifest.json"
    if manifest_path.exists():
        return json.loads(manifest_path.read_text(encoding="utf-8"))
    tmp = folder.with_name(folder.name + ".tmp")
    tmp.mkdir(parents=True, exist_ok=True)
    files = {}
    for t, df in frames.items():
        p = tmp / f"{t}.parquet"
        df.to_parquet(p, index=False, compression="zstd")
        files[t] = {"file": p.name, "sha256": _sha256(p), "bytes": p.stat().st_size}
    manifest = {
        "contract": "alpha-engine-intraday-snapshot/v1", "snapshot_id": snapshot_id, "data_hash": combined,
        "created_at": datetime.now(timezone.utc).isoformat(), "code": code_commit(),
        "dataset": {"tickers": tickers, "start": start, "end": end, "feed": feed},
        "source": {**SOURCE, "feed": feed, "fetched_at": [min(fetched), max(fetched)] if fetched else None},
        "tickers": per, "files": files, "bytes": sum(f["bytes"] for f in files.values()),
        "rows": sum(p["rows"] for p in per.values()), "quality": q,
    }
    (tmp / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, folder)
    _index_add(manifest)
    return manifest


def _index_add(manifest: dict) -> None:
    idx = paths.snapshots() / "index.json"
    rows = json.loads(idx.read_text(encoding="utf-8")) if idx.exists() else []
    rows = [r for r in rows if r["snapshot_id"] != manifest["snapshot_id"]]
    rows.append({k: manifest[k] for k in ("snapshot_id", "data_hash", "created_at", "rows", "bytes")} | {"dataset": manifest["dataset"]})
    idx.write_text(json.dumps(rows, indent=2), encoding="utf-8")


def manifest(snapshot_id: str) -> dict:
    p = paths.snapshots() / snapshot_id / "manifest.json"
    if not p.exists():
        raise SnapshotError(f"unknown snapshot {snapshot_id}")
    return json.loads(p.read_text(encoding="utf-8"))


def load_ticker(snapshot_id: str, ticker: str, *, verify: bool = True, m: dict | None = None) -> pd.DataFrame:
    """One ticker's bars. With verify, the file checksum and the data hash must match the manifest."""
    m = m or manifest(snapshot_id)
    f = m["files"][ticker]
    p = paths.snapshots() / snapshot_id / f["file"]
    if verify and _sha256(p) != f["sha256"]:
        raise SnapshotError(f"{snapshot_id}/{f['file']} checksum mismatch")
    df = pd.read_parquet(p)
    if verify and _data_hash(df) != m["tickers"][ticker]["data_hash"]:
        raise SnapshotError(f"{snapshot_id}/{ticker} data hash mismatch")
    return df


def load(snapshot_id: str, *, verify: bool = True) -> dict[str, pd.DataFrame]:
    """Ticker -> bars DataFrame for every ticker (small snapshots; studies load one ticker at a time)."""
    m = manifest(snapshot_id)
    return {t: load_ticker(snapshot_id, t, verify=verify, m=m) for t in m["files"]}


def to_sqlite(frames: dict[str, pd.DataFrame], feed: str = "sip") -> sqlite3.Connection:
    """An in-memory intraday_bars table holding the snapshot, so existing replay code runs on it unchanged."""
    conn = sqlite3.connect(":memory:")
    store.ensure_schema(conn)
    for t, df in frames.items():
        rows = [(t, feed, r.ts, r.session, r.open, r.high, r.low, r.close, r.volume,
                 None if pd.isna(r.vwap) else r.vwap, None if pd.isna(r.trade_count) else int(r.trade_count), "snapshot")
                for r in df.itertuples(index=False)]
        conn.executemany("INSERT INTO intraday_bars (ticker, feed, ts, session, open, high, low, close, volume, vwap, "
                         "trade_count, fetched_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    conn.commit()
    return conn
