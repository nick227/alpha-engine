"""Research market-data refresh: tiered daily bars + FRED macro series, within a measured storage budget.

Separate from app.jobs.live_bars (the live universe feeds signed publications and stays as is).
Shares its single-writer lock. Never deletes rows. Commits per chunk so a provider failure
mid-run keeps everything already written and the next run resumes incrementally.

    python -m app.jobs.market_data --once [--tiers macro,active] [--no-fred]
    ALPHA_MARKET_DATA_ENABLED=true     # daily in-process schedule (after UTC hour, default 22)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import numpy as np

from app.jobs import pipeline_control
from app.jobs.live_bars import fetch_yfinance
from app.market_data import fred as fred_store
from app.market_data.bars_store import last_bar_dates, upsert_daily_bars
from app.market_data.config import fred_series, load_config, resolve_universe, tiers as config_tiers
from app.market_data.freshness import build_report
from app.market_data.storage import budget
from app.market_data.coverage import record_ingestion

logger = logging.getLogger("market_data")

BarFetcher = Callable[[list[str], int], dict[str, list[tuple]]]
UTC_HOUR = int(os.environ.get("ALPHA_MARKET_DATA_UTC_HOUR", "22"))


def status_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "market-data-status.json"


def read_status(db_path: str) -> dict[str, Any] | None:
    try:
        return json.loads(status_path(db_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _write_status(db_path: str, record: dict[str, Any]) -> None:
    p = status_path(db_path)
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(record, indent=2, sort_keys=True, default=str), encoding="utf-8")
    os.replace(tmp, p)


def _plan_tier(symbols: list[str], latest: dict[str, str], *, today: date, window_days: int,
               overlap_days: int, full: bool) -> tuple[dict[str, date], int]:
    """symbol -> fetch start date, and the projected number of *new* bars (inserts)."""
    floor = today - timedelta(days=window_days)
    starts: dict[str, date] = {}
    projected = 0
    for s in symbols:
        last = latest.get(s)
        if last is None:
            starts[s] = floor
            projected += int(np.busday_count(floor, today))
            continue
        last_d = date.fromisoformat(last)
        starts[s] = floor if full else max(floor, last_d - timedelta(days=overlap_days))
        projected += max(0, int(np.busday_count(last_d, today)))
    return starts, projected


def _chunks(starts: dict[str, date], size: int) -> list[tuple[date, list[str]]]:
    """Group symbols with similar start dates so each request fetches a tight window."""
    ordered = sorted(starts.items(), key=lambda kv: (kv[1], kv[0]))
    out = []
    for i in range(0, len(ordered), size):
        part = ordered[i:i + size]
        out.append((min(d for _, d in part), [s for s, _ in part]))
    return out


def refresh(
    db_path: str,
    *,
    fetch_bars: BarFetcher = fetch_yfinance,
    fetch_fred: fred_store.Fetcher = fred_store.fetch_fred,
    only_tiers: list[str] | None = None,
    include_fred: bool = True,
    trigger: str = "manual",
    today: date | None = None,
    sleep: Callable[[float], None] = time.sleep,
    cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    cfg = cfg or load_config()
    today = today or datetime.now(timezone.utc).date()
    prev = read_status(db_path) or {}
    base = {"trigger": trigger, "started_at": datetime.now(timezone.utc).isoformat(), "today": today.isoformat()}
    lock = pipeline_control.try_lock(db_path)
    if lock is None:
        rec = {**base, "state": "skipped", "reason": "writer_lock_held", "last_full": prev.get("last_full", {})}
        _write_status(db_path, rec)
        return rec
    fetch_cfg = cfg["fetch"]
    last_full: dict[str, str] = dict(prev.get("last_full") or {})
    tiers_out: dict[str, Any] = {}
    errors: list[str] = []
    try:
        conn = sqlite3.connect(db_path, timeout=60, isolation_level=None)
        try:
            universe = resolve_universe(conn, cfg, for_fetch=True)
            plan_budget = budget(db_path, conn, cfg["storage"])
            remaining = plan_budget["max_new_bars"]
            for tier in config_tiers(cfg):
                if only_tiers and tier.name not in only_tiers:
                    continue
                symbols = universe.get(tier.name, [])
                latest = last_bar_dates(conn, symbols)
                lf = last_full.get(tier.name)
                full = lf is None or (today - date.fromisoformat(lf)).days >= int(fetch_cfg["reconcile_days"])
                starts, projected = _plan_tier(symbols, latest, today=today, window_days=tier.window_days,
                                               overlap_days=int(fetch_cfg["incremental_overlap_days"]), full=full)
                info: dict[str, Any] = {"symbols": len(symbols), "full_window": full, "projected_new_bars": projected}
                if projected > remaining:
                    info.update(state="skipped", reason="storage_budget", remaining_new_bars=remaining)
                    tiers_out[tier.name] = info
                    continue
                ins = cor = unch = 0
                got: set[str] = set()
                failed_chunks = 0
                chunk_list = _chunks(starts, int(fetch_cfg["chunk_size"]))
                for n, (start, chunk) in enumerate(chunk_list):
                    if n:
                        sleep(float(fetch_cfg["pause_seconds"]))
                    try:
                        fetched = fetch_bars(chunk, (today - start).days + 2)
                    except Exception as exc:  # provider failure: keep going, record it
                        failed_chunks += 1
                        errors.append(f"{tier.name}: {type(exc).__name__}: {exc}"[:300])
                        record_ingestion(conn, chunk, set())
                        continue
                    chunk_successful = set()
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        for sym, rows in fetched.items():
                            if sym not in starts:
                                continue
                            keep = [r for r in rows if r[0][:10] >= starts[sym].isoformat()]
                            i, c, u = upsert_daily_bars(conn, sym, keep)
                            ins, cor, unch = ins + i, cor + c, unch + u
                            if keep:
                                got.add(sym)
                                chunk_successful.add(sym)
                        conn.execute("COMMIT")
                    except Exception:
                        conn.execute("ROLLBACK")
                        raise
                    record_ingestion(conn, chunk, chunk_successful)
                remaining -= ins
                missing = sorted(set(symbols) - got)
                info.update(state="succeeded" if not missing and not failed_chunks else "partial",
                            requests=len(chunk_list), failed_requests=failed_chunks, fetched=len(got),
                            missing=missing[:100], missing_count=len(missing),
                            inserted=ins, corrected=cor, unchanged=unch)
                if full and not failed_chunks:
                    last_full[tier.name] = today.isoformat()
                tiers_out[tier.name] = info

            fred_out: dict[str, Any] = {}
            if include_fred:
                fred_store.ensure_table(conn)
                fcfg = cfg["fred"]
                have = fred_store.latest_dates(conn)
                for s in fred_series(cfg):
                    # re-read the last 120 days on every run: FRED revises recent observations
                    start = fcfg["history_start"] if s not in have else \
                        (date.fromisoformat(have[s]) - timedelta(days=120)).isoformat()
                    try:
                        rows = fetch_fred(s, start)
                    except Exception as exc:
                        errors.append(fred_store.redact(f"fred {s}: {type(exc).__name__}: {exc}")[:300])
                        fred_out[s] = {"state": "failed"}
                        continue
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        w, u = fred_store.upsert_series(conn, s, rows)
                        conn.execute("COMMIT")
                    except Exception:
                        conn.execute("ROLLBACK")
                        raise
                    fred_out[s] = {"state": "succeeded", "written": w, "unchanged": u,
                                   "last": rows[-1][0] if rows else have.get(s)}
            fresh = build_report(conn, today=today, cfg=cfg, universe=resolve_universe(conn, cfg))
        finally:
            conn.close()
        optional = {name for name, tier_cfg in cfg['tiers'].items() if tier_cfg.get('required') is False}
        required_errors = [e for e in errors if e.split(':', 1)[0] not in optional]
        partial = required_errors or any(t.get("state") != "succeeded" for name, t in tiers_out.items() if name not in optional)
        rec = {**base, "state": "partial" if partial else "succeeded", "budget": plan_budget, "tiers": tiers_out,
               "fred": fred_out, "errors": errors[:50], "last_full": last_full,
               "freshness": {"ok": fresh["ok"], "reference": fresh["reference"],
                             "tiers": {k: {x: v[x] for x in ("coverage", "ok", "stale_count", "missing_count")}
                                       for k, v in fresh["tiers"].items()},
                             "fred_stale": sorted(k for k, v in fresh["fred"].items() if not v["ok"])},
               "finished_at": datetime.now(timezone.utc).isoformat()}
    except Exception as exc:  # recorded, never silent
        rec = {**base, "state": "failed", "error": f"{type(exc).__name__}: {exc}"[:500], "tiers": tiers_out,
               "errors": errors[:50], "last_full": last_full, "finished_at": datetime.now(timezone.utc).isoformat()}
    finally:
        pipeline_control._release(lock)
    _write_status(db_path, rec)
    return rec


class MarketDataScheduler:
    """Once per UTC day after UTC_HOUR; retries every 5 min while skipped or failed."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @staticmethod
    def is_enabled() -> bool:
        return os.environ.get("ALPHA_MARKET_DATA_ENABLED", "").strip().lower() == "true"

    def _due(self, now: datetime) -> bool:
        s = read_status(self.db_path) or {}
        done_today = s.get("state") in ("succeeded", "partial") and str(s.get("finished_at", "")).startswith(
            now.date().isoformat())
        return now.hour >= UTC_HOUR and not done_today

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                if self._due(datetime.now(timezone.utc)):
                    rec = refresh(self.db_path, trigger="scheduler")
                    logger.info("market_data refresh: state=%s errors=%s", rec.get("state"), len(rec.get("errors") or []))
            except Exception as exc:
                logger.error("market_data scheduler error: %s", exc)
            self._stop.wait(300)

    def start(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, daemon=True, name="market_data_scheduler")
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=5.0)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--once", action="store_true", required=True)
    ap.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    ap.add_argument("--tiers", default="", help="comma-separated subset of tiers")
    ap.add_argument("--no-fred", action="store_true")
    a = ap.parse_args()
    rec = refresh(a.db, only_tiers=[t for t in a.tiers.split(",") if t] or None, include_fred=not a.no_fred)
    print(json.dumps(rec, indent=2, default=str))
    return 0 if rec.get("state") in ("succeeded", "partial") else 1


if __name__ == "__main__":
    raise SystemExit(main())
