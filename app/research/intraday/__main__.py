"""Intraday research foundation CLI.

    python -m app.research.intraday ingest [--tickers SPY,QQQ] [--backfill-from 2016-01-04]
    python -m app.research.intraday quality --start 2025-11-17 --end 2026-12-18 [--alpha-db data/alpha.db]
    python -m app.research.intraday snapshot --start 2025-11-17 --end 2026-12-18 [--tickers ...]
    python -m app.research.intraday run <study_id> [--alpha-db data/alpha.db]
    python -m app.research.intraday list
    python -m app.research.intraday measure
    (global --db PATH, before the command, reads or writes another bars database)

Ingestion reuses app.jobs.intraday_bars (same Alpaca client, writer lock, status file) against the research
database (ALPHA_INTRADAY_RESEARCH_DIR, default ~/alpha-research/warehouse/intraday/bars.db).
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from datetime import datetime, timezone

from app.jobs import intraday_bars as job
from app.market_data import intraday_bars as store
from app.research.intraday import paths, quality, registry, snapshot


def _tickers(arg: str | None) -> list[str]:
    return [t.strip().upper() for t in arg.split(",") if t.strip()] if arg else list(store.UNIVERSE)


def measure(db_path: str | None = None) -> dict:
    """Storage, row counts and the last ingestion run's requests and timing."""
    from pathlib import Path
    db = Path(db_path) if db_path else paths.bars_db()
    out: dict = {"bars_db_bytes": db.stat().st_size if db.exists() else 0}
    if db.exists():
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        out["per_ticker"] = {t: {"rows": n, "first": a, "last": b} for t, n, a, b in conn.execute(
            "SELECT ticker, COUNT(*), MIN(session), MAX(session) FROM intraday_bars GROUP BY ticker")}
        out["rows"] = sum(v["rows"] for v in out["per_ticker"].values())
        conn.close()
    snaps = paths.snapshots()
    out["snapshots_bytes"] = sum(p.stat().st_size for p in snaps.rglob("*") if p.is_file()) if snaps.exists() else 0
    status = job.read_status(str(db)) or {}
    per = status.get("per_ticker") or {}
    out["last_ingestion"] = {"trigger": status.get("trigger"), "state": status.get("state"),
                             "started_at": status.get("started_at"), "finished_at": status.get("finished_at"),
                             "requests": sum(v.get("requests", 0) for v in per.values()),
                             "errors": sum(len(v.get("errors", [])) for v in per.values())}
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("ingest"); p.add_argument("--tickers"); p.add_argument("--backfill-from")
    p = sub.add_parser("quality"); p.add_argument("--start", required=True); p.add_argument("--end", required=True)
    p.add_argument("--tickers"); p.add_argument("--alpha-db")
    p = sub.add_parser("snapshot"); p.add_argument("--start", required=True); p.add_argument("--end", required=True)
    p.add_argument("--tickers"); p.add_argument("--alpha-db")
    p = sub.add_parser("run"); p.add_argument("study"); p.add_argument("--alpha-db"); p.add_argument("--reps", type=int)
    sub.add_parser("list"); sub.add_parser("measure")
    ap.add_argument("--db", help="bars database (default: the research bars.db)")
    a = ap.parse_args(argv)
    paths.root().mkdir(parents=True, exist_ok=True)
    db = a.db or str(paths.bars_db())
    if a.cmd == "ingest":
        if a.backfill_from:
            days = (datetime.now(timezone.utc).date() - datetime.fromisoformat(a.backfill_from).date()).days + 1
            rec = job.backfill(db, days, tickers=_tickers(a.tickers), trigger="research_backfill")
        else:
            rec = job.incremental(db, tickers=_tickers(a.tickers), trigger="research_incremental")
        print(json.dumps({k: v for k, v in rec.items() if k != "per_ticker"} | {"requests": sum(
            v.get("requests", 0) for v in rec["per_ticker"].values())}, indent=2))
        return 0 if rec.get("state") in ("succeeded", "partial") else 1
    if a.cmd in ("quality", "snapshot"):
        from app.research.intraday.calendar import research_calendar
        _cal = research_calendar(); _cal.__enter__()  # pre-2020 sessions for research commands
        daily = quality.daily_from_alpha_db(a.alpha_db) if a.alpha_db else None
        if a.cmd == "quality":
            conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
            print(json.dumps(quality.report(conn, _tickers(a.tickers), a.start, a.end, daily=daily), indent=2))
            return 0
        m = snapshot.freeze(db, _tickers(a.tickers), a.start, a.end, daily=daily)
        print(json.dumps({k: m[k] for k in ("snapshot_id", "data_hash", "rows", "bytes")} | {"quality": m["quality"]["totals"]}, indent=2))
        return 0
    if a.cmd == "run":
        rec = registry.run(a.study, db_path=db, alpha_db=a.alpha_db, reps=a.reps)
        print(json.dumps({k: rec.get(k) for k in ("run_id", "status", "outcome", "error", "measurements")}, indent=2))
        for k, s in (rec.get("summaries") or {}).items():
            b = s.get("benchmark") or {}
            print(f"  {k:13} n={s.get('n')} avgR={s.get('avg_r')} ci={s.get('avg_r_ci95')} bench={b.get('avg_r')} "
                  f"diff={b.get('avg_difference')} ci={b.get('difference_ci95')} p_holm={s.get('p_holm')} -> {s.get('verdict')}")
        return 0 if rec["status"] == "completed" else 1
    if a.cmd == "list":
        for r in json.loads((paths.RESULTS / "index.json").read_text()) if (paths.RESULTS / "index.json").exists() else []:
            print(f"{r['started_at'][:19]}  {r['run_id']}  {r['study_id']:40} {r['status']:9} {r['outcome']}")
        return 0
    if a.cmd == "measure":
        print(json.dumps(measure(db), indent=2))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
