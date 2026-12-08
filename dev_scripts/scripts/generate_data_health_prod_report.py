"""
Generate a data health report from an Alpha Engine database.

Reads the supported contracts only (P5): the session record (``app.sessions.record``, the same source as
``GET /api/sessions``) and daily bar coverage for the live-bars universe. It no longer reads the legacy
endpoints (``/api/predictions/runs/latest``, ``/api/recommendations/*``, ``/ranking/top``) or scores the
retired daily pipeline's funnel (candidate queue → rankings → house recommendations), which reported FAIL
while every lifecycle stage succeeded.

Status: the latest recorded session's status (complete / partial / failed / ...), downgraded to FAIL when
fewer than half the live universe has fresh daily bars.

Usage:
    python dev_scripts/scripts/generate_data_health_prod_report.py
    python dev_scripts/scripts/generate_data_health_prod_report.py --db data/alpha.db
    python dev_scripts/scripts/generate_data_health_prod_report.py --output reports/custom.txt
    python dev_scripts/scripts/generate_data_health_prod_report.py --sessions 10
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_DB_ENV = (os.environ.get("ALPHA_DB_PATH") or "").strip()
DEFAULT_DB_PATH = Path(_DB_ENV) if _DB_ENV else (ROOT / "data" / "alpha.db")
DEFAULT_OUTPUT = ROOT / "reports" / "data-health-prod.txt"
TENANT_ID = "default"
FRESH_BAR_MAX_AGE_DAYS = 5


def _git_commit() -> str:
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, text=True,
                                       stderr=subprocess.DEVNULL).strip()
    except Exception:
        return "unknown"


def _parse_ts(value: str) -> datetime:
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00").replace(" ", "T"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def bar_coverage(conn: sqlite3.Connection, universe: list[str], *, now: datetime,
                 tenant_id: str = TENANT_ID) -> dict[str, Any]:
    latest = {str(t).upper(): ts for t, ts in conn.execute(
        "SELECT ticker, MAX(timestamp) FROM price_bars WHERE tenant_id = ? AND timeframe = '1d' GROUP BY ticker",
        (tenant_id,))}
    cutoff = now - timedelta(days=FRESH_BAR_MAX_AGE_DAYS)
    fresh, stale, missing = [], [], []
    for t in universe:
        ts = latest.get(t)
        (missing if ts is None else fresh if _parse_ts(ts) >= cutoff else stale).append(t)
    n = len(universe)
    return {"universe": n, "fresh": len(fresh), "stale": stale, "missing": missing,
            "ratio": (len(fresh) / n) if n else 1.0,
            "latest_bar": max((latest[t] for t in universe if t in latest), default=None)}


def overall_status(latest: dict[str, Any] | None, coverage: dict[str, Any]) -> str:
    if coverage["ratio"] < 0.5:
        return "FAIL"
    if latest is None:
        return "NO_SESSIONS"
    return str(latest.get("status") or "unknown").upper()


def generate_report(db_path: Path, output_path: Path, *, sessions: int = 10, tenant_id: str = TENANT_ID) -> Path:
    from app.research_publication.live_universe import live_universe
    from app.sessions import record

    now = datetime.now(timezone.utc)
    conn = record.open_ro(str(db_path))
    try:
        listing = record.list_sessions(conn, limit=sessions, db=str(db_path))
        latest_id = listing.get("latest_session")
        latest = record.session_record(conn, latest_id, db=str(db_path)) if latest_id else None
        cov = bar_coverage(conn, sorted({t.upper() for t in live_universe()}), now=now, tenant_id=tenant_id)
    finally:
        conn.close()

    lines: list[str] = [
        f"DATA HEALTH: {overall_status(latest, cov)}",
        f"Generated: {now.strftime('%Y-%m-%d %H:%M UTC')}",
        f"Source: session record ({record.CONTRACT}) and daily bars",
        "",
        "runtime identity:",
        f"  db_path: {db_path.resolve()}",
        f"  db_size_bytes: {db_path.stat().st_size}",
        f"  git_commit: {_git_commit()}",
        "",
        f"live-bars universe coverage (fresh = a 1d bar within {FRESH_BAR_MAX_AGE_DAYS} days):",
        f"  fresh: {cov['fresh']}/{cov['universe']} ({cov['ratio']:.0%})  latest bar: {cov['latest_bar']}",
        f"  stale: {', '.join(cov['stale']) or 'none'}",
        f"  missing: {', '.join(cov['missing']) or 'none'}",
        "",
    ]
    if latest is None:
        lines.append("latest session: none recorded")
    else:
        fr = latest.get("freshness") or {}
        lines += [
            f"latest session: {latest['session']}  status: {latest['status']}  "
            f"duration: {latest.get('duration_seconds')}s",
            f"  reasons: {', '.join(latest.get('reasons') or []) or 'none'}",
            f"  latest market session: {fr.get('latest_market_session')}",
            "  stages:",
            *[f"    {s['stage']}: {s['state']}" + (f" ({s['reason']})" if s.get("reason") else "")
              for s in latest.get("stages") or []],
            "  calculations:",
            *[f"    {c['output_id']}: {c.get('provenance')}  {json.dumps(c.get('counts') or {}, sort_keys=True)}"
              for c in latest.get("calculations") or []],
        ]
    lines += ["", f"recent sessions (latest {listing.get('count')}):",
              *[f"  {s['session']}  {s['status']:<10} {s.get('duration_seconds')}s"
                + (f"  reasons: {', '.join(s['reasons'])}" if s.get("reasons") else "")
                for s in listing.get("sessions") or []]]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return output_path


def main() -> int:
    p = argparse.ArgumentParser(description="Generate a data health report from the session record")
    p.add_argument("--db", default=str(DEFAULT_DB_PATH), help="Path to alpha.db (default: data/alpha.db or ALPHA_DB_PATH)")
    p.add_argument("--output", default=str(DEFAULT_OUTPUT), help="Output path (default: reports/data-health-prod.txt)")
    p.add_argument("--tenant-id", default=TENANT_ID)
    p.add_argument("--sessions", type=int, default=10, help="Recent sessions to list")
    p.add_argument("--no-api", action="store_true", help="Accepted for compatibility; the report makes no API calls")
    args = p.parse_args()

    db_path = Path(args.db)
    if not db_path.exists():
        print(f"ERROR: DB not found at {db_path.resolve()} — check ALPHA_DB_PATH or --db")
        return 1
    out = generate_report(db_path, Path(args.output), sessions=args.sessions, tenant_id=args.tenant_id)
    print(json.dumps({"report": str(out)}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
