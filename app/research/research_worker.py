"""Background research worker: recover stale jobs, then claim and execute.

    python -m app.research.research_worker
    python -m app.research.research_worker --once
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

from app.research.job_execute import execute
from app.research.job_runtime import claim, recover
from app.research.job_store import connect
from app.research.warehouse import DB


def run_once(*, warehouse: Path | None = None, recover_stale: bool = True) -> dict | None:
    conn = connect()
    try:
        if recover_stale:
            recover(conn, stale_seconds=0)
        job = claim(conn)
    finally:
        conn.close()
    if job is None:
        return None
    return execute(job, warehouse=warehouse or DB)


def loop(*, warehouse: Path | None = None, idle_seconds: float = 0.5) -> None:
    conn = connect()
    try:
        recover(conn, stale_seconds=0)
    finally:
        conn.close()
    while True:
        job = None
        conn = connect()
        try:
            recover(conn)
            job = claim(conn)
        finally:
            conn.close()
        if job is None:
            time.sleep(idle_seconds)
            continue
        execute(job, warehouse=warehouse or DB)


def main() -> int:
    ap = argparse.ArgumentParser(description="Research job worker")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--warehouse", type=Path, default=DB)
    args = ap.parse_args()
    if args.once:
        job = run_once(warehouse=args.warehouse)
        print(job["job_id"] if job else "idle")
        return 0
    loop(warehouse=args.warehouse)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
