"""CLI for the observation warehouse."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from app.research.warehouse import DB, connect, snapshot, watermarks


def main() -> int:
    ap = argparse.ArgumentParser(description="Observation warehouse")
    ap.add_argument("cmd", choices=["ensure", "snapshot", "status"])
    ap.add_argument("--note", default="")
    ap.add_argument("--db", type=Path, default=DB)
    a = ap.parse_args()
    conn = connect(a.db)
    if a.cmd == "ensure":
        conn.commit()
        print(json.dumps({"ok": True, "db": str(a.db)}))
    elif a.cmd == "snapshot":
        print(json.dumps(snapshot(conn, a.db, note=a.note), indent=1))
    else:
        print(json.dumps({"db": str(a.db), **watermarks(conn)}, indent=1, default=str))
    return 0
