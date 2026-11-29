"""Measured storage budget for market-data growth on the data volume."""
from __future__ import annotations

import os
import shutil
import sqlite3
from pathlib import Path
from typing import Any


def bytes_per_bar(conn: sqlite3.Connection, fallback: float) -> tuple[float, str]:
    """Average on-disk bytes per price_bars row, from SQLite's dbstat (table + indexes)."""
    try:
        size = conn.execute(
            "SELECT SUM(pgsize) FROM dbstat WHERE name = 'price_bars' OR name IN "
            "(SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'price_bars')"
        ).fetchone()[0]
        rows = conn.execute("SELECT COUNT(*) FROM price_bars").fetchone()[0]
    except sqlite3.OperationalError:
        return float(fallback), "fallback"
    if not size or not rows:
        return float(fallback), "fallback"
    return float(size) / float(rows), "dbstat"


def floor_mb(cfg: dict[str, Any]) -> int:
    """Free space that must remain after a write: the pipeline's own floor or our reserve, plus margin."""
    pipeline_floor = int(os.environ.get("ALPHA_PIPELINE_MIN_FREE_MB", "0") or 0)
    return max(pipeline_floor, int(cfg.get("reserve_mb", 1024))) + int(cfg.get("margin_mb", 256))


def budget(db_path: str, conn: sqlite3.Connection, cfg: dict[str, Any]) -> dict[str, Any]:
    free = shutil.disk_usage(Path(db_path).resolve().parent).free / 2**20
    bpb, basis = bytes_per_bar(conn, float(cfg.get("fallback_bytes_per_bar", 120)))
    floor = floor_mb(cfg)
    allowed_mb = max(0.0, free - floor)
    # WAL and page splits need head-room beyond the average row size: count each new row twice.
    return {"free_mb": int(free), "floor_mb": floor, "allowed_growth_mb": round(allowed_mb, 1),
            "bytes_per_bar": round(bpb, 1), "bytes_basis": basis,
            "max_new_bars": int(allowed_mb * 2**20 / (2 * bpb)) if bpb > 0 else 0}
