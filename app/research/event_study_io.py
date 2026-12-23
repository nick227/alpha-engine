"""Load outcome panels, hash inputs, and persist local Study artifacts. No trading writes."""
from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
from pathlib import Path
from typing import Any

import pandas as pd

from app.research.pit_data import WAREHOUSE
from app.research.warehouse import content_sha256, logical_sha256

WH = WAREHOUSE.parent
ETF_BARS = WH / "etf" / "etf_bars.parquet"
STUDIES_OUT = WH / "studies"


def file_sha256(path: Path) -> str:
    return content_sha256(path)


def load_etf_closes(path: Path = ETF_BARS) -> tuple[list[str], dict[str, dict[str, float]]]:
    df = pd.read_parquet(path)
    sessions = [str(d) for d in df["d"].tolist()]
    closes = {col: {sessions[i]: float(df[col].iloc[i]) for i in range(len(sessions))}
              for col in df.columns if col != "d"}
    return sessions, closes


def load_frame_closes(frame: pd.DataFrame) -> tuple[list[str], dict[str, dict[str, float]]]:
    sessions = [str(d) for d in frame["d"].tolist()]
    closes = {col: {sessions[i]: float(frame[col].iloc[i]) for i in range(len(sessions))}
              for col in frame.columns if col != "d"}
    return sessions, closes


def archive_snapshot(src: Path, dest: Path) -> str:
    dest.parent.mkdir(parents=True, exist_ok=True)
    src_conn = sqlite3.connect(f"file:{src.resolve()}?mode=ro", uri=True)
    dst_conn = sqlite3.connect(dest)
    try:
        src_conn.backup(dst_conn)
    finally:
        dst_conn.close()
        src_conn.close()
    return logical_sha256(dest)


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=1, sort_keys=True, default=str) + "\n")


def finding_sha256(finding: dict[str, Any]) -> str:
    body = {k: v for k, v in finding.items() if k not in {"executed_at", "finding_sha256", "code_commit"}}
    inputs = dict(body.get("inputs") or {})
    inputs.pop("snapshot", None)
    inputs.pop("warehouse", None)
    body["inputs"] = inputs
    return hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()


def copy_spec(src: Path, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dest)
