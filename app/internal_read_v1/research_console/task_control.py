"""Persist enable flags the existing schedulers already read. Does not change when they run."""

from __future__ import annotations

import json
import os
from pathlib import Path

CONTROLS = {
    "daily_pipeline": ("ALPHA_SCHEDULER_ENABLED", "daily_scheduler"),
    "live_bars": ("ALPHA_LIVE_BARS_ENABLED", "live_bars_scheduler"),
}


def controls_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "task-controls.json"


def load_controls(db_path: str) -> None:
    try:
        saved = json.loads(controls_path(db_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    for env_name, _attr in CONTROLS.values():
        if env_name in saved:
            os.environ[env_name] = "true" if saved[env_name] else "false"


def set_task_enabled(app, task_id: str, enabled: bool, *, db_path: str | None = None) -> bool:
    spec = CONTROLS.get(task_id)
    if spec is None:
        return False
    env_name, attr = spec
    os.environ[env_name] = "true" if enabled else "false"
    db = db_path or os.environ.get("ALPHA_DB_PATH", "data/alpha.db")
    path = controls_path(db)
    try:
        saved = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        saved = {}
    saved[env_name] = enabled
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(saved), encoding="utf-8")
    worker = getattr(getattr(app, "state", None), attr, None)
    if worker is not None:
        worker.start() if enabled else worker.stop()
    return True
