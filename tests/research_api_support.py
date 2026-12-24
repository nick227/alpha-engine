"""Shared fixtures for research API tests."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from starlette.testclient import TestClient

from app.research import warehouse as WH
from app.research.dataset_adapter import DatasetSpec
from app.research.research_api.app import app, configure

KEY = "research-test-key"


def days(n: int = 90) -> list[str]:
    return [d.date().isoformat() for d in pd.bdate_range("2018-01-01", periods=n)]


def write_catalog(db: Path) -> Path:
    rng = np.random.default_rng(1)
    dates = days()
    rain = rng.normal(5, 2, len(dates)).clip(0)
    rides = 1000 - 40 * rain + rng.normal(0, 15, len(dates))
    noise = rng.normal(0, 1, len(dates)).cumsum()
    conn = WH.connect(db)
    for dataset_id, transform in (
        ("synth:rainfall", "diff"), ("synth:ridership", "diff"), ("synth:noise", "diff"),
    ):
        spec = DatasetSpec(dataset_id=dataset_id, kind="observation", knowable="session_close",
                           frequency="daily", aggregation="last", default_transform=transform,
                           visibility="catalog")
        WH.upsert_dataset(conn, spec.as_row())
    rows = []
    for series, values in (("synth:rainfall", rain), ("synth:ridership", rides), ("synth:noise", noise)):
        rows.extend((series, "", d, d, float(v), d, "{}") for d, v in zip(dates, values))
    WH.write_observations(conn, rows)
    conn.commit()
    conn.close()
    return db


@pytest.fixture
def api_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db = write_catalog(tmp_path / "obs.db")
    jobs = tmp_path / "jobs.db"
    monkeypatch.setenv("INTERNAL_READ_KEY", KEY)
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)
    configure(warehouse=db, jobs_db=jobs)
    return {"db": db, "jobs": jobs, "root": tmp_path}


@pytest.fixture
def client(api_env):
    with TestClient(app) as test_client:
        yield test_client


def headers(user: str | None = "alice") -> dict[str, str]:
    out = {"X-Internal-Key": KEY}
    if user:
        out["X-Research-User"] = user
    return out


def compare_config() -> dict:
    return {
        "left": {"dataset_id": "synth:rainfall", "transform": "diff"},
        "right": {"dataset_id": "synth:ridership", "transform": "diff"},
        "research_period": {"start": "2018-01-01", "end": "2018-04-30"},
        "methods": ["pearson"], "lags": [0],
    }
