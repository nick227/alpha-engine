"""Regression tests for MR 3: Historical Analog Intelligence."""
from __future__ import annotations

import math
from pathlib import Path
import sqlite3

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import analogs as AN
from app.research import lab_rules as LR


def _seed_bars(db_path: Path, n_pre: int = 350, n_holdout: int = 40) -> tuple[str, str]:
    from app.db.repository import AlphaRepository

    repo = AlphaRepository(db_path=str(db_path))
    # Build business days spanning across LOCK_FROM ("2026-05-28")
    all_days = [d.date().isoformat() for d in pd.bdate_range("2024-12-02", periods=n_pre + n_holdout)]
    rng = np.random.default_rng(11)
    for sym, base, vol in (("SPY", 500.0, 0.01), ("AAPL", 200.0, 0.015)):
        closes = base * np.exp(np.cumsum(rng.normal(0.0003, vol, len(all_days))))
        rows = [
            ("default", sym, "1d", f"{d}T00:00:00+00:00", c * 0.99, c * 1.01, c * 0.98, float(c), 1e6)
            for d, c in zip(all_days, closes)
        ]
        repo.conn.executemany("INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    vix_rows = [
        ("default", "^VIX", "1d", f"{d}T00:00:00+00:00", 19.0, 19.5, 18.5, 18.0 + 4.0 * math.sin(i / 8.0), 0)
        for i, d in enumerate(all_days)
    ]
    vxv_rows = [
        ("default", "^VIX3M", "1d", f"{d}T00:00:00+00:00", 20.0, 20.5, 19.5, 20.0 + 2.0 * math.sin(i / 8.0), 0)
        for i, d in enumerate(all_days)
    ]
    repo.conn.executemany("INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)", vix_rows + vxv_rows)
    repo.conn.commit()
    repo.conn.close()
    return all_days[0], all_days[-1]


def test_ticker_and_macro_analogs_enforce_holdout_and_thinning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert AN.MACRO_ARCHIVE_FILE.exists(), "macro_analog_states.json must be packaged"
    assert AN.MACRO_ARCHIVE_FILE.stat().st_size < 300 * 1024

    db_path = tmp_path / "analogs.db"
    _first, latest = _seed_bars(db_path)
    assert latest > LR.LOCK_FROM

    with sqlite3.connect(db_path) as conn:
        t_res = AN.find_historical_analogs(conn, ticker="AAPL", as_of=latest, horizon=21, top_k=10, mode="ticker")
        assert t_res["contract"] == AN.CONTRACT
        assert t_res["governance"]["holdout_excluded"] is True
        assert t_res["governance"]["descriptive_not_forecast"] is True
        assert t_res["governance"]["max_analog_observed_session"] < LR.LOCK_FROM
        assert 1 <= len(t_res["analogs"]) <= 10

        # Assert strict episode thinning (>= 21 sessions between any two matched analogs)
        b_dates = [r[0] for r in conn.execute("SELECT substr(timestamp,1,10) FROM price_bars WHERE ticker='AAPL' ORDER BY timestamp")]
        idx_map = {d: i for i, d in enumerate(b_dates)}
        matched_indices = sorted(idx_map[a["session"]] for a in t_res["analogs"])
        for a, b in zip(matched_indices, matched_indices[1:]):
            assert b - a >= 21

        # Macro mode against packaged 18-year sandbox_v1 archive
        m_res = AN.find_historical_analogs(conn, ticker="SPY", as_of=latest, horizon=63, top_k=15, mode="macro")
        assert m_res["mode"] == "macro"
        assert m_res["governance"]["holdout_excluded"] is True
        assert m_res["governance"]["max_analog_observed_session"] < "2023-12-01"
        assert m_res["outcome_distribution"]["n_analogs"] == len(m_res["analogs"])
        assert "macro_context" in m_res["analogs"][0]

    # HTTP route checks
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "analog-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app) as client:
        assert client.get("/api/research/analogs").status_code == 401
        r_ok = client.get(
            "/api/research/analogs",
            headers={"X-Internal-Key": "analog-key"},
            params={"ticker": "AAPL", "horizon": 21, "top_k": 8, "mode": "ticker"},
        )
        assert r_ok.status_code == 200
        assert r_ok.json()["contract"] == AN.CONTRACT
        assert client.get(
            "/api/research/analogs",
            headers={"X-Internal-Key": "analog-key"},
            params={"horizon": 99},
        ).status_code == 422
        assert client.get(
            "/api/research/analogs",
            headers={"X-Internal-Key": "analog-key"},
            params={"mode": "invalid"},
        ).status_code == 422
