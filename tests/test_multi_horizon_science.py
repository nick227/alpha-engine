"""Regression tests for MR 4: Multi-Horizon Science across 1s/5s/21s/63s."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import lab as LAB
from app.research import multi_horizon as MH


def _synthetic_frames() -> tuple[pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(19)
    dates = [d.date().isoformat() for d in pd.bdate_range("2016-01-04", periods=1600)]
    holdout_start = dates[1300]
    rows = []
    for sym in ("SPY", "QQQ", "XLF", "CMD_WTI", "FX_EURUSD"):
        r1 = rng.normal(0.0002, 0.011, len(dates))
        # Mean-reverting negative lag-1 tilt at short lags so VR < 1 for 21/63
        for k in range(1, len(r1)):
            r1[k] -= 0.08 * r1[k - 1]
        for i, d in enumerate(dates):
            val = float(r1[i]) if d < holdout_start else 50.0  # poison holdout
            rows.append({"d": d, "ticker": sym, "r1": val, "sigma_v2": 0.011})
    sb = pd.DataFrame(rows)

    pit_dates = [d.date().isoformat() for d in pd.bdate_range("2025-02-27", periods=320)]
    pit_rows = []
    for d in pit_dates:
        for t in [f"T{i:02d}" for i in range(25)]:
            pit_rows.append({
                "d": d,
                "ticker": t,
                "r1": float(rng.normal(0, 0.015)),
                "y5": float(rng.normal(0, 0.03)),
                "y21": float(rng.normal(0, 0.06)),
            })
    pit = pd.DataFrame(pit_rows)
    return sb, pit


def test_multi_horizon_holdout_invariance_vr_and_pit_sufficiency() -> None:
    sb, pit = _synthetic_frames()
    holdout_start = sorted(sb["d"].unique())[1300]
    res1 = MH.multi_horizon_from_frames(sb, pit, sandbox_holdout_start=holdout_start, pit_lock_from="2026-05-28")

    sb_mut = sb.copy()
    sb_mut.loc[sb_mut["d"] >= holdout_start, "r1"] = -99.0
    res2 = MH.multi_horizon_from_frames(sb_mut, pit, sandbox_holdout_start=holdout_start, pit_lock_from="2026-05-28")
    assert res1["entity_horizon_records"] == res2["entity_horizon_records"]

    assert res1["contract"] == MH.CONTRACT
    assert res1["governance"]["holdout_used"] is False
    assert [x["horizon_sessions"] for x in res1["horizon_summary"]] == [1, 5, 21, 63, 126, 252]
    assert len(res1["longitudinal_findings"]) == 4

    # Verify pit_v4 63s/126s/252s flagged insufficient (<10 windows in ~320 sessions)
    pit_by_h = {x["horizon_sessions"]: x for x in res1["pit_stock_panel_summary"]}
    assert pit_by_h[1]["sample_sufficiency"] == "sufficient"
    assert pit_by_h[63]["sample_sufficiency"] == "insufficient_independent_episodes"
    assert pit_by_h[126]["sample_sufficiency"] == "insufficient_independent_episodes"
    assert pit_by_h[252]["sample_sufficiency"] == "insufficient_independent_episodes"

    # Backward-compatible lab.py targets extended
    for t in ("range_1s", "range_5s", "range_21s", "range_63s", "rank_5s", "rank_21s", "bigmove_5s"):
        assert t in LAB.TARGETS


def test_packaged_multi_horizon_artifact_and_http_route(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert MH.SCIENCE_FILE.exists(), "multi_horizon_science.json must be packaged"
    assert MH.SCIENCE_FILE.stat().st_size < 150 * 1024

    loaded = MH.load_multi_horizon()
    assert loaded["status"] == "available"
    assert loaded["governance"]["holdout_used"] is False
    assert loaded["governance"]["agent_holdout_access"] == "forbidden"
    assert len(loaded["horizon_summary"]) == 6
    by_h = {x["horizon_sessions"]: x for x in loaded["horizon_summary"]}
    assert by_h[126]["entities_evaluated"] >= 10
    assert by_h[252]["entities_evaluated"] >= 10

    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "mh.db"
    AlphaRepository(db_path=str(db_path)).conn.close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "mh-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/horizons").status_code == 401
        r_ok = client.get(
            "/api/research/horizons",
            headers={"X-Internal-Key": "mh-key"},
            params={"horizon": 63, "asset_class": "equity_index"},
        )
        assert r_ok.status_code == 200
        recs = r_ok.json()["entity_horizon_records"]
        assert recs and all(r["horizon_sessions"] == 63 and r["asset_class"] == "equity_index" for r in recs)
        r_252 = client.get(
            "/api/research/horizons",
            headers={"X-Internal-Key": "mh-key"},
            params={"horizon": 252, "asset_class": "equity_index"},
        )
        assert r_252.status_code == 200
        recs252 = r_252.json()["entity_horizon_records"]
        assert recs252 and all(r["horizon_sessions"] == 252 and r["sample_sufficiency"] == "sufficient" for r in recs252)
        assert client.get("/api/research/horizons", headers={"X-Internal-Key": "mh-key"}, params={"horizon": 10}).status_code == 422
