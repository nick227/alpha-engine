"""Regression tests for MR 2: Automated Research Discovery Engine."""
from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import discovery_engine as DE


def _synthetic_sandbox_and_pit() -> tuple[pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(7)
    dates = [d.date().isoformat() for d in pd.bdate_range("2018-01-02", periods=620)]
    assets = ["SPY", "QQQ", "IWM", "XLE", "XLF", "XLK", "XLU", "CMD_WTI", "FX_USDJPY", "FX_DOLLAR"]
    vix = np.where((np.arange(len(dates)) % 120) < 40, 29.0, 12.5)
    vxv = np.where((np.arange(len(dates)) % 120) < 40, 26.5, 14.5)
    t10y2y = np.where((np.arange(len(dates)) % 200) < 80, -0.35, 0.90)
    baa = np.where((np.arange(len(dates)) % 120) < 40, 2.8, 1.4)
    dgs10_chg = np.where((np.arange(len(dates)) % 90) < 30, 0.35, -0.35)

    # Plant strong real signal ONLY in pre-holdout (d < 2020-02-01), and inverted extreme noise AFTER holdout_start
    # to prove pre-holdout cutoff ignores holdout rows completely.
    holdout_start = dates[480]
    rows = []
    for i, d in enumerate(dates):
        vol_scale = 0.025 if vix[i] > 25 else 0.006
        for j, sym in enumerate(assets):
            r1 = float(rng.normal(0.0, vol_scale))
            if d >= holdout_start:
                r1 = 10.0 * (1 if i % 2 == 0 else -1)
            rows.append({
                "d": d,
                "ticker": sym,
                "r1": r1,
                "sigma_v2": 0.012,
                "mac_VIXCLS": float(vix[i]),
                "mac_VXVCLS": float(vxv[i]),
                "mac_T10Y2Y": float(t10y2y[i]),
                "mac_BAA10Y": float(baa[i]),
                "mac_DGS10_chg21": float(dgs10_chg[i]),
                "y5": float(rng.normal(0.0, vol_scale * 2.2)),
                "y21": float(rng.normal(0.0, vol_scale * 4.5)),
            })
    sb = pd.DataFrame(rows)
    sb["z5"] = sb["y5"] / (sb["sigma_v2"] * np.sqrt(5))
    sb["z21"] = sb["y21"] / (sb["sigma_v2"] * np.sqrt(21))

    # Synthetic pit_v4 frame
    pit_dates = dates[:300]
    tickers = [f"S{k:02d}" for k in range(30)]
    p_rows = []
    for d in pit_dates:
        for t in tickers:
            v21 = float(rng.uniform(0.005, 0.04))
            p_rows.append({
                "d": d,
                "ticker": t,
                "vol21": v21,
                "vol63": 0.02,
                "dv_trend": float(rng.uniform(0.5, 2.0)),
                "wiki_pv": float(rng.uniform(100, 10000)),
                "y5_dm": float(rng.normal(0.0, 0.02)),
                "z5": float(rng.normal(0.0, 1.5 if v21 > 0.025 else 0.7)),
            })
    pit = pd.DataFrame(p_rows)
    return sb, pit


def test_discover_from_frames_enforces_holdout_and_statistical_controls() -> None:
    sb, pit = _synthetic_sandbox_and_pit()
    holdout_start = sorted(sb["d"].unique())[480]
    res = DE.discover_from_frames(sb, pit, sandbox_holdout_start=holdout_start, pit_lock_from="2026-05-28")

    assert res["contract"] == DE.CONTRACT
    assert res["governance"]["holdout_used"] is False
    assert res["datasets"]["sandbox_v1"]["pre_holdout_last"] < holdout_start

    # Mutate all holdout rows dramatically and assert zero change to discoveries
    sb_mut = sb.copy()
    sb_mut.loc[sb_mut["d"] >= holdout_start, ["y5", "y21", "z5", "z21", "r1"]] = 999.0
    res_mut = DE.discover_from_frames(sb_mut, pit, sandbox_holdout_start=holdout_start, pit_lock_from="2026-05-28")
    assert res["discoveries"] == res_mut["discoveries"]

    for item in res["discoveries"]:
        assert item["verdict"] in DE.VALID_VERDICTS
        assert item["p_holm"] >= item["p_value"] - 1e-8

    assert res["summary"]["by_verdict"]["supported"] >= 1
    assert "calm_vix_lt15" in res["cross_asset_correlations"]
    assert "stressed_vix_gt25" in res["cross_asset_correlations"]


def test_packaged_discovery_artifact_and_http_route(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert DE.FINDINGS_FILE.exists(), "discovery_findings.json must be packaged"
    assert DE.FINDINGS_FILE.stat().st_size < 200 * 1024

    loaded = DE.load_discoveries()
    assert loaded["status"] == "available"
    assert loaded["governance"]["holdout_used"] is False
    assert loaded["governance"]["agent_holdout_access"] == "forbidden"
    assert loaded["summary"]["total_hypotheses_tested"] >= 30
    assert loaded["summary"]["by_verdict"]["supported"] >= 1
    assert loaded["summary"]["by_verdict"]["not_supported"] >= 1

    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "app.db"
    AlphaRepository(db_path=str(db_path)).conn.close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "disc-secret")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/discoveries").status_code == 401
        ok = client.get(
            "/api/research/discoveries",
            headers={"X-Internal-Key": "disc-secret"},
            params={"category": "volatility_structure", "verdict": "supported", "limit": 10},
        )
        assert ok.status_code == 200
        body = ok.json()
        assert body["contract"] == DE.CONTRACT
        assert all(d["category"] == "volatility_structure" and d["verdict"] == "supported" for d in body["discoveries"])
        assert client.get(
            "/api/research/discoveries",
            headers={"X-Internal-Key": "disc-secret"},
            params={"category": "nonexistent"},
        ).status_code == 422
