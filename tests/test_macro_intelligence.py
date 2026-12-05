"""Regression tests for MR 6: Point-in-Time ALFRED Macroeconomic Intelligence."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import macro_intelligence as MI
from app.research import observations as OBS


def _synthetic_macro_and_sb() -> tuple[pd.DataFrame, dict[str, pd.Series], str]:
    rng = np.random.default_rng(29)
    dates = [d.date().isoformat() for d in pd.bdate_range("2016-01-04", periods=900)]
    holdout_start = dates[750]
    rows = []
    for i, d in enumerate(dates):
        dgs2 = 1.0 + 0.005 * (i % 300) if d < holdout_start else 99.0
        t10y2y = -0.3 if (i // 180) % 2 == 1 else 0.9
        baa = 2.8 if (i // 180) % 2 == 1 else 1.5
        dfii = -0.4 if (i // 180) % 2 == 0 else 1.8
        for sym in ("SPY", "QQQ", "IWM", "XLF", "XLK", "XLE", "XLU", "CMD_WTI", "FX_DOLLAR"):
            r1 = float(rng.normal(0.0002, 0.01)) if d < holdout_start else 80.0
            rows.append({
                "d": d,
                "ticker": sym,
                "r1": r1,
                "r21": float(rng.normal(0.003, 0.03)),
                "mac_DGS2": dgs2,
                "mac_DGS10": dgs2 + t10y2y,
                "mac_T10Y2Y": t10y2y,
                "mac_BAA10Y": baa,
                "mac_VIXCLS": 20.0 + 5.0 * np.sin(i / 20.0),
            })
    sb = pd.DataFrame(rows)

    # Simulate ALFRED strict=True Series (available_at < d) for DFII10 & T5YIE
    obs_rows = pd.DataFrame([
        {"applies_at": dates[k], "available_at": dates[min(len(dates) - 1, k + 1)], "value": (-0.5 if k < 400 else 1.7)}
        for k in range(0, 750, 5)
    ])
    dfii_ser = OBS.asof(obs_rows, dates[:750], strict=True)
    # On dates[0], available_at is dates[1], so strict=True must yield NaN (zero same-day leakage)
    assert pd.isna(dfii_ser.iloc[0])

    t5_rows = pd.DataFrame([
        {"applies_at": dates[k], "available_at": dates[min(len(dates) - 1, k + 1)], "value": 2.1 + 0.001 * k}
        for k in range(0, 750, 5)
    ])
    t5_ser = OBS.asof(t5_rows, dates[:750], strict=True)
    return sb, {"DFII10": dfii_ser, "T5YIE": t5_ser}, holdout_start


def test_macro_from_panels_holdout_invariance_and_regimes() -> None:
    sb, alfred, holdout_start = _synthetic_macro_and_sb()
    res1 = MI.macro_from_panels(sb, alfred, sandbox_holdout_start=holdout_start)
    sb_mut = sb.copy()
    sb_mut.loc[sb_mut["d"] >= holdout_start, ["r1", "mac_DGS2", "mac_T10Y2Y"]] = -999.0
    res2 = MI.macro_from_panels(sb_mut, alfred, sandbox_holdout_start=holdout_start)

    assert res1["regime_tables"] == res2["regime_tables"]
    assert res1["regime_contrasts"] == res2["regime_contrasts"]
    assert res1["governance"]["holdout_used"] is False
    assert res1["governance"]["point_in_time_alfred_strict"] is True
    assert {t["regime_type"] for t in res1["regime_tables"]} == MI.VALID_REGIME_TYPES
    assert res1["factor_sensitivities"]


def test_packaged_macro_artifact_and_http_route(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert MI.MACRO_FILE.exists(), "macro_intelligence.json must be packaged"
    assert MI.MACRO_FILE.stat().st_size < 150 * 1024

    loaded = MI.load_macro_intelligence()
    assert loaded["status"] == "available"
    assert loaded["governance"]["holdout_used"] is False
    assert loaded["summary"]["regime_tables_count"] >= 40
    assert len(loaded["summary"]["alfred_series_loaded"]) >= 10

    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "macro.db"
    AlphaRepository(db_path=str(db_path)).conn.close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "macro-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/macro").status_code == 401
        r = client.get(
            "/api/research/macro",
            headers={"X-Internal-Key": "macro-key"},
            params={"regime_type": "monetary_policy", "asset": "CMD_WTI", "horizon": 63},
        )
        assert r.status_code == 200
        body = r.json()
        assert body["contract"] == MI.CONTRACT
        assert len(body["regime_tables"]) == 1
        assert body["regime_contrasts"][0]["verdict"] == "supported"
        assert client.get("/api/research/macro", headers={"X-Internal-Key": "macro-key"}, params={"regime_type": "bogus"}).status_code == 422
