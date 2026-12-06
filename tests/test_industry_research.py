"""Regression tests for MR E1: Comparative Company & Industry Research."""
from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import fundamentals as FN
from app.research import industry_research as IR


def test_build_industry_research_and_percentiles(tmp_path: Path) -> None:
    out_path = tmp_path / "industry_research.json"
    out = IR.build_industry_research(fundamentals_path=FN.FUNDAMENTALS_FILE, out_path=out_path)
    assert out["contract"] == IR.CONTRACT
    assert out["governance"]["point_in_time_key"] == "sec_filed_date"
    assert out["governance"]["holdout_used"] is False
    assert out["summary"]["companies_covered"] >= 110
    assert out["summary"]["sectors_covered"] >= 10
    assert len(out["cross_sector_studies"]) >= 2
    assert out_path.stat().st_size < 250 * 1024

    loaded = IR.load_industries(industries_path=out_path)
    assert loaded["status"] == "available"
    tech = IR.load_industries(sector="Technology", industries_path=out_path)
    assert len(tech["sectors"]) == 1
    assert tech["sectors"][0]["sector"] == "Technology"
    assert all(c["sector"] == "Technology" for c in tech["companies"])

    by_tickers = IR.load_industries(tickers="AAPL,JPM,XOM", industries_path=out_path)
    assert {c["ticker"] for c in by_tickers["companies"]} == {"AAPL", "JPM", "XOM"}
    for row in by_tickers["companies"]:
        assert 0.0 <= row["sector_percentiles"].get("operating_margin", 50.0) <= 100.0


def test_industries_http_endpoint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert IR.INDUSTRIES_FILE.exists(), "industry_research.json must be packaged"
    assert IR.INDUSTRIES_FILE.stat().st_size < 250 * 1024

    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "ind.db"
    AlphaRepository(db_path=str(db_path)).conn.close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "ind-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/industries").status_code == 401
        r = client.get("/api/research/industries", headers={"X-Internal-Key": "ind-key"})
        assert r.status_code == 200
        body = r.json()
        assert body["contract"] == IR.CONTRACT
        assert body["summary"]["companies_covered"] >= 110
        assert len(body["sectors"]) >= 10

        r_sec = client.get(
            "/api/research/industries",
            headers={"X-Internal-Key": "ind-key"},
            params={"sector": "Health Care"},
        )
        assert r_sec.status_code == 200
        assert all(c["sector"] == "Health Care" for c in r_sec.json()["companies"])
