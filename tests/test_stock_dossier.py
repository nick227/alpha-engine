"""Regression tests for MR E4: Stock-Specific Evidence Dossiers & Directory."""
from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import stock_dossier as SD


def test_stock_directory_and_dossier_http(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "dossier.db"
    AlphaRepository(db_path=str(db_path)).conn.close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "e4-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/stocks").status_code == 401
        r_dir = client.get("/api/research/stocks", headers={"X-Internal-Key": "e4-key"})
        assert r_dir.status_code == 200
        d_body = r_dir.json()
        assert d_body["contract"] == SD.DIRECTORY_CONTRACT
        assert d_body["summary"]["with_fundamentals"] >= 110

        # Includes expanded Phase 2 S&P 500 ticker (TSLA) plus earlier covered tickers
        for sym in ("AAPL", "JNJ", "AMD", "TSLA"):
            r_dos = client.get(f"/api/research/stocks/{sym}/dossier", headers={"X-Internal-Key": "e4-key"})
            assert r_dos.status_code == 200
            dos = r_dos.json()
            assert dos["contract"] == SD.CONTRACT
            assert dos["identity"]["ticker"] == sym
            assert dos["identity"]["coverage_flags"]["has_fundamentals"] is True
            assert dos["governance"]["holdout_used"] is False
            assert len(dos["plain_summary"]) >= 1
            assert dos["industry_comparison"]["sector_benchmark"] is not None
            assert len(dos["scientific_evidence"]["records"]) >= 1
            assert len(dos["scientific_evidence"]["syntheses"]) >= 1
            assert isinstance(dos["scientific_evidence"].get("contradictions"), list)

        assert client.get("/api/research/stocks/NOPE999/dossier", headers={"X-Internal-Key": "e4-key"}).status_code == 404
