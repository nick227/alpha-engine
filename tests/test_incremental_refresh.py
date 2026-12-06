"""Regression tests for MR E2: Incremental Research Refresh Pipeline & Watermarks."""
from __future__ import annotations

import json
from pathlib import Path
import shutil

import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import incremental_refresh as IRF


def test_incremental_refresh_dry_run_and_repackage(tmp_path: Path) -> None:
    store_copy = tmp_path / "findings_data"
    store_copy.mkdir(parents=True)
    for src in IRF.STORE.glob("*"):
        if src.is_file() and src.name != IRF.REFRESH_STATUS_FILE.name:
            shutil.copy2(src, store_copy / src.name)

    dry = IRF.run_incremental_refresh(skip_network=True, dry_run=True, store_dir=store_copy, datasets_root=tmp_path / "no_ds")
    assert dry["contract"] == IRF.CONTRACT
    assert dry["dry_run"] is True
    assert dry["governance"]["holdout_used"] is False
    assert not (store_copy / IRF.REFRESH_STATUS_FILE.name).exists()

    real = IRF.run_incremental_refresh(skip_network=True, dry_run=False, store_dir=store_copy, datasets_root=tmp_path / "no_ds")
    assert real["dry_run"] is False
    assert real["verification"]["status"] == "verified"
    assert real["total_packaged_bytes"] < IRF.MAX_TOTAL_FINDINGS_BYTES
    status_file = store_copy / IRF.REFRESH_STATUS_FILE.name
    assert status_file.exists()
    loaded = IRF.load_refresh_status(status_path=status_file)
    assert loaded["status"] == "available"
    assert loaded["status_sha256"] == real["status_sha256"]


def test_refresh_status_http_and_knowledge_metadata(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert IRF.REFRESH_STATUS_FILE.exists(), "refresh_status.json must be packaged"

    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "refresh.db"
    AlphaRepository(db_path=str(db_path)).conn.close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "ref-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/refresh-status").status_code == 401
        r = client.get("/api/research/refresh-status", headers={"X-Internal-Key": "ref-key"})
        assert r.status_code == 200
        body = r.json()
        assert body["contract"] == IRF.CONTRACT
        assert body["governance"]["holdout_used"] is False
        assert body["total_packaged_bytes"] < IRF.MAX_TOTAL_FINDINGS_BYTES

        rk = client.get("/api/research/knowledge", headers={"X-Internal-Key": "ref-key"})
        assert rk.status_code == 200
        meta = rk.json().get("metadata") or {}
        assert meta["refresh_status"]["status"] == "available"
        assert meta["refresh_status"]["status_sha256"] == body["status_sha256"]
