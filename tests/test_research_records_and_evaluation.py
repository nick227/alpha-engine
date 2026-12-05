"""Regression tests for MR A1 read-only research contracts and local worker scripts."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import subprocess

import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.internal_read_v1 import api_routes
from app.internal_read_v1.app import app as api_app
from app.research import commissioned_lab as CL


class _FakeStore:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn


class _FakeService:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.store = _FakeStore(conn)


@pytest.fixture()
def lab_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    db_path = tmp_path / "alpha.db"
    conn = sqlite3.connect(db_path, check_same_thread=False)
    CL.ensure_schema(conn)
    monkeypatch.setenv("INTERNAL_READ_KEY", "test-internal-key")
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setattr(api_routes, "_svc", lambda req: _FakeService(conn))
    monkeypatch.setattr(api_routes, "_db_file", lambda: str(db_path))
    client = TestClient(api_app)
    headers = {"X-Internal-Key": "test-internal-key"}
    res = client.post(
        "/api/research/experiments/requests",
        headers=headers,
        json={
            "contract": "alpha-engine-experiment-request/v1",
            "request_id": "req_mra1_test_01",
            "requested_by_agent": "julian",
            "hypothesis": "VIX dispersion widens 5s ranges across sandbox_v1 macro series",
            "family": "vol_disp",
            "dataset": "sandbox_v1",
            "lane": "macro",
            "target": "range_5s",
            "method": "ridge",
            "baseline": "price_range_v2",
            "horizon": 5,
            "inputs": ["vol21", "mac_VIXCLS"],
            "stage": "screen",
        },
    )
    assert res.status_code == 201
    yield client
    conn.close()


def test_library_search_and_negative_filter(lab_client: TestClient) -> None:
    headers = {"X-Internal-Key": "test-internal-key"}
    r = lab_client.get("/api/research/library?limit=250", headers=headers)
    assert r.status_code == 200
    body = r.json()
    assert body["contract"] == "alpha-engine-research-library/v1"
    assert body["governance"]["holdout_used"] is False
    assert body["governance"]["agent_holdout_access"] == "forbidden"
    assert body["total"] >= 100
    assert body["facets"]["negative_or_inconclusive"] >= 20
    ids = {item["id"] for item in body["items"]}
    assert "req_mra1_test_01" in ids
    assert any(i.startswith("discovery:") for i in ids)
    assert any(i.startswith("pit:") for i in ids)

    # Filter specifically for negative or inconclusive results
    neg = lab_client.get("/api/research/library?status=negative_or_inconclusive&limit=100", headers=headers)
    assert neg.status_code == 200
    neg_body = neg.json()
    assert neg_body["total"] >= 20
    for item in neg_body["items"]:
        assert item["status"] in {"not_supported", "unsupported", "inconclusive", "closed", "experimental", "failed", "error"}

    # Free-text query finds commissioned experiment
    q_res = lab_client.get("/api/research/library?q=req_mra1_test_01", headers=headers)
    assert q_res.status_code == 200
    assert q_res.json()["total"] == 1
    assert q_res.json()["items"][0]["requested_by_agent"] == "julian"


def test_record_detail_resolution_and_graph_neighbors(lab_client: TestClient) -> None:
    headers = {"X-Internal-Key": "test-internal-key"}
    # Commissioned request ID resolves directly with 1-hop graph context
    r1 = lab_client.get("/api/research/records/req_mra1_test_01", headers=headers)
    assert r1.status_code == 200
    d1 = r1.json()
    assert d1["contract"] == "alpha-engine-research-record/v1"
    assert d1["record"]["request_id"] == "req_mra1_test_01"
    assert len(d1["record"]["preregistration_hash"]) == 64
    assert len(d1["graph_context"]["neighbors"]) >= 1

    # Discovery & closed path resolve cleanly
    r2 = lab_client.get("/api/research/records/discovery:vol_spy_vix_gt25_vs_lt15_abs_y5", headers=headers)
    assert r2.status_code == 200
    assert r2.json()["record"]["category"] == "empirical_discovery"

    r404 = lab_client.get("/api/research/records/nonexistent_record_999", headers=headers)
    assert r404.status_code == 404


def test_fundamentals_ticker_includes_full_history(lab_client: TestClient) -> None:
    headers = {"X-Internal-Key": "test-internal-key"}
    r = lab_client.get("/api/research/fundamentals?ticker=AAPL", headers=headers)
    assert r.status_code == 200
    body = r.json()
    assert len(body["companies"]) == 1
    aapl = body["companies"][0]
    assert aapl["ticker"] == "AAPL"
    assert isinstance(aapl.get("history"), list)
    assert len(aapl["history"]) >= 4
    filed_dates = [h["filed"] for h in aapl["history"]]
    assert filed_dates == sorted(filed_dates)


def test_evaluation_endpoint_contract_and_no_nan(lab_client: TestClient) -> None:
    headers = {"X-Internal-Key": "test-internal-key"}
    r = lab_client.get("/api/research/evaluation", headers=headers)
    assert r.status_code == 200
    # Strictly valid JSON (no NaN/Inf)
    body = json.loads(r.text)
    assert body["contract"] == "alpha-engine-research-evaluation/v1"
    assert body["governance"]["holdout_used"] is False
    assert body["summary"]["directional_hypotheses_tested"] == 16
    assert body["summary"]["directional_hypotheses_supported"] == 0
    assert body["summary"]["base_rate_cells"] == 404
    assert len(body["check_grading_rubric"]) == 6
    assert "close_within_range" in body["grading_contract"]["supported_metrics"]


def test_worker_runner_and_schedule_dry_run() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    runner = repo_root / "scripts" / "linux" / "run_commissioned_lab_worker.sh"
    installer = repo_root / "scripts" / "linux" / "install_commissioned_lab_schedule.sh"
    res = subprocess.run(["bash", str(runner), "--dry-run"], check=True, capture_output=True, text=True)
    assert "ALPHA_RESEARCH" not in res.stdout or "key_id=" in res.stdout
    assert "datasets=pit_v4,sandbox_v1" in res.stdout
    sched = subprocess.run(["bash", str(installer), "--dry-run"], check=True, capture_output=True, text=True)
    assert "ALPHA_ENGINE_COMMISSIONED_LAB_WORKER" in sched.stdout
