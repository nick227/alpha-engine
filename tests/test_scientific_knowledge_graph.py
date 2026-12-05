"""Regression tests for MR 7: Scientific Knowledge Graph."""
from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import commissioned_lab as CL
from app.research import knowledge_graph as KG


def test_knowledge_graph_referential_integrity_commissioned_edges_and_focus(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "kg.db"
    repo = AlphaRepository(db_path=str(db_path))

    # Enqueue & publish one commissioned experiment so live SQLite linkage is verified
    st, sub = CL.submit_request(
        repo.conn,
        {
            "requested_by_agent": "eleanor",
            "hypothesis": "Test live commissioned hypothesis linkage in the scientific knowledge graph.",
            "family": "graph_link_test",
            "lane": "macro",
            "dataset": "sandbox_v1",
            "target": "range_5s",
            "method": "ridge",
            "baseline": "price_range_v2",
            "horizon": 5,
            "inputs": ["vol21", "mac_VIXCLS"],
            "stage": "full",
        },
    )
    assert st == 201
    req = sub["request"]
    CL.publish_result(
        repo.conn,
        {
            "contract": CL.RESULT_CONTRACT,
            "request_id": req["request_id"],
            "preregistration_hash": req["preregistration_hash"],
            "scenario_hash": req["scenario_hash"],
            "dataset_hash": "sha_sandbox_v1",
            "run_id": "run_kg_001",
            "worker_id": "local-1",
            "stage": "full",
            "status": "completed",
            "folds": 20,
            "sample": {"rows": 5000, "dates": 500, "independent_dates": 100},
            "metrics": {"interval_score": 0.11},
            "baseline": {"interval_score": 0.12},
            "vs_baseline": {"diff": -0.01, "t": -2.5, "independent_dates": 100, "better": True},
            "holdout_used": False,
        },
        key_id="lab-worker-1",
    )

    graph = KG.build_knowledge_graph(repo.conn)
    repo.conn.close()

    assert graph["contract"] == KG.CONTRACT
    assert graph["governance"]["holdout_used"] is False
    node_ids = {n["id"] for n in graph["nodes"]}
    assert graph["summary"]["total_nodes"] == len(graph["nodes"])
    assert graph["summary"]["total_edges"] == len(graph["edges"])
    assert graph["summary"]["total_nodes"] > 40
    assert graph["summary"]["total_edges"] > 40

    # Zero dangling edges
    for e in graph["edges"]:
        assert e["source"] in node_ids
        assert e["target"] in node_ids
        assert e["edge_type"] in KG.EDGE_TYPES

    # Commissioned hypothesis -> experiment -> finding linkage exists
    h_id = f"hypothesis:commissioned:{req['request_id']}"
    assert h_id in node_ids

    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "kg-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/graph").status_code == 401
        r_ego = client.get(
            "/api/research/graph",
            headers={"X-Internal-Key": "kg-key"},
            params={"focus_node": h_id, "depth": 2},
        )
        assert r_ego.status_code == 200
        ego = r_ego.json()
        ego_ids = {n["id"] for n in ego["nodes"]}
        assert h_id in ego_ids
        assert "dataset:sandbox_v1" in ego_ids
        assert client.get("/api/research/graph", headers={"X-Internal-Key": "kg-key"}, params={"focus_node": "missing"}).status_code == 422
        assert client.get("/api/research/graph", headers={"X-Internal-Key": "kg-key"}, params={"node_type": "bogus"}).status_code == 422
