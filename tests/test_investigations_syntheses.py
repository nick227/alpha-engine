"""Regression tests for MR E3: Connected Investigations, Contradictions & Research Syntheses."""
from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import contradictions as CT
from app.research import investigations as INV
from app.research import knowledge_graph as KG
from app.research import knowledge_registry as KR
from app.research import syntheses as SYN


def test_investigations_contradictions_and_syntheses_artifacts() -> None:
    inv = INV.load_investigations()
    assert inv["status"] == "available"
    assert len(inv["investigations"]) >= 9
    assert inv["governance"]["holdout_used"] is False

    contra = CT.load_contradictions()
    assert contra["status"] == "available"
    assert len(contra["contradictions"]) >= 7
    contra_ids = {c["contradiction_id"] for c in contra["contradictions"]}
    assert contra["governance"]["holdout_used"] is False

    syn = SYN.load_syntheses()
    assert syn["status"] == "available"
    assert len(syn["syntheses"]) >= 7
    assert syn["governance"]["holdout_used"] is False

    reg = KR.build_knowledge_registry(None)
    valid_ids = {f["id"] for f in reg["findings"]}
    for s in syn["syntheses"]:
        for rid in s["supporting_record_ids"] + s["negative_result_ids"] + s["contradicting_record_ids"]:
            assert rid in valid_ids, f"Unresolved synthesis ref: {rid}"
        for cid in s.get("contradiction_ids") or []:
            assert cid in contra_ids, f"Unresolved synthesis contradiction_id: {cid}"
        cited = s.get("cited_studies") or []
        assert len(cited) >= 1
        assert all(str(c.get("title") or "").strip() for c in cited)

    graph = KG.build_knowledge_graph(None)
    node_ids = {n["id"] for n in graph["nodes"]}
    assert all(e["source"] in node_ids and e["target"] in node_ids for e in graph["edges"])
    assert graph["summary"]["by_edge_type"].get("synthesizes", 0) > 0
    assert graph["summary"]["by_edge_type"].get("follows_up", 0) > 0


def test_contradictions_and_syntheses_http_routes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "mre3.db"
    AlphaRepository(db_path=str(db_path)).conn.close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "e3-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/contradictions").status_code == 401
        r_c = client.get("/api/research/contradictions", headers={"X-Internal-Key": "e3-key"})
        assert r_c.status_code == 200
        assert len(r_c.json()["contradictions"]) >= 5

        r_s = client.get("/api/research/syntheses", headers={"X-Internal-Key": "e3-key"})
        assert r_s.status_code == 200
        syns = r_s.json()["syntheses"]
        assert len(syns) >= 5

        sid = syns[0]["synthesis_id"]
        r_one = client.get(f"/api/research/syntheses/{sid}", headers={"X-Internal-Key": "e3-key"})
        assert r_one.status_code == 200
        assert r_one.json()["synthesis"]["synthesis_id"] == sid

        assert client.get("/api/research/syntheses/no-such-id", headers={"X-Internal-Key": "e3-key"}).status_code == 404

        rec_id = f"synthesis:{sid}"
        r_rec = client.get(f"/api/research/records/{rec_id}", headers={"X-Internal-Key": "e3-key"})
        assert r_rec.status_code == 200
