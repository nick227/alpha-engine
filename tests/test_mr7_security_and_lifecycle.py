import threading
from fastapi.testclient import TestClient

from app.services.engine_read_store import EngineReadStore
from app.internal_read_v1.app import app


def test_engine_read_store_closes_all_thread_connections(tmp_path):
    db_file = tmp_path / "test_store.db"
    store = EngineReadStore(db_file)
    opened = []

    def worker():
        opened.append(store.conn)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(store._conns) >= 4
    store.close()
    assert len(store._conns) == 0


def test_market_data_coverage_rejects_malformed_json(monkeypatch):
    monkeypatch.setenv("INTERNAL_READ_KEY", "test-secret-key")
    client = TestClient(app)
    resp = client.put(
        "/api/market-data/coverage",
        headers={"X-Internal-Key": "test-secret-key", "Content-Type": "application/json"},
        content=b"{not-valid-json",
    )
    assert resp.status_code == 400


def test_worker_verify_rejects_oversized_body(monkeypatch):
    monkeypatch.setenv("INTERNAL_READ_KEY", "test-secret-key")
    client = TestClient(app)
    oversized = b"x" * (1024 * 1024 + 64)
    resp = client.post(
        "/api/research/publications",
        headers={"Content-Type": "application/json"},
        content=oversized,
    )
    assert resp.status_code == 413


def test_signed_mutating_request_rejects_replay(monkeypatch):
    import base64
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
    from app.research_publication.contract import sign_request, verify_request

    priv = Ed25519PrivateKey.generate()
    pub_b64 = base64.b64encode(priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)).decode("ascii")
    monkeypatch.setenv("ALPHA_PUBLISHER_KEYS", f'{{"k1": "{pub_b64}"}}')

    body = b'{"test": true}'
    headers = sign_request(priv, "k1", "POST", "/api/research/experiments/worker/claim", body)
    ok1, reason1, _ = verify_request("POST", "/api/research/experiments/worker/claim", headers, body, reject_replay=True)
    ok2, reason2, _ = verify_request("POST", "/api/research/experiments/worker/claim", headers, body, reject_replay=True)
    assert (ok1, reason1) == (True, "ok")
    assert (ok2, reason2) == (False, "replay_detected")


def test_findings_load_reloads_when_file_updates(tmp_path, monkeypatch):
    import os
    from app.research import findings

    target = tmp_path / "findings.json"
    target.write_text('{"v": 1}', encoding="utf-8")
    monkeypatch.setattr(findings, "FILE", target)
    findings.load.cache_clear()
    assert findings.load() == {"v": 1}

    target.write_text('{"v": 2}', encoding="utf-8")
    st = target.stat()
    os.utime(target, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))
    assert findings.load() == {"v": 2}
