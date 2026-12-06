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
