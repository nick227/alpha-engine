"""Outbound worker ignores empty CadenceDesk claims."""
from __future__ import annotations

import urllib.error

from app.research import desk_client, desk_worker


def test_empty_claim_is_idle(monkeypatch) -> None:
    calls = []

    def fake_request(method, path, body=None):
        calls.append(path)
        if path.endswith("/claim"):
            return 200, {}
        return 200, {"ok": True}

    monkeypatch.setattr(desk_worker, "request", fake_request)
    assert desk_worker.run_once() == "idle"
    assert "/api/internal/research/jobs/claim" in calls


def test_request_retries_transient_disconnect(monkeypatch) -> None:
    calls = {"n": 0}

    class FakeResponse:
        status = 200
        def read(self):
            return b'{"ok": true}'
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False

    def fake_urlopen(req, timeout=60):
        calls["n"] += 1
        if calls["n"] < 3:
            raise urllib.error.URLError("temporary failure in name resolution")
        return FakeResponse()

    monkeypatch.setenv("RESEARCH_WORKER_KEY", "test-key")
    monkeypatch.setattr(desk_client.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(desk_client.time, "sleep", lambda *_: None)
    assert desk_client.request("POST", "/api/internal/research/heartbeat", {}) == (200, {"ok": True})
    assert calls["n"] == 3
