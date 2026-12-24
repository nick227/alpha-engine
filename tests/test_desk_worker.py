"""Outbound worker ignores empty CadenceDesk claims."""
from __future__ import annotations

from app.research import desk_worker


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
