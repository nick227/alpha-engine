"""alpha-engine-outputs/v1: the calculation inventory stays honest against the code it describes."""

from __future__ import annotations

from pathlib import Path

import pytest

from app.contracts import outputs as O

ROOT = Path(__file__).resolve().parents[1]


def _api_paths() -> set[str]:
    from app.internal_read_v1.app import app

    return set(app.openapi()["paths"])


def test_ids_unique_and_vocabulary_valid():
    ids = [o.output_id for o in O.OUTPUTS]
    assert len(ids) == len(set(ids))
    for o in O.OUTPUTS:
        assert o.family in O.FAMILIES, o.output_id
        assert o.cls in O.CLASSES[o.family], o.output_id
        assert o.status in O.STATUSES[o.family], o.output_id
        assert o.time_anchor in O.TIME_ANCHORS[o.family], o.output_id
        assert o.schedule in O.SCHEDULES, o.output_id
        assert o.count_definition.strip(), f"{o.output_id}: a count needs its definition"
        for c in o.consumers:
            assert c.use in O.USES, (o.output_id, c)


def test_findings_never_have_application_consumers():
    """A research finding informs research; it never drives a simulated decision."""
    for o in O.OUTPUTS:
        if o.family == "finding":
            assert all(c.use != "application" for c in o.consumers), o.output_id


def test_only_production_calculations_have_application_consumers():
    """Shadow, experimental and internal methods stay isolated from application paths.
    Legacy outputs may still list the consumer that P5 must verify and remove."""
    for o in O.OUTPUTS:
        if any(c.use == "application" for c in o.consumers):
            assert o.family == "calculation" and o.status in ("production", "legacy"), o.output_id


def test_validation_outputs_declare_forward_or_backtest():
    for o in O.OUTPUTS:
        if o.cls == "forward_evaluation":
            assert o.evidence_kind == "forward", o.output_id
        if o.evidence_kind is not None:
            assert o.evidence_kind in ("forward", "backtest"), o.output_id


def test_every_endpoint_is_served():
    paths = _api_paths()
    missing = [(o.output_id, e) for o in O.OUTPUTS for e in o.endpoints if e not in paths]
    missing += [(v.view_id, e) for v in O.DERIVED_VIEWS for e in v.endpoints if e not in paths]
    missing += [("operational", e) for e in O.OPERATIONAL_ENDPOINTS if e not in paths]
    assert not missing, missing


def test_every_served_path_is_declared():
    """The inventory is complete: no endpoint serves data that is not declared as an output or view."""
    claimed = {e for o in O.OUTPUTS for e in o.endpoints} | {e for v in O.DERIVED_VIEWS for e in v.endpoints}
    claimed |= set(O.OPERATIONAL_ENDPOINTS)
    undeclared = sorted(p for p in _api_paths() if p not in claimed and p not in ("/openapi.json",))
    assert not undeclared, undeclared


def test_every_lifecycle_stage_is_accounted_for():
    from app.jobs.research_lifecycle import STAGE_NAMES

    scheduled = {o.schedule.split(":", 1)[1] for o in O.OUTPUTS if o.schedule.startswith("lifecycle:")}
    assert set(STAGE_NAMES) <= scheduled


def test_every_packaged_research_file_is_claimed():
    store = ROOT / "app" / "research" / "findings_data"
    claimed = {Path(s).name for o in O.OUTPUTS for s in o.storage if s.startswith("app/research/findings_data/")}
    shipped = {p.name for p in store.iterdir() if p.suffix in (".json", ".parquet") and p.name != "refresh_status.json"}
    assert shipped <= claimed, sorted(shipped - claimed)
    for name in claimed:
        assert (store / name).exists(), name


def test_derived_views_reference_known_outputs():
    ids = {o.output_id for o in O.OUTPUTS}
    for v in O.DERIVED_VIEWS:
        assert set(v.sources) <= ids, v.view_id


def test_tp_consumer_modules_exist_when_checkout_available():
    tp = ROOT.parent / "trading-platform"
    if not (tp / "server" / "src").exists():
        pytest.skip("trading-platform checkout not beside alpha-engine")
    modules = {c.module for o in O.OUTPUTS for c in o.consumers} | {c.module for v in O.DERIVED_VIEWS for c in v.consumers}
    missing = sorted(m for m in modules if not (tp / m).exists())
    assert not missing, missing


def test_outputs_endpoint_filters(monkeypatch):
    pytest.importorskip("httpx")
    monkeypatch.setenv("INTERNAL_READ_KEY", "outputs-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)
    from starlette.testclient import TestClient

    from app.internal_read_v1.app import app

    client = TestClient(app, headers={"X-Internal-Key": "outputs-key"})
    body = client.get("/api/outputs").json()
    assert body["contract"] == "alpha-engine-outputs/v1"
    assert body["count"] == len(O.OUTPUTS)
    findings = client.get("/api/outputs", params={"family": "finding"}).json()
    assert findings["count"] and all(o["family"] == "finding" for o in findings["outputs"])
    assert client.get("/api/outputs", params={"family": "nope"}).status_code == 422


def test_every_legacy_endpoint_is_marked_deprecated_and_nothing_else():
    for o in O.OUTPUTS:
        for e in o.endpoints:
            path = e.replace("{", "x").replace("}", "")
            assert (O.legacy_output_for_path(path) == o.output_id) == (o.status == "legacy"), (o.output_id, e)
    for v in O.DERIVED_VIEWS:
        for e in v.endpoints:
            assert O.legacy_output_for_path(e.replace("{", "x").replace("}", "")) is None, e


def test_legacy_responses_carry_deprecation_headers():
    pytest.importorskip("httpx")
    from fastapi import FastAPI
    from starlette.testclient import TestClient

    import importlib

    read_app = importlib.import_module("app.internal_read_v1.app")

    assert any(m.cls is read_app._LegacyDeprecationMiddleware for m in read_app.app.user_middleware)
    mini = FastAPI()
    mini.add_middleware(read_app._LegacyDeprecationMiddleware)

    @mini.get("/api/system/data-health")
    def _legacy() -> dict:
        return {}

    @mini.get("/api/outputs")
    def _current() -> dict:
        return {}

    client = TestClient(mini)
    legacy = client.get("/api/system/data-health")
    assert legacy.headers["Deprecation"] == "true"
    assert legacy.headers["X-Alpha-Engine-Output"] == "legacy_run_health; status=legacy"
    assert "Deprecation" not in client.get("/api/outputs").headers
