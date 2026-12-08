"""The data health report reads the session record, not the retired pipeline (P5)."""
from __future__ import annotations

import importlib.util
from datetime import timezone
from pathlib import Path

from tests.test_session_record import FRI, db  # noqa: F401  (fixture)

_SPEC = importlib.util.spec_from_file_location(
    "dh_report", Path(__file__).resolve().parents[1] / "dev_scripts/scripts/generate_data_health_prod_report.py")
dh = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(dh)

LEGACY = ("/api/predictions/runs/latest", "/api/recommendations", "/ranking/top", "/api/system/data-health",
          "house_recommendations", "ranking_snapshots", "candidate_queue")


def test_source_reads_no_legacy_contract():
    code = Path(_SPEC.origin).read_text(encoding="utf-8").split('"""', 2)[2]  # skip the docstring
    assert not [s for s in LEGACY if s in code]


def test_report_uses_latest_session_and_live_bar_coverage(db, tmp_path, monkeypatch):  # noqa: F811
    monkeypatch.setattr("app.research_publication.live_universe.live_universe", lambda: ["SPY", "QQQ"])
    real = dh.datetime

    class _Now(real):
        @classmethod
        def now(cls, tz=None):
            return real(2026, 12, 5, 12, tzinfo=timezone.utc)
    monkeypatch.setattr(dh, "datetime", _Now)
    out = dh.generate_report(Path(db), tmp_path / "r.txt")
    text = out.read_text(encoding="utf-8")
    assert text.splitlines()[0] == "DATA HEALTH: COMPLETE"
    assert f"latest session: {FRI}" in text
    assert "fresh: 2/2 (100%)" in text
    assert "evaluation: succeeded" in text


def test_status_fails_on_missing_bars_and_reports_no_sessions():
    cov = {"ratio": 0.4}
    assert dh.overall_status({"status": "complete"}, cov) == "FAIL"
    assert dh.overall_status(None, {"ratio": 1.0}) == "NO_SESSIONS"
