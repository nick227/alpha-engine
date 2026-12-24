"""Event-study engine: frozen specs, PIT delays, holdout lock, Holm family, reproducibility."""
from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest
import yaml

from app.research import event_study as ES
from app.research import event_study_io as IO
from app.research import warehouse as WH
from app.research.conditions import UnsupportedCondition
from app.research.study_spec import STUDIES, SpecError, family_tests, load

ENGINE_FILES = [
    Path("app/research/event_study.py"),
    Path("app/research/event_study_stats.py"),
    Path("app/research/event_study_io.py"),
    Path("app/research/study_spec.py"),
]


def _sessions(start: str, n: int) -> list[str]:
    return [d.date().isoformat() for d in pd.bdate_range(start, periods=n)]


def _write_synth(tmp: Path, *, n_events: int = 12, effect: float = 0.04) -> tuple[Path, pd.DataFrame, dict]:
    sessions = _sessions("2020-01-02", 560)
    px = 100.0
    rows = []
    event_sessions = sessions[40:40 + n_events * 12:12]
    bump = set()
    for s in event_sessions:
        i = sessions.index(s)
        bump.update(sessions[i + 1:i + 4])
    for d in sessions:
        px *= 1.0 + (effect if d in bump else 0.0002)
        rows.append({"d": d, "SYN_MKT": px})
    frame = pd.DataFrame(rows)
    db = tmp / "obs.db"
    conn = WH.connect(db)
    events = []
    for i, s in enumerate(event_sessions):
        applies = sessions[sessions.index(s) - 2]
        available = sessions[sessions.index(s) - 1]
        events.append({
            "event_id": f"f{i}", "dataset_id": "synth_city", "event_type": "festival",
            "applies_at": applies, "available_at": available, "vintage": available,
        })
    WH.write_events(conn, events)
    conn.commit()
    conn.close()
    spec = yaml.safe_load((STUDIES / "synthetic_event_v1.yaml").read_text())
    spec["study_period"] = {"start": sessions[0], "end": sessions[-40]}
    spec["holdout"] = {"lock_from": sessions[-39], "source": "fixture", "access": "forbidden"}
    spec["validation"]["min_independent"] = 8
    return db, frame, spec


def test_oil_parameters_live_in_the_frozen_spec_not_the_engine() -> None:
    spec = load("wti_shock_v1.yaml")
    assert spec["hypotheses"][0]["condition"]["series"] == "DCOILWTICO"
    assert spec["hypotheses"][0]["condition"]["comparator"] == "gte"
    assert spec["hypotheses"][1]["condition"]["comparator"] == "lte"
    assert spec["hypotheses"][1]["condition"]["threshold"] == -2.0
    assert spec["promotion"]["allowed"] is False
    assert len(family_tests(spec)) == 12
    root = Path(__file__).resolve().parents[1]
    for rel in ENGINE_FILES:
        text = (root / rel).read_text()
        assert "DCOILWTICO" not in text
        assert "XLE" not in text


def test_spec_refuses_promotion_and_holdout_overlap() -> None:
    spec = yaml.safe_load((STUDIES / "wti_shock_v1.yaml").read_text())
    spec["promotion"]["allowed"] = True
    with pytest.raises(SpecError, match="promotion"):
        from app.research.study_spec import freeze
        freeze(spec)
    spec = yaml.safe_load((STUDIES / "wti_shock_v1.yaml").read_text())
    spec["study_period"]["end"] = spec["holdout"]["lock_from"]
    with pytest.raises(SpecError, match="holdout"):
        from app.research.study_spec import freeze
        freeze(spec)


def test_synthetic_event_study_is_domain_independent(tmp_path: Path) -> None:
    db, frame, spec = _write_synth(tmp_path)
    sessions, closes = IO.load_frame_closes(frame)
    path = tmp_path / "outcomes.parquet"
    frame.to_parquet(path)
    payload = ES.execute(spec, warehouse=db, sessions=sessions, closes=closes,
                         outcomes_sha256=IO.file_sha256(path), out_dir=tmp_path / "study")
    assert payload["promotion"]["allowed"] is False
    assert payload["findings"]
    row = payload["findings"][0]
    assert row["verdict"] in {"supported", "not_supported", "insufficient_sample"}
    assert row["n_independent"] <= row["n_raw"]
    assert row["publication"]["applies_to_available_days"]["median"] >= 1
    assert row["publication"]["available_to_session_days"]["median"] >= 1
    again = ES.execute(spec, warehouse=db, sessions=sessions, closes=closes,
                       outcomes_sha256=IO.file_sha256(path))
    assert again["finding_sha256"] == payload["finding_sha256"]
    assert all(s < spec["holdout"]["lock_from"] for s in row["independent_sessions"])
    assert payload["inputs"]["observations_logical_sha256"]


def test_within_condition_is_not_silently_evaluated(tmp_path: Path) -> None:
    db, frame, spec = _write_synth(tmp_path, n_events=4)
    spec["hypotheses"][0]["condition"] = {
        "kind": "within", "lookback_sessions": 5,
        "child": {"kind": "event", "dataset_id": "synth_city", "event_type": "festival"},
    }
    sessions, closes = IO.load_frame_closes(frame)
    with pytest.raises(UnsupportedCondition, match="within matching is not implemented"):
        ES.execute(spec, warehouse=db, sessions=sessions, closes=closes, outcomes_sha256="x")


def test_insufficient_sample_is_preserved(tmp_path: Path) -> None:
    db, frame, spec = _write_synth(tmp_path, n_events=3, effect=0.0)
    spec["validation"]["min_independent"] = 8
    sessions, closes = IO.load_frame_closes(frame)
    payload = ES.execute(spec, warehouse=db, sessions=sessions, closes=closes, outcomes_sha256="x")
    assert payload["findings"][0]["verdict"] == "insufficient_sample"
    assert payload["verdict_counts"]["insufficient_sample"] == 1
    assert payload["findings"][0]["market_pattern"] is False
