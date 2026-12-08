"""P8.0: a finding's study period comes only from the range its own artifact records; nothing is inferred."""
from app.research import library_service as L

SRC = {
    "pit_panel": {"first": "2025-02-27", "last": "2026-11-27"},
    "discovery_datasets": {"sandbox_v1": {"pre_holdout_first": "2005-04-05", "pre_holdout_last": "2023-11-30"},
                           "pit_v4": {"pre_holdout_first": "2025-02-27", "pre_holdout_last": "2026-05-27"}},
    "macro": {"pre_holdout_first": "2005-04-05", "pre_holdout_last": "2023-11-30"},
}


def test_recorded_ranges_by_category():
    assert L._study_period({"category": "directional_hypothesis"}, SRC) == {
        "first": "2025-02-27", "last": "2026-11-27", "source": "pit_findings.json panel"}
    assert L._study_period({"category": "empirical_discovery", "dataset": "pit_v4"}, SRC)["last"] == "2026-05-27"
    assert L._study_period({"category": "macro_study"}, SRC)["first"] == "2005-04-05"
    fwd = {"category": "forward_strategy", "sample": {"window": ["2026-11-20", "2026-12-04"]}}
    assert L._study_period(fwd, SRC) == {"first": "2026-11-20", "last": "2026-12-04", "source": "record sample.window"}


def test_missing_ranges_stay_missing():
    for cat in ("lab_experiment", "connected_investigation", "contradiction", "research_synthesis", "base_rates"):
        assert L._study_period({"category": cat}, SRC) is None
    assert L._study_period({"category": "empirical_discovery", "dataset": "unknown"}, SRC) is None
    assert L._study_period({"category": "forward_strategy", "sample": {}}, SRC) is None
    assert L._study_period({"category": "directional_hypothesis"}, {**SRC, "pit_panel": {"first": "2025-02-27"}}) is None


def test_packaged_records_carry_it():
    recs, _, _ = L._build_unified_records(None)
    by_cat = {}
    for r in recs:
        by_cat.setdefault(r["category"], []).append(r["study_period"])
    assert all(by_cat["directional_hypothesis"]) and all(by_cat["empirical_discovery"]) and all(by_cat["macro_study"])
    assert not any(by_cat["lab_experiment"])
