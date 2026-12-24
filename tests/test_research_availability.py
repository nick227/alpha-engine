"""Availability basis and value basis: verified vs estimated timing, revised vs first-published values."""
from __future__ import annotations

import json

from app.research.availability import availability_basis, limitations, pit_status, value_basis
from app.research.correlation import _finding
from app.research.dataset_meta import display_fields
from app.research.result_contract import _claim


def rec(knowable: str, **prov) -> dict:
    return {"dataset_id": "x", "knowable": knowable, "provenance": json.dumps(prov)}


ALFRED = rec("realtime_start")
BARS = rec("session_close")
UPLOAD = rec("available_at")
FETCHED = rec("available_at = fetch timestamp; no history exists, so it is collected forward-only")
WIKI = rec("published within hours of the UTC day's end (19:00 New York) -> available_at = D+1")
EIA = rec("publication_lag", availability_basis="estimated", value_basis="latest_revised")
NOAA = rec("publication_lag")
UNKNOWN = rec("unknown_availability")


def test_defaults_follow_knowable() -> None:
    assert [availability_basis(r) for r in (ALFRED, BARS, UPLOAD, FETCHED, WIKI, NOAA, UNKNOWN)] == [
        "verified", "verified", "verified", "verified", "estimated", "estimated", "unknown"]
    assert [value_basis(r) for r in (ALFRED, BARS, WIKI, NOAA)] == [
        "vintaged", "as_published", "as_published", "latest_revised"]


def test_provenance_overrides_defaults() -> None:
    assert value_basis(rec("session_close", value_basis="latest_revised")) == "latest_revised"
    assert availability_basis(rec("publication_lag", availability_basis="verified")) == "verified"


def test_pit_status_requires_verified_timing_and_unrevised_values() -> None:
    assert pit_status(ALFRED, BARS) == "pit_validated"
    assert pit_status(ALFRED, EIA) == "pit_estimated"
    assert pit_status(BARS, WIKI) == "pit_estimated"       # estimated timing, values not revised
    assert pit_status(rec("realtime_start", value_basis="latest_revised"), BARS) == "pit_estimated"
    assert pit_status(EIA, UNKNOWN) == "descriptive_only"


def test_limitations_are_plain_sentences() -> None:
    assert limitations(ALFRED, "WTI") == []
    assert limitations(EIA, "US crude oil stocks") == [
        "US crude oil stocks: release dates are estimated from the source's usual schedule, not recorded.",
        "US crude oil stocks: past values are today's revised figures, not what was first published.",
    ]


def test_market_pattern_needs_validated_inputs_and_claim_names_estimated_timing() -> None:
    spec = {"mode": "confirmatory", "expected_sign": "either",
            "validation": {"min_n": 1, "alpha": 1.0, "min_abs_r": 0.0}}
    row = {"r": 0.9, "p": 0.0, "p_adj": 0.0, "n": 100, "ci95": [0.8, 0.95], "insufficient": False,
           "rolling": {"sign_stable": True, "share_same_sign": 1.0}, "trend": {}}
    validated = _finding(spec, row, pit="pit_validated")
    estimated = _finding(spec, row, pit="pit_estimated")
    assert validated["verdict"] == estimated["verdict"]
    assert estimated["market_pattern"] is False
    assert validated["market_pattern"] is (validated["verdict"] == "supported")
    assert _claim({"mode": "confirmatory", "research_claim": "pit_estimated"}) == "validated_estimated_timing"
    assert _claim({"mode": "confirmatory", "research_claim": "pit_validated"}) == "independently_validated"


def test_explore_metadata_shows_both_facts() -> None:
    fields = display_fields(EIA)
    assert fields["availability_basis"] == "estimated" and fields["value_basis"] == "latest_revised"
    assert fields["publication_delay"] == "estimated from the source's usual release schedule"
