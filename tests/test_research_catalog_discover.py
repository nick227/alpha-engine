"""Catalog eligibility, result contracts, Discover exclusions and private isolation."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from app.research import correlation as C
from app.research.catalog_eligibility import classify, inventory
from app.research.correlation_spec import SPECS, load
from app.research.dataset_adapter import DatasetSpec
from app.research.result_contract import CONTRACT, from_compare, from_discover, from_event
from app.research import warehouse as WH
from app.research.warehouse import DB, connect


def _register(conn, dataset_id: str, **kw) -> None:
    spec = DatasetSpec(dataset_id=dataset_id, kind="observation", knowable=kw.get("knowable", "session_close"),
                       frequency=kw.get("frequency", "daily"), aggregation="last",
                       default_transform=kw.get("transform", "diff"), visibility=kw.get("visibility", "catalog"),
                       owner_id=kw.get("owner_id", ""), source_kind="warehouse")
    WH.upsert_dataset(conn, spec.as_row())


def test_result_contract_distinguishes_claim_levels() -> None:
    compare = {
        "id": "c1", "mode": "confirmatory", "research_claim": "pit_validated",
        "research_period": {"start": "2018-01-01", "end": "2019-12-31"},
        "left": {"dataset_id": "alfred:DCOILWTICO"}, "right": {"dataset_id": "etf:XLE"},
        "findings": [{"method": "pearson", "lag": 0, "r": 0.16, "n": 654, "direction": "direct",
                      "ci95": [0.07, 0.29], "p": 0.01, "p_adj": 0.05, "adjust": "holm",
                      "rolling": {"sign_share": 0.99}, "verdict": "not_supported"}],
        "finding_sha256": "abc",
    }
    result = from_compare(compare, chart={"dates": ["2018-01-02"], "left": [0.1], "right": [0.2]})
    assert result["contract"] == CONTRACT
    assert result["claim_level"] == "independently_validated"
    assert result["relationships"][0]["left_name"] == "WTI crude oil price"
    assert result["relationships"][0]["direction"] == "move together"
    desc = dict(compare)
    desc["research_claim"] = "descriptive_only"
    desc["mode"] = "exploratory"
    assert from_compare(desc)["claim_level"] == "descriptive"
    disc = from_discover({"id": "d1", "mode": "exploratory", "left": {"dataset_id": "etf:SPY"},
                          "associations": [], "finding_sha256": "x"})
    assert disc["claim_level"] == "exploratory"
    event = from_event({"study_id": "wti_shock_v1", "finding_sha256": "e",
                        "findings": [{"hypothesis_id": "wti_up", "asset": "XLE", "horizon": 5,
                                      "effect": -0.01, "n_independent": 20, "ci95": [-0.02, 0.01],
                                      "p": 0.4, "p_holm": 0.8, "verdict": "not_supported",
                                      "split_half_same_sign": True, "independent_sessions": ["2012-01-03"],
                                      "contradictions": []}],
                        "verdict_counts": {"not_supported": 1}})
    assert event["kind"] == "event_analysis"
    assert event["relationships"][0]["validation_status"] == "not_supported"


def test_live_catalog_excludes_short_and_unmapped_series() -> None:
    if not DB.exists():
        return
    conn = connect(DB)
    inv = inventory(conn, start="2015-07-01", end="2023-11-30", lock_from="2023-12-01",
                    entities={"wiki_pageviews": "XOM", "apewisdom_mentions": "XOM"})
    reasons = {r["dataset_id"]: r["reason"] for r in inv["excluded"]}
    assert reasons["alfred:BAMLC0A0CM"] == "insufficient_coverage"
    assert reasons["apewisdom_mentions"] == "insufficient_coverage"
    assert reasons["sec_edgar_xbrl"] == "series_not_mapped"
    eligible = {r["dataset_id"] for r in inv["eligible"]}
    assert "alfred:DCOILWTICO" in eligible and "etf:XLE" in eligible and "wiki_pageviews" in eligible
    conn.close()


def test_discover_keeps_failed_pairs_and_hides_private_from_other_owners(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("app.research.owner_store.PRIVATE_ROOT", tmp_path / "private")
    dates = [d.date().isoformat() for d in pd.bdate_range("2018-01-01", periods=80)]
    db = tmp_path / "obs.db"
    conn = WH.connect(db)
    rng = np.random.default_rng(3)
    for ds in ("synth:a", "synth:b", "synth:short"):
        _register(conn, ds)
    WH.write_observations(conn, [("synth:a", "", d, d, float(v), d, "{}")
                                 for d, v in zip(dates, rng.normal(size=len(dates)).cumsum())])
    WH.write_observations(conn, [("synth:b", "", d, d, float(v), d, "{}")
                                 for d, v in zip(dates, rng.normal(size=len(dates)).cumsum())])
    WH.write_observations(conn, [("synth:short", "", d, d, 1.0, d, "{}") for d in dates[:5]])
    conn.commit()
    conn.close()
    spec = yaml.safe_load((SPECS / "synthetic_discover_v1.yaml").read_text())
    spec["id"] = "excl_v1"
    spec["left"] = {"dataset_id": "synth:a", "transform": "diff"}
    spec["collection"] = [
        {"dataset_id": "synth:b", "transform": "diff"},
        {"dataset_id": "synth:short", "transform": "diff"},
        {"dataset_id": "synth:missing", "transform": "diff"},
    ]
    spec["research_period"] = {"start": dates[0], "end": dates[-10]}
    spec["holdout"] = {"lock_from": dates[-9], "access": "forbidden"}
    payload = C.discover(spec, warehouse=db, out_dir=tmp_path / "disc", exposure_path=tmp_path / "e.json")
    assert payload["associations"]
    assert any(a["verdict"] in {"exploratory", "insufficient_sample"} for a in payload["associations"])
    reasons = {r["dataset_id"] for r in payload["excluded"]}
    assert "synth:missing" in reasons
    result = (tmp_path / "disc" / "result.json").read_text()
    assert "research_result/v1" in result
    rec = WH.get_dataset(WH.connect(db), "synth:a")
    assert classify(WH.connect(db), rec, start=dates[0], end=dates[-1], lock_from=dates[-9])["eligible"] is True
