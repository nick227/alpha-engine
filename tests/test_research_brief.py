"""The research brief reports stored conclusions and does not invent a price forecast."""

import json
import sqlite3

from app.internal_read_v1.research_console.brief import build_brief


def _conn():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    return conn


def test_missing_tables_stay_unavailable():
    brief = build_brief(_conn(), tenant_id="default")
    assert brief["publication"]["dataset_status"] == "unavailable"
    assert brief["publication"]["calls"] == []
    assert brief["publication"]["verdict"] == "not_evaluated"
    assert brief["discovery"]["dataset_status"] == "unavailable"
    assert brief["scores"]["dataset_status"] == "unavailable"


def test_publication_ranks_calls_and_omits_an_unset_predicted_return():
    conn = _conn()
    conn.executescript(
        """
        CREATE TABLE research_publications (
            id TEXT, tenant_id TEXT, market_date TEXT, status TEXT, run_status TEXT,
            strategy_key TEXT, gates_json TEXT, received_at TEXT
        );
        CREATE TABLE predictions (
            id TEXT, tenant_id TEXT, scored_event_id TEXT, ticker TEXT, prediction TEXT,
            confidence REAL, horizon TEXT, entry_price REAL, predicted_return REAL,
            feature_snapshot_json TEXT, ranking_context_json TEXT
        );
        CREATE TABLE discovery_stats (
            tenant_id TEXT, computed_at TEXT, horizon_days INT, group_type TEXT,
            group_value TEXT, n INT, win_rate REAL, avg_return REAL
        );
        """
    )
    gates = [{
        "gate": "edge_over_baseline",
        "detail": {
            "holdoutPrecision": 0.476898,
            "baselineRate": 0.487302,
            "edgeOverBaseline": False,
            "genuineOutOfSample": False,
        },
    }]
    context = {"evaluation": {"holdout": {"signals": 606, "samples": 1260, "start": "2026-05-22", "end": "2026-11-19"}}}
    conn.execute(
        "INSERT INTO research_publications VALUES ('pub', 'default', '2026-11-27', 'accepted', 'HEALTHY', 'trend_momentum_v1', ?, '2026-11-28T22:33:07+00:00')",
        (json.dumps(gates),),
    )
    for ticker, momentum, predicted in (("MSFT", 0.01, 0), ("NVDA", 0.08, 0.04)):
        conn.execute(
            "INSERT INTO predictions VALUES (?, 'default', 'pub', ?, 'BUY', 0.476898, '5d', 100, ?, ?, ?)",
            (ticker, ticker, predicted, json.dumps({"momentum20": momentum}), json.dumps(context)),
        )
    conn.execute(
        "INSERT INTO discovery_stats VALUES ('default', '2026-11-19 15:04:08', 20, 'candidate_strategy', 'old', 4, 0.9, 0.2)"
    )
    conn.execute(
        "INSERT INTO discovery_stats VALUES ('default', '2026-11-19 15:04:08', 5, 'candidate_strategy', 'silent_compounder', 32, 0.21875, -0.023)"
    )
    conn.commit()

    brief = build_brief(conn, tenant_id="default")
    publication = brief["publication"]
    assert publication["direction"] == "BUY"
    assert publication["horizon"] == "5d"
    assert publication["confidence"] == 0.476898
    assert publication["verdict"] == "no_proven_edge"
    assert publication["holdout"]["signals"] == 606
    assert publication["holdout"]["baseline_rate"] == 0.487302
    assert [call["ticker"] for call in publication["calls"]] == ["NVDA", "MSFT"]
    assert publication["calls"][0]["predicted_return"] == 0.04
    assert publication["calls"][1]["predicted_return"] is None
    assert publication["calls"][0]["momentum"] == 0.08
    assert brief["discovery"]["horizon_days"] == 5
    assert brief["discovery"]["rows"][0]["strategy"] == "silent_compounder"
