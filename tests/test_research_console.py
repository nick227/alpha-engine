"""research-console-read-v1 readers against an isolated sqlite database."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone

from app.discovery.strategies.registry import STRATEGIES
from app.internal_read_v1.research_console.discovery import DISCOVERY_STRATEGIES, build_discovery
from app.internal_read_v1.research_console.events import build_events
from app.internal_read_v1.research_console.foundation import build_foundation
from app.internal_read_v1.research_console.market import build_market
from app.internal_read_v1.research_console.ml import build_ml


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE price_bars (
          tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT,
          open REAL, high REAL, low REAL, close REAL, volume REAL
        );
        CREATE TABLE loop_heartbeats (
          id TEXT, tenant_id TEXT, loop_type TEXT, status TEXT, notes TEXT, created_at TEXT
        );
        CREATE TABLE discovery_candidates (
          tenant_id TEXT, as_of_date TEXT, symbol TEXT, strategy_type TEXT,
          score REAL, reason TEXT, metadata_json TEXT, created_at TEXT
        );
        CREATE TABLE raw_events (
          id TEXT, tenant_id TEXT, timestamp TEXT, source TEXT, text TEXT, tickers_json TEXT, metadata_json TEXT
        );
        CREATE TABLE scored_events (
          id TEXT, tenant_id TEXT, raw_event_id TEXT, primary_ticker TEXT, category TEXT,
          materiality REAL, direction TEXT, confidence REAL, company_relevance REAL,
          concept_tags_json TEXT, explanation_terms_json TEXT, scorer_version TEXT, taxonomy_version TEXT
        );
        CREATE TABLE mra_outcomes (
          id TEXT, tenant_id TEXT, scored_event_id TEXT, return_1m REAL, return_5m REAL,
          return_15m REAL, return_1h REAL, volume_ratio REAL, vwap_distance REAL,
          range_expansion REAL, continuation_slope REAL, pullback_depth REAL, mra_score REAL,
          market_context_json TEXT
        );
        CREATE TABLE ml_models (
          model_id TEXT, tenant_id TEXT, horizon TEXT, train_start TEXT, train_end TEXT,
          weights_json TEXT, scaler_json TEXT, clip_params_json TEXT, feature_importance_json TEXT,
          baseline_accuracy REAL, model_accuracy REAL, ic_score REAL, avg_return REAL, win_rate REAL,
          train_rows INTEGER, feature_coverage_used REAL, score_std REAL, passed_gate INTEGER, created_at TEXT
        );
        """
    )
    return conn


def test_discovery_names_match_registry():
    assert tuple(STRATEGIES) == DISCOVERY_STRATEGIES


def test_empty_foundation_marks_missing_tables_and_hides_infrastructure():
    payload = build_foundation(_conn(), tenant_id="default", admin=False)
    by_name = {row["name"]: row for row in payload["tables"]}
    assert by_name["predictions"]["dataset_status"] == "unavailable"
    assert by_name["price_bars"]["dataset_status"] == "empty"
    assert payload["heartbeats"]["rows"][0]["dataset_status"] == "inactive"
    assert "notes" not in payload["heartbeats"]["rows"][0]
    assert payload["infrastructure"] is None


def test_admin_foundation_includes_infrastructure_and_heartbeat_notes():
    conn = _conn()
    conn.execute(
        "INSERT INTO loop_heartbeats VALUES ('1','default','live','ok','db=/secret/alpha.db', ?)",
        (datetime.now(timezone.utc).isoformat(),),
    )
    payload = build_foundation(conn, tenant_id="default", admin=True)
    live = next(row for row in payload["heartbeats"]["rows"] if row["loop_type"] == "live")
    assert live["notes"] == "db=/secret/alpha.db"
    assert live["dataset_status"] == "current"
    assert "database_path" in payload["infrastructure"]
    hidden = build_foundation(conn, tenant_id="default", admin=False)
    assert hidden["infrastructure"] is None
    assert "notes" not in hidden["heartbeats"]["rows"][0]


def test_market_stale_bar_and_discovery_candidates():
    conn = _conn()
    old = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    conn.execute(
        "INSERT INTO price_bars VALUES ('default','AAPL','1d', ?, 1, 2, 0.5, 1.5, 10)",
        (old,),
    )
    market = build_market(conn, tenant_id="default")
    assert market["selected_ticker"] == "AAPL"
    assert market["prices"]["dataset_status"] == "stale"
    assert market["bars"]["rows"][0]["close"] == 1.5
    conn.execute(
        """
        INSERT INTO discovery_candidates VALUES
        ('default','2020-01-02','MSFT','silent_compounder',0.91,'steady','{"drivers":["vol"]}', '2020-01-02')
        """
    )
    discovery = build_discovery(conn, tenant_id="default")
    assert [row["strategy_type"] for row in discovery["strategies"]["rows"][:7]] == list(DISCOVERY_STRATEGIES)
    compounder = next(row for row in discovery["strategies"]["rows"] if row["strategy_type"] == "silent_compounder")
    assert compounder["dataset_status"] == "stale"
    assert compounder["candidate_count"] == 1
    assert discovery["candidates"]["rows"][0]["metadata_json"]["drivers"] == ["vol"]
    empty = next(row for row in discovery["strategies"]["rows"] if row["strategy_type"] == "sniper_coil")
    assert empty["dataset_status"] == "empty"


def test_event_relationship_and_inactive_model():
    conn = _conn()
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO raw_events VALUES ('raw1','default',?,'filing','text','[\"NVDA\"]','{}')",
        (now,),
    )
    conn.execute(
        """
        INSERT INTO scored_events VALUES
        ('scored1','default','raw1','NVDA','earnings',0.8,'up',0.7,0.9,'[]','[]','s1','t1')
        """
    )
    conn.execute(
        """
        INSERT INTO mra_outcomes VALUES
        ('mra1','default','scored1',0.1,0.2,0.3,0.4,1.2,0.01,1.1,0.2,0.05,0.66,'{}')
        """
    )
    events = build_events(conn, tenant_id="default")
    assert events["raw_events"]["dataset_status"] == "current"
    assert events["scored_events"]["rows"][0]["raw_event_id"] == "raw1"
    assert events["mra_outcomes"]["rows"][0]["scored_event_id"] == "scored1"
    assert events["mra_outcomes"]["rows"][0]["primary_ticker"] == "NVDA"
    conn.execute(
        """
        INSERT INTO ml_models VALUES
        ('m1','default','5d','2020-01-01','2020-06-01','{"mom":0.2}','SECRET','SECRET','{"mom":0.4}',
         0.5,0.52,0.01,0.01,0.5,100,0.9,0.01,0,?)
        """,
        (now,),
    )
    models = build_ml(conn, tenant_id="default")
    row = models["models"]["rows"][0]
    assert models["models"]["dataset_status"] == "inactive"
    assert row["operational_status"] == "inactive"
    assert row["weights_json"] == {"mom": 0.2}
    assert "scaler_json" not in row
    assert "clip_params_json" not in row
