"""Canonical security identity and coverage (alpha-engine-securities/v1)."""
from __future__ import annotations

import sqlite3

import pytest

from app.securities import registry as SR


def test_aliases_resolve_to_one_canonical_symbol():
    for spelling in ("BRK-B", "brk.b", "BRK/B", "BRKB", " brkb "):
        assert SR.canonical(spelling) == "BRK-B"
    assert SR.canonical("BF.B") == "BF-B"
    # Index, future and FX symbols keep their punctuation; share classes stay separate securities.
    assert SR.canonical("^vix") == "^VIX" and SR.canonical("DX-Y.NYB") == "DX-Y.NYB" and SR.canonical("CL=F") == "CL=F"
    assert SR.canonical("GOOG") == "GOOG" and SR.canonical("GOOGL") == "GOOGL"
    assert SR.canonical("") is None and SR.canonical("drop table") is None


def test_identity_config_has_no_duplicate_identities():
    cfg = SR.identity_config()
    aliases = [a.upper() for v in cfg["aliases"].values() for a in v]
    assert len(aliases) == len(set(aliases)), "an alias maps to two securities"
    canon = set(cfg["kinds"]) | set(cfg["companies"])
    assert not set(aliases) & canon, "an alias is also listed as its own security"
    assert not set(cfg["kinds"]) & set(cfg["companies"]), "a security has two kinds"
    from app.research import fundamentals as FN

    assert not set(cfg["companies"]) & set(FN.COMPANY_METADATA), "company identity defined twice"
    sectors = {v["sector"] for v in FN.COMPANY_METADATA.values()}
    assert {v["sector"] for v in cfg["companies"].values()} <= sectors, "non-GICS sector name"


def test_every_monitored_list_symbol_has_canonical_identity():
    """Core, live and macro-tier symbols all have a name and a known kind."""
    import yaml

    from app.market_data.coverage import core_symbols
    from app.research import fundamentals as FN
    from app.research_publication.live_universe import live_universe

    cfg = SR.identity_config()
    macro = yaml.safe_load(open("config/market_data.yaml"))["tiers"]["macro"]["symbols"]
    named = set(cfg["kinds"]) | set(cfg["companies"]) | set(FN.COMPANY_METADATA)
    missing = sorted(s for s in set(core_symbols()) | set(live_universe()) | set(macro) if SR.canonical(s) not in named)
    assert not missing, missing


def _db(tmp_path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(tmp_path / "alpha.db"))
    conn.executescript("""
    CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, high REAL, low REAL,
        close REAL, volume REAL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp));
    CREATE TABLE ticker_metadata (ticker TEXT, source TEXT, asset_type TEXT, description TEXT, loaded_at TEXT);
    CREATE TABLE price_range_forecasts (ticker TEXT, feature_session TEXT, horizon_sessions INTEGER, method TEXT, run_id TEXT);
    CREATE TABLE simulation_observations_v1 (symbol TEXT, session TEXT, model_version TEXT, evidence_json TEXT);
    CREATE TABLE market_data_coverage (ticker TEXT PRIMARY KEY, requested_at TEXT);
    """)
    days = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]
    for d in days:
        for t in ("SPY", "QQQ", "AAPL", "BRK-B"):
            conn.execute("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, 1, 1, 1, 100, 1)", (t, d + "T00:00:00"))
    conn.execute("INSERT INTO price_bars VALUES ('default', 'ZZZZ', '1d', '2026-11-20T00:00:00', 1, 1, 1, 7, 1)")
    conn.execute("INSERT INTO ticker_metadata VALUES ('ZZZZ', 'yfinance', 'equity', '', '')")
    conn.execute("INSERT INTO price_range_forecasts VALUES ('AAPL', '2026-12-04', 5, 'price_range/v2', 'r')")
    conn.execute("INSERT INTO price_range_forecasts VALUES ('SPY', '2026-12-04', 5, 'price_range/v2-etf-shadow/v1', 'r-shadow')")
    conn.execute("INSERT INTO simulation_observations_v1 VALUES ('AAPL', '2026-12-04', 'daily_session_v1', '{}')")
    conn.execute("INSERT INTO market_data_coverage VALUES ('BRK-B', 'x')")
    conn.commit()
    return conn


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    SR.clear_cache()
    monkeypatch.setattr(SR, "_tiers", lambda c: {"SPY": "macro", "QQQ": "macro", "AAPL": "active", "BRK-B": "coverage"})
    monkeypatch.setattr(SR, "_live", lambda: {"SPY", "AAPL"})
    monkeypatch.setattr(SR, "_core", lambda: {"SPY", "QQQ", "AAPL", "BRK-B"})
    c = _db(tmp_path)
    yield c
    c.close()
    SR.clear_cache()


def test_coverage_record_for_a_company(conn):
    r = SR.get_security(conn, "aapl")
    assert r["contract"] == "alpha-engine-securities/v1" and r["symbol"] == "AAPL" and r["kind"] == "company"
    assert r["identity_source"] == "fundamentals" and r["name"]
    assert r["history"] == {"first_session": "2026-12-01", "last_session": "2026-12-04", "bars": 4,
                            "sessions_behind": 0, "current": True}
    assert r["latest_observation"] == {"session": "2026-12-04", "close": 100.0}
    assert r["calculations"]["price_range"]["production"]["method"] == "price_range/v2"
    assert r["calculations"]["simulation_observation"] == "2026-12-04"
    assert r["monitoring"] == {"monitored": True, "tier": "active", "live_bars": True, "subscription": False, "core": True}
    assert r["fundamentals"]["available"] is True and r["directory"] == {"listed": True, "reason": "fundamentals"}


def test_etf_shadow_range_is_not_production(conn):
    r = SR.get_security(conn, "SPY")
    assert r["kind"] == "etf" and r["calculations"]["price_range"]["production"] is None
    assert r["calculations"]["price_range"]["methods"][0]["status"] == "shadow"
    assert r["directory"]["listed"] is True and r["research"]["dossier"] is False


def test_alias_lookup_and_flags_are_independent(conn):
    r = SR.get_security(conn, "BRKB")
    assert r["symbol"] == "BRK-B" and r["resolved_from_alias"] is True and "BRKB" in r["aliases"]
    assert r["monitoring"]["subscription"] is True and r["directory"]["listed"] is True


def test_observed_scope_adds_unknown_symbols_without_listing_them(conn):
    reg = SR.list_securities(conn)
    assert "ZZZZ" not in {r["symbol"] for r in reg["securities"]}
    obs = SR.list_securities(conn, scope="observed", q="ZZZZ")
    z = obs["securities"][0]
    assert z["kind"] == "company" and z["identity_source"] == "ticker_metadata" and z["name"] is None
    assert z["directory"] == {"listed": False, "reason": "no identity or research coverage"}
    assert z["monitoring"]["monitored"] is False and z["history"]["current"] is False


def test_summary_and_filters(conn):
    out = SR.list_securities(conn, kind="etf", limit=500)
    assert out["total"] == len([r for r in out["securities"]]) and all(r["kind"] == "etf" for r in out["securities"])
    s = out["summary"]
    assert s["securities"] >= 4 and s["by_kind"]["etf"] >= 2 and s["live_bars"] == 2
    assert SR.list_securities(conn, q="BRKB")["securities"][0]["symbol"] == "BRK-B"
    indices = SR.list_securities(conn, kind="index", limit=500)["securities"]
    assert indices and all(r["directory"]["listed"] is False for r in indices)


def test_endpoints(tmp_path, monkeypatch):
    pytest.importorskip("httpx")
    from starlette.testclient import TestClient

    c = _db(tmp_path)
    c.close()
    SR.clear_cache()
    monkeypatch.setenv("ALPHA_DB_PATH", str(tmp_path / "alpha.db"))
    monkeypatch.setenv("INTERNAL_READ_INSECURE", "1")
    monkeypatch.delenv("INTERNAL_READ_KEY", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app) as client:
        body = client.get("/api/securities?limit=5").json()
        assert body["contract"] == "alpha-engine-securities/v1" and body["limit"] == 5
        assert client.get("/api/securities/BRK.B").json()["symbol"] == "BRK-B"
        assert client.get("/api/securities/NOPE").status_code == 404
        assert client.get("/api/securities?scope=all").status_code == 422
        assert client.get("/api/securities?kind=bond").status_code == 422
        stocks = client.get("/api/research/stocks").json()
        assert all("kind" in e for e in stocks["stocks"]) and "by_kind" in stocks["summary"]
    SR.clear_cache()
