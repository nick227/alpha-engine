"""research-data/v1: read-only inventory, keyset pagination, filters and evidence classification."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

pytest.importorskip("httpx")

from app.internal_read_v1 import research_data as rd


def _seed(path: Path) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE predictions (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, strategy_id TEXT NOT NULL,
            ticker TEXT NOT NULL, timestamp TEXT NOT NULL, horizon TEXT NOT NULL, mode TEXT NOT NULL,
            confidence REAL, feature_snapshot_json TEXT NOT NULL DEFAULT '{}', run_id TEXT);
        CREATE TABLE discovery_candidates (tenant_id TEXT NOT NULL DEFAULT 'default', as_of_date TEXT NOT NULL,
            symbol TEXT NOT NULL, strategy_type TEXT NOT NULL, score REAL NOT NULL, reason TEXT NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL,
            PRIMARY KEY (tenant_id, as_of_date, symbol, strategy_type));
        CREATE TABLE price_bars (tenant_id TEXT NOT NULL, ticker TEXT NOT NULL, timeframe TEXT NOT NULL,
            timestamp TEXT NOT NULL, open REAL, high REAL, low REAL, close REAL, volume REAL,
            PRIMARY KEY (tenant_id, ticker, timeframe, timestamp)) WITHOUT ROWID;
        """
    )
    preds = []
    for i in range(7):
        mode = ["backtest", "discovery", "published", "replay", "backtest", "live", "weird"][i]
        preds.append((f"p{i}", "default", "s1" if i % 2 else "s2", "AAPL" if i < 4 else "MSFT",
                      f"2026-11-{10 + i:02d}T00:00:00+00:00", "7d", mode, 0.5, '{"big": 1}', None))
    # two rows sharing a timestamp to prove the keyset tie-break on id
    preds.append(("p9", "default", "s1", "AAPL", "2026-11-16T00:00:00+00:00", "7d", "backtest", 0.4, "{}", None))
    conn.executemany("INSERT INTO predictions VALUES (?,?,?,?,?,?,?,?,?,?)", preds)
    conn.executemany(
        "INSERT INTO discovery_candidates VALUES (?,?,?,?,?,?,?,?)",
        [
            ("default", "2007-02-27", "AAA", "silent_compounder", 0.9, "r", "{}", "2026-04-12 10:00:00"),
            ("default", "2026-11-19", "BBB", "silent_compounder", 0.8, "r", "{}", "2026-11-20 03:00:00"),
        ],
    )
    conn.executemany(
        "INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)",
        [("default", "SPY", "1d", f"2026-11-{d:02d}", 1, 1, 1, 1, 1) for d in range(1, 6)],
    )
    conn.execute("CREATE TABLE ml_models (model_id TEXT PRIMARY KEY, tenant_id TEXT, horizon TEXT, "
                 "passed_gate INTEGER, created_at TEXT, weights_json TEXT)")
    conn.execute("INSERT INTO ml_models VALUES ('m1','ml_train','7d',1,'2026-04-12 23:08:20','{}')")
    conn.execute("CREATE TABLE research_publications (id TEXT PRIMARY KEY, tenant_id TEXT, strategy_key TEXT, "
                 "market_date TEXT, status TEXT, run_status TEXT, mode TEXT, gates_json TEXT, payload_json TEXT, "
                 "received_at TEXT)")
    conn.execute("INSERT INTO research_publications VALUES ('pub1','default','trend_momentum_v1','2026-11-27',"
                 "'accepted','HEALTHY','live','{}','{}','2026-11-28T22:33:07+00:00')")
    conn.commit()
    conn.close()


@pytest.fixture
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "alpha.db"
    _seed(path)
    monkeypatch.setenv("ALPHA_DB_PATH", str(path))
    rd.clear_inventory_cache()
    return path


@pytest.fixture
def client(db: Path, monkeypatch: pytest.MonkeyPatch):
    from starlette.testclient import TestClient

    monkeypatch.setenv("INTERNAL_READ_INSECURE", "1")
    monkeypatch.delenv("INTERNAL_READ_KEY", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app) as c:
        yield c


def test_catalog_entries_are_well_formed() -> None:
    names = [t.name for t in rd.CATALOG]
    assert len(names) == len(set(names))
    for t in rd.CATALOG:
        assert t.order_key, t.name
        assert set(t.required_filters) <= set(t.filters), t.name
        assert {k for k, _ in t.defaults} <= set(t.filters), t.name
        for col in ("mode", "created_at"):
            if col in t.evidence_sql.replace("'model'", ""):
                assert col in t.evidence_columns, t.name
        if t.date_column:
            assert t.order_key[0] == t.date_column, t.name


def test_inventory_counts_ranges_tenants_and_evidence(db: Path) -> None:
    conn = rd.open_readonly(str(db))
    inv = rd.build_inventory(conn, path=str(db), use_cache=False)
    by = {t["table"]: t for t in inv["tables"]}
    p = by["predictions"]
    assert p["rows"] == 8 and p["tenants"] == {"default": 8}
    assert p["date_range"] == {"min": "2026-11-10T00:00:00+00:00", "max": "2026-11-16T00:00:00+00:00"}
    assert p["evidence"] == {"backtest": 3, "forward": 3, "replay": 1, "unclassified": 1}
    assert by["discovery_candidates"]["evidence"] == {"backtest": 1, "forward": 1}
    # constant evidence must not depend on a `mode` column ('model' contains 'mode')
    assert by["ml_models"]["evidence"] == {"model": 1}
    assert by["strategy_trust"] == {**{k: by["strategy_trust"][k] for k in ("table", "category", "description")},
                                    "present": False}
    assert inv["schema_version"] == "research-data/v1"


def test_connection_is_read_only(db: Path) -> None:
    conn = rd.open_readonly(str(db))
    with pytest.raises(sqlite3.OperationalError):
        conn.execute("DELETE FROM predictions")


def test_keyset_pagination_is_complete_and_stable(db: Path) -> None:
    conn = rd.open_readonly(str(db))
    seen, cursor = [], None
    while True:
        page = rd.query_rows(conn, "predictions", limit=3, cursor=cursor)
        seen += [r["id"] for r in page["items"]]
        if not page["has_more"]:
            break
        cursor = page["next_cursor"]
    assert len(seen) == len(set(seen)) == 8
    assert seen[:2] == ["p9", "p6"]  # newest first, ties broken by id desc


def test_filters_dates_evidence_and_heavy_columns(db: Path) -> None:
    conn = rd.open_readonly(str(db))
    page = rd.query_rows(conn, "predictions", filters={"ticker": "AAPL"}, evidence="backtest")
    assert sorted(r["id"] for r in page["items"]) == ["p0", "p9"]
    assert "feature_snapshot_json" in page["omitted_columns"]
    assert all("feature_snapshot_json" not in r for r in page["items"])
    full = rd.query_rows(conn, "predictions", include_heavy=True, limit=1)
    assert "feature_snapshot_json" in full["items"][0]
    day = rd.query_rows(conn, "predictions", date_from="2026-11-12", date_to="2026-11-13")
    assert sorted(r["id"] for r in day["items"]) == ["p2", "p3"]


@pytest.mark.parametrize(
    "kwargs,status",
    [
        ({"table": "nope"}, 404),
        ({"table": "strategy_trust"}, 404),
        ({"table": "predictions", "filters": {"secret": "x"}}, 422),
        ({"table": "predictions", "limit": 0}, 422),
        ({"table": "predictions", "limit": rd.MAX_LIMIT + 1}, 422),
        ({"table": "predictions", "cursor": "not-a-cursor"}, 422),
        ({"table": "predictions", "evidence": "made_up"}, 422),
        ({"table": "price_bars"}, 422),  # ticker is required on the 1M+ row table
    ],
)
def test_rejects_bad_requests(db: Path, kwargs: dict, status: int) -> None:
    conn = rd.open_readonly(str(db))
    table = kwargs.pop("table")
    with pytest.raises(rd.ResearchDataError) as err:
        rd.query_rows(conn, table, **kwargs)
    assert err.value.status == status


def test_http_routes(client, db: Path) -> None:
    r = client.get("/api/research-data/tables/price_bars", params={"ticker": "SPY", "limit": 2})
    assert r.status_code == 200, r.text
    body = r.json()
    assert [b["timestamp"] for b in body["items"]] == ["2026-11-05", "2026-11-04"]
    r2 = client.get("/api/research-data/tables/price_bars",
                    params={"ticker": "SPY", "limit": 2, "cursor": body["next_cursor"]})
    assert [b["timestamp"] for b in r2.json()["items"]] == ["2026-11-03", "2026-11-02"]
    assert client.get("/api/research-data/tables/price_bars").status_code == 422
    assert r.json()["filters"] == {"tenant_id": "default", "timeframe": "1d", "ticker": "SPY"}
    assert client.get("/api/research-data/tables/price_bars",
                      params={"ticker": "SPY", "timeframe": "1m"}).json()["count"] == 0
    assert client.get("/api/research-data/tables/predictions", params={"bogus": "1"}).status_code == 422
    inv = client.get("/api/research-data/inventory").json()
    assert inv["cached"] is False and client.get("/api/research-data/inventory").json()["cached"] is True
    assert client.get("/api/research-data/catalog").json()["max_limit"] == rd.MAX_LIMIT


def test_process_status_reads_volume_files(client, db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALPHA_PIPELINE_ENABLED", "false")
    (db.parent / "live-bars-status.json").write_text(json.dumps({"state": "succeeded", "market_date": "2026-11-27"}))
    (db.parent / ".cutover_state.json").write_text(json.dumps({"state": "COMPLETED", "history": [1, 2]}))
    body = client.get("/api/research-data/processes").json()
    assert body["flags"]["ALPHA_PIPELINE_ENABLED"] == "false"
    assert body["live_bars"]["market_date"] == "2026-11-27"
    assert body["compact_cutover"]["state"] == "COMPLETED" and "history" not in body["compact_cutover"]
    assert body["research_publisher"]["strategy_key"] == "trend_momentum_v1"
    assert body["storage"]["free_mb"] > 0
