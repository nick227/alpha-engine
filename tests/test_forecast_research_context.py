"""Research consumers must not see forecasts or outcome labels unavailable at their cutoff."""
import sqlite3

import pytest

from app.forecast.price_range import DDL, METHOD
from app.internal_read_v1.research_console.forecasts import build_forecasts


def database():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(DDL)
    return conn


def add(conn, symbol="AAPL", session="2026-11-24", created="2026-11-24T22:00:00Z",
        evaluated=None, realized=None, experimental='{"claim":"DO_NOT_EXPOSE"}'):
    conn.execute("""INSERT INTO price_range_forecasts
        (ticker, feature_session, horizon_sessions, method, run_id, created_at, close,
         sigma_daily, lower80, lower50, median, upper50, upper80, z_quantiles_json, calibration_n,
         evaluated_at, realized_session, realized_close, inside80, inside50, experimental_json)
        VALUES (?, ?, 5, ?, 'run', ?, 100, .02, 90, 95, 101, 105, 110, '[]', 100,
                ?, ?, 103, 1, 1, ?)""", (symbol, session, METHOD, created, evaluated, realized, experimental))


def test_cutoff_excludes_future_backfills_and_outcomes_without_recomputing():
    conn = database()
    add(conn, evaluated="2026-11-30T22:00:00Z", realized="2026-11-30")
    add(conn, session="2026-11-25", created="2026-11-25T23:00:00Z")
    add(conn, symbol="MSFT", created="2026-11-26T22:00:00Z")  # backfill for an older feature date
    body = build_forecasts(conn, as_of="2026-11-25T22:00:00Z")
    assert body["latest"]["total"] == 1
    row = body["latest"]["rows"][0]
    assert (row["ticker"], row["feature_session"]) == ("AAPL", "2026-11-24")
    assert row["lower80"] == 90 and row["upper80"] == 110
    assert row["outcome"] is None and row["experimental_direction"] is None
    assert body["history"] is None and body["research_lab"] is None
    assert body["calibration"]["forward"] == []
    assert "DO_NOT_EXPOSE" not in str(body)


def test_calibration_includes_only_outcomes_observed_by_cutoff():
    conn = database()
    add(conn, session="2026-11-10", created="2026-11-10T22:00:00Z",
        evaluated="2026-11-18T22:00:00Z", realized="2026-11-17")
    add(conn, session="2026-11-11", created="2026-11-11T22:00:00Z",
        evaluated="2026-11-26T22:00:00Z", realized="2026-11-18")
    for run, computed in [('old', '2026-11-20T22:00:00Z'), ('future', '2026-11-26T22:00:00Z')]:
        conn.execute("""INSERT INTO price_range_calibration VALUES
            (?, ?, 5, ?, '2026-11-19', '2026-01-01', '2026-11-19', 40, 400,
             .8, .5, .7, .9, .2, .1)""", (run, METHOD, computed))
    body = build_forecasts(conn, as_of="2026-11-25T22:00:00Z", ticker="AAPL")
    assert body["calibration"]["forward"][0]["forecasts"] == 1
    assert body["calibration"]["historical_simulation"][0]["computed_at"] == '2026-11-20T22:00:00Z'


@pytest.mark.parametrize("cutoff", ["2026-11-25", "2026-11-25T22:00:00", "invalid"])
def test_ambiguous_cutoff_is_unavailable(cutoff):
    conn = database()
    add(conn)
    body = build_forecasts(conn, as_of=cutoff)
    assert body["dataset_status"] == "unavailable"
    assert body["reason"] == "explicit_timezone_cutoff_required"


def test_missing_data_and_timezone_normalization():
    conn = database()
    add(conn)
    assert build_forecasts(conn, as_of="2026-11-24T16:00:00-06:00")["latest"]["total"] == 1
    assert build_forecasts(conn, as_of="2026-11-20T22:00:00Z")["latest"]["total"] == 0
    missing = sqlite3.connect(":memory:")
    missing.row_factory = sqlite3.Row
    assert build_forecasts(missing, as_of="2026-11-25T22:00:00Z")["dataset_status"] == "unavailable"
