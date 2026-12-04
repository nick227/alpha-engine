import sqlite3
from datetime import datetime
import pytest
from app.market_data.simulation_observations import capture, read, CALENDAR


def at(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def rows(session='2026-11-27', price=100):
    return {'SPY': [(session + 'T00:00:00+00:00', price, price + 1, price - 1, price, 1000)]}


def test_reads_do_not_create_schema_or_certify_legacy_rows():
    conn = sqlite3.connect(':memory:')
    assert read(conn, 'SPY', '2026-11-27') is None
    assert conn.execute("select name from sqlite_master").fetchall() == []


def test_completed_early_close_capture_pins_first_revision():
    conn = sqlite3.connect(':memory:')
    args = dict(fetch_started=at('2026-11-27T18:01:00Z'), observed_at=at('2026-11-27T18:02:00Z'))
    assert capture(conn, rows(), **args) == 1
    original = read(conn, 'SPY', '2026-11-27')
    assert original['open'] == '100.000000'
    assert original['adjustmentBasis'] == 'split_dividend_adjusted'
    assert original['complete'] is True
    assert original['observedAt'] == '2026-11-27T18:02:00+00:00'
    assert capture(conn, rows(price=90), **args) == 0
    assert read(conn, 'SPY', '2026-11-27') == original
    assert read(conn, 'SPY', '2026-11-30') is None


@pytest.mark.parametrize('started,observed,session', [
    ('2026-11-27T17:59:00Z', '2026-11-27T18:01:00Z', '2026-11-27'),
    ('2026-11-30T14:29:00Z', '2026-11-30T14:30:00Z', '2026-11-27'),
    ('2026-11-27T18:01:00Z', '2026-11-27T18:02:00Z', '2026-11-25'),
    ('2026-12-01T20:59:00Z', '2026-12-01T21:01:00Z', '2026-12-01'),
    ('2029-01-02T22:00:00Z', '2029-01-02T22:01:00Z', '2029-01-02'),
])
def test_incomplete_old_late_and_unreviewed_sessions_cannot_be_certified(started, observed, session):
    conn = sqlite3.connect(':memory:')
    assert capture(conn, rows(session), fetch_started=at(started), observed_at=at(observed)) == 0
    assert read(conn, 'SPY', session) is None


def test_evidence_creation_rolls_back_with_ingestion_transaction():
    conn = sqlite3.connect(':memory:', isolation_level=None)
    conn.execute('BEGIN IMMEDIATE')
    capture(conn, rows(), fetch_started=at('2026-11-27T18:01:00Z'), observed_at=at('2026-11-27T18:02:00Z'))
    conn.execute('ROLLBACK')
    assert read(conn, 'SPY', '2026-11-27') is None


def test_pinned_calendar_holiday_and_dst_contract():
    sessions = {r[0]: r for r in CALENDAR['sessions']}
    assert '2025-01-09' not in sessions
    assert '2026-11-26' not in sessions
    assert sessions['2026-11-27'][2] == '2026-11-27T18:00:00.000Z'
    assert sessions['2026-07-06'][1] == '2026-07-06T13:30:00.000Z'
