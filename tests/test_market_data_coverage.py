import sqlite3
import pytest
from app.market_data.coverage import replace_coverage, coverage_symbols, observations


def test_persistence_dedup_removal_and_invalid_update(tmp_path):
    path = tmp_path / 'coverage.db'
    conn = sqlite3.connect(path)
    replace_coverage(conn, ['aapl', 'AAPL', 'BRK.B'])
    conn.close()
    conn = sqlite3.connect(path)
    assert coverage_symbols(conn) == ['AAPL', 'BRK-B']
    with pytest.raises(ValueError):
        replace_coverage(conn, ['bad/symbol'])
    assert coverage_symbols(conn) == ['AAPL', 'BRK-B']
    replace_coverage(conn, ['AAPL'])
    assert coverage_symbols(conn) == ['AAPL']
    conn.close()


def test_latest_observation_is_not_old_intraday_bar():
    conn = sqlite3.connect(':memory:')
    conn.execute('CREATE TABLE price_bars (tenant_id, ticker, timestamp, close, timeframe)')
    conn.executemany('INSERT INTO price_bars VALUES (?, ?, ?, ?, ?)', [
        ('default', 'AAPL', '2026-01-01T00:00:00+00:00', 10, '1m'),
        ('default', 'AAPL', '2026-01-02T00:00:00+00:00', 12, '1d'),
    ])
    data = observations(conn, ['AAPL', 'MISSING'])
    assert data[0]['price'] == 12
    assert data[0]['historyBars'] == 1
    assert data[1]['price'] is None
    replace_coverage(conn, [])
    assert conn.execute('SELECT COUNT(*) FROM price_bars').fetchone()[0] == 2
    conn.close()


def test_failed_download_preserves_last_success_and_recovers():
    from app.market_data.coverage import record_ingestion, ingestion_health
    conn = sqlite3.connect(':memory:')
    record_ingestion(conn, ['AAPL'], {'AAPL'})
    success = ingestion_health(conn, 'AAPL')['lastSuccessAt']
    record_ingestion(conn, ['AAPL'], set())
    failed = ingestion_health(conn, 'AAPL')
    assert failed['lastSuccessAt'] == success
    assert failed['lastError'] == 'provider_returned_no_valid_bars'
    record_ingestion(conn, ['AAPL'], {'AAPL'})
    assert ingestion_health(conn, 'AAPL')['lastError'] is None
    conn.close()
