from datetime import date, datetime, timedelta, timezone
import sqlite3
from types import SimpleNamespace

import pandas as pd
import pytest

from app.core.price_context import build_price_context_for_event_with_resolution
from app.internal_read_v1.market_research import build_market_research


def bars():
    start = date(2026, 1, 1)
    return [[(start + timedelta(days=i)).isoformat(), 100+i, 102+i, 99+i, 101+i, 1000+i]
            for i in range(240)]


def test_reuses_existing_metrics_and_excludes_future_labels():
    rows = bars()
    session = rows[-1][0]
    received = []
    def loader(conn, symbols, count, until):
        received.append((symbols, count, until))
        return {s: rows + [['2099-01-01', 900, 902, 899, 901, 1000]] for s in symbols}
    result = build_market_research(None, ticker='AAPL', session=session, bars_loader=loader)
    frame = pd.DataFrame(rows, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
    expected = build_price_context_for_event_with_resolution(ticker_bars=frame,
        event_ts=datetime.fromisoformat(session + 'T23:59:59.999999+00:00'), timeframe='1d',
        horizons_minutes=(1440, 10080, 43200))
    assert result['metrics']['return_30d'] == expected['return_30d']
    assert result['metrics']['realized_volatility'] == expected['realized_volatility']
    assert result['relativeReturns']['rel_return_30d_vs_SPY'] == pytest.approx(0)
    assert result['regime']['asOf'] == session
    assert result['observedSessions']['AAPL']['count'] == 240
    assert 'future_return' not in str(result)
    assert 'max_drawdown' not in result['metrics']  # shared coarse builder has a placeholder
    assert received[0][1:] == (260, session)


def test_missing_benchmark_does_not_invent_relative_strength():
    rows = bars()
    result = build_market_research(None, ticker='AAPL', session=rows[-1][0],
        bars_loader=lambda *args, **kw: {'AAPL': rows})
    assert result['status'] == 'available'
    assert result['benchmarks'] == {} and result['relativeReturns'] == {}
    assert 'SPY' in result['unavailableSymbols']


@pytest.mark.parametrize('change', ['stale', 'short', 'duplicate', 'invalid'])
def test_bad_or_insufficient_target_data_is_unavailable(change):
    rows = bars()
    session = rows[-1][0]
    if change == 'stale': rows = rows[:-1]
    if change == 'short': rows = rows[-10:]
    if change == 'duplicate': rows.insert(0, rows[0])
    if change == 'invalid': rows[-1][4] = -1
    result = build_market_research(None, ticker='AAPL', session=session,
        bars_loader=lambda *args, **kw: {'AAPL': rows})
    assert result['status'] == 'unavailable'
    assert 'metrics' not in result


def test_insufficient_thirty_day_history_is_absent_not_zero():
    rows = bars()[-21:]
    result = build_market_research(None, ticker='AAPL', session=rows[-1][0],
        bars_loader=lambda *args, **kw: {'AAPL': rows})
    assert 'return_30d' not in result['metrics']
    assert result['regime'] is None


def test_http_read_validates_scope_and_serves_existing_calculator(monkeypatch):
    from fastapi import FastAPI
    from starlette.testclient import TestClient
    from app.internal_read_v1 import api_routes

    conn = sqlite3.connect(':memory:', check_same_thread=False)
    conn.execute('CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, '
                 'open REAL, high REAL, low REAL, close REAL, volume REAL)')
    rows = [r for r in bars() if date.fromisoformat(r[0]).weekday() < 5]
    for symbol in ['AAPL', 'SPY']:
        conn.executemany('INSERT INTO price_bars VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                         [('default', symbol, '1d', r[0] + 'T00:00:00+00:00', *r[1:]) for r in rows])
    conn.commit()
    monkeypatch.setenv('ALPHA_LIVE_UNIVERSE', 'AAPL,SPY')
    monkeypatch.setattr(api_routes, '_svc', lambda req: SimpleNamespace(store=SimpleNamespace(conn=conn)))
    app = FastAPI()
    app.include_router(api_routes.router)
    with TestClient(app) as client:
        response = client.get('/api/market/research-context', params={'ticker': 'AAPL', 'session': rows[-1][0]})
        assert response.status_code == 200
        assert response.json()['contract'] == 'alpha-engine-market-research/v1.2'
        assert response.json()['metrics']['entry_price'] == rows[-1][4]
        assert client.get('/api/market/research-context', params={'ticker': 'AAPL', 'session': 'invalid'}).status_code == 422
        assert client.get('/api/market/research-context', params={'ticker': 'UNKNOWN', 'session': rows[-1][0]}).status_code == 404
    conn.close()
