"""Research market data: tiered refresh, storage budget, FRED persistence, freshness gate."""
from __future__ import annotations

import copy
import sqlite3
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pytest

from app.jobs import market_data as job
from app.market_data import config as mconf
from app.market_data import fred as fred_store
from app.market_data.freshness import StaleDataError, build_report, require_fresh

TODAY = date(2026, 11, 30)  # Monday


def _sessions(start: date, end: date, skip: set[date] = frozenset()) -> list[date]:
    out, d = [], start
    while d <= end:
        if d.weekday() < 5 and d not in skip:
            out.append(d)
        d += timedelta(days=1)
    return out


def _bar(d: date, px: float = 100.0, vol: float = 1e6) -> tuple:
    return (f"{d.isoformat()}T00:00:00+00:00", px, px, px, px, vol)


def _db(tmp_path: Path) -> str:
    path = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE price_bars (tenant_id TEXT NOT NULL, ticker TEXT NOT NULL, timeframe TEXT NOT NULL, "
                 "timestamp TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, "
                 "close REAL NOT NULL, volume REAL NOT NULL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp)) "
                 "WITHOUT ROWID")
    conn.commit()
    conn.close()
    return path


def _seed(path: str, ticker: str, days: list[date], px: float = 100.0, vol: float = 1e6) -> None:
    conn = sqlite3.connect(path)
    conn.executemany("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, ?, ?, ?, ?, ?)",
                     [(ticker, *_bar(d, px, vol)) for d in days])
    conn.commit()
    conn.close()


CFG = {
    "tiers": {
        "macro": {"symbols": ["SPY", "QQQ", "^VIX"], "window_days": 30},
        "broad": {"from_db": {"since": "2026-10-01", "min_close": 10, "min_dollar_volume": 5e6, "max_symbols": 10},
                  "window_days": 30},
    },
    "fetch": {"chunk_size": 2, "pause_seconds": 0, "incremental_overlap_days": 5, "reconcile_days": 7},
    "storage": {"reserve_mb": 0, "margin_mb": 0, "fallback_bytes_per_bar": 100},
    "fred": {"factors": False, "series": ["T10Y2Y", "ICSA"], "history_start": "2026-01-01"},
    "freshness": {"max_lag_sessions": 2, "reference_max_age_business_days": 4, "crypto_max_lag_days": 3,
                  "crypto_symbols": ["BTC-USD"], "min_coverage": {"macro": 1.0, "broad": 0.5},
                  "fred_max_age_days": {"daily": 10, "weekly": 17, "monthly": 75},
                  "fred_frequency": {"ICSA": "weekly"}},
}


class FakeProvider:
    def __init__(self, *, fail_on: set[str] = frozenset(), absent: set[str] = frozenset(), px: float = 101.0):
        self.calls: list[tuple[list[str], int]] = []
        self.fail_on, self.absent, self.px = fail_on, absent, px

    def __call__(self, tickers: list[str], days: int) -> dict[str, list[tuple]]:
        self.calls.append((list(tickers), days))
        if self.fail_on & set(tickers):
            raise RuntimeError("provider down")
        start = TODAY - timedelta(days=days)
        return {t: [_bar(d, self.px) for d in _sessions(start, TODAY - timedelta(days=3))]  # through Fri 11-27
                for t in tickers if t not in self.absent}


def _fred(series: str, start: str) -> list[tuple[str, float]]:
    step = 7 if series == "ICSA" else 1
    return [((date(2026, 11, 26) - timedelta(days=step * i)).isoformat(), 0.5 + i / 100) for i in range(5)][::-1]


@pytest.fixture(autouse=True)
def _no_live_universe(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("ALPHA_LIVE_UNIVERSE", "ZZLIVE")


@pytest.fixture(autouse=True)
def _clear_caches():
    mconf.load_config.cache_clear()
    yield
    mconf.load_config.cache_clear()


def test_factor_inputs_parse_concrete_symbols_and_fred(tmp_path: Path) -> None:
    f = tmp_path / "factors.yaml"
    f.write_text("""
factors:
  - {name: a, source: price, symbol: "{ticker}"}
  - {name: b, source: price, symbol: ^VIX}
  - {name: c, source: price_relative, symbol: "{ticker}", benchmark: SPY}
  - {name: d, source: price, symbol: "OPT:{ticker}:IV"}
  - {name: e, source: fred, series: T10Y2Y}
  - {name: f, source: price, symbol: CL=F, enabled: false}
""")
    mconf.factor_inputs.cache_clear()
    assert mconf.factor_inputs(str(f)) == (("SPY", "^VIX"), ("T10Y2Y",))
    mconf.factor_inputs.cache_clear()


def test_real_config_covers_ml_and_regime_inputs() -> None:
    syms, series = mconf.factor_inputs()
    assert {"^VIX", "^VIX3M", "BTC-USD", "CL=F", "DX-Y.NYB", "TLT", "IWM"} <= set(syms)
    assert {"T10Y2Y", "DGS10", "BAMLH0A0HYM2"} <= set(series)
    assert [t.name for t in mconf.tiers()] == ["macro", "active", "broad", "coverage"]


def test_broad_tier_uses_median_liquidity_and_tiers_are_disjoint(tmp_path: Path) -> None:
    path = _db(tmp_path)
    days = _sessions(date(2026, 10, 1), date(2026, 11, 27))
    _seed(path, "LIQ", days, px=50, vol=1e6)          # $50M ADV
    _seed(path, "PENNY", days, px=2, vol=1e8)         # fails min_close
    _seed(path, "SPY", days, px=500, vol=1e6)         # liquid but already in macro
    _seed(path, "SPIKE", days, px=20, vol=1)          # one spike day cannot qualify it
    conn = sqlite3.connect(path)
    conn.execute("UPDATE price_bars SET volume = 1e9 WHERE ticker = 'SPIKE' AND timestamp LIKE '2026-11-27%'")
    universe = mconf.resolve_universe(conn, CFG)
    assert universe == {"macro": ["QQQ", "SPY", "^VIX"], "broad": ["LIQ"]}


def test_refresh_fills_gap_respects_budget_and_records_status(tmp_path: Path) -> None:
    path = _db(tmp_path)
    _seed(path, "LIQ", _sessions(date(2026, 10, 1), date(2026, 11, 13)), px=50, vol=1e6)  # 2 weeks stale
    _seed(path, "SPY", _sessions(date(2026, 10, 25), date(2026, 11, 20)), px=500)
    prov = FakeProvider()
    rec = job.refresh(path, fetch_bars=prov, fetch_fred=_fred, today=TODAY, sleep=lambda s: None, cfg=CFG)
    assert rec["state"] == "succeeded", rec
    assert rec["tiers"]["macro"]["full_window"] is True and rec["last_full"] == {"macro": "2026-11-30",
                                                                               "broad": "2026-11-30"}
    assert rec["tiers"]["broad"]["inserted"] == 10  # 11-16 .. 11-27
    assert rec["freshness"]["ok"] is True
    conn = sqlite3.connect(path)
    assert conn.execute("SELECT MAX(timestamp) FROM price_bars WHERE ticker='LIQ'").fetchone()[0].startswith("2026-11-27")
    # history before the window is never deleted
    assert conn.execute("SELECT MIN(timestamp) FROM price_bars WHERE ticker='LIQ'").fetchone()[0].startswith("2026-10-01")
    assert conn.execute("SELECT COUNT(*) FROM macro_series WHERE series_id='T10Y2Y'").fetchone()[0] == 5
    assert job.read_status(path)["state"] == "succeeded"

    # second run inside reconcile_days is incremental: small windows, nothing new
    prov2 = FakeProvider()
    rec2 = job.refresh(path, fetch_bars=prov2, fetch_fred=_fred, today=TODAY, sleep=lambda s: None, cfg=CFG)
    assert rec2["tiers"]["macro"]["full_window"] is False
    assert max(d for _, d in prov2.calls) <= 5 + 3 + 2
    assert rec2["tiers"]["macro"]["inserted"] == 0 and rec2["fred"]["T10Y2Y"]["written"] == 0


def test_storage_budget_skips_tier_without_writing(tmp_path: Path) -> None:
    path = _db(tmp_path)
    cfg = copy.deepcopy(CFG)
    cfg["storage"]["reserve_mb"] = 10**9  # no head-room at all
    rec = job.refresh(path, fetch_bars=FakeProvider(), fetch_fred=_fred, today=TODAY, include_fred=False,
                      sleep=lambda s: None, cfg=cfg)
    assert rec["tiers"]["macro"]["state"] == "skipped" and rec["tiers"]["macro"]["reason"] == "storage_budget"
    assert rec["state"] == "partial"
    assert sqlite3.connect(path).execute("SELECT COUNT(*) FROM price_bars").fetchone()[0] == 0


def test_provider_failure_is_partial_and_keeps_other_chunks(tmp_path: Path) -> None:
    path = _db(tmp_path)
    rec = job.refresh(path, fetch_bars=FakeProvider(fail_on={"^VIX"}, absent={"QQQ"}), fetch_fred=_fred,
                      today=TODAY, include_fred=False, sleep=lambda s: None, cfg=CFG)
    macro = rec["tiers"]["macro"]
    assert rec["state"] == "partial" and macro["failed_requests"] == 1
    assert macro["missing"] == ["QQQ", "^VIX"] and macro["fetched"] == 1
    assert "macro" not in rec["last_full"]  # a failed request means the full reconcile is still due
    assert sqlite3.connect(path).execute("SELECT COUNT(*) FROM price_bars WHERE ticker='SPY'").fetchone()[0] > 0


def test_writer_lock_held_skips(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _db(tmp_path)
    monkeypatch.setattr(job.pipeline_control, "try_lock", lambda p: None)
    rec = job.refresh(path, fetch_bars=FakeProvider(), fetch_fred=_fred, today=TODAY, cfg=CFG)
    assert rec["state"] == "skipped" and rec["reason"] == "writer_lock_held"


def test_fred_csv_parsing_and_revisions(tmp_path: Path) -> None:
    rows = fred_store.parse_fred_csv("observation_date,T10Y2Y\n2026-11-25,0.51\n2026-11-26,.\n2026-11-27,0.55\n")
    assert rows == [("2026-11-25", 0.51), ("2026-11-27", 0.55)]
    conn = sqlite3.connect(":memory:")
    fred_store.ensure_table(conn)
    assert fred_store.upsert_series(conn, "T10Y2Y", rows) == (2, 0)
    assert fred_store.upsert_series(conn, "T10Y2Y", [("2026-11-25", 0.49), ("2026-11-27", 0.55)]) == (1, 1)
    assert conn.execute("SELECT value FROM macro_series WHERE date='2026-11-25'").fetchone()[0] == 0.49


def _fresh_db(tmp_path: Path, *, spy_last: date, holiday: date | None = None) -> sqlite3.Connection:
    path = _db(tmp_path)
    skip = {holiday} if holiday else set()
    for t in ("SPY", "QQQ"):
        _seed(path, t, _sessions(date(2026, 10, 1), spy_last, skip))
    conn = sqlite3.connect(path)
    fred_store.ensure_table(conn)
    return conn


def test_freshness_counts_sessions_not_weekdays(tmp_path: Path) -> None:
    thanksgiving = date(2026, 11, 26)
    conn = _fresh_db(tmp_path, spy_last=date(2026, 11, 27), holiday=thanksgiving)
    path = str(tmp_path / "alpha.db")
    _seed(path, "AAA", _sessions(date(2026, 10, 1), date(2026, 11, 24)))  # behind by 11-25, 11-27 = 2 sessions
    _seed(path, "BBB", _sessions(date(2026, 10, 1), date(2026, 11, 23)))  # 3 sessions behind -> stale
    _seed(path, "BTC-USD", [date(2026, 11, 26)])                        # 24/7: 4 calendar days -> stale
    rep = build_report(conn, today=TODAY, cfg=CFG,
                       universe={"macro": ["SPY", "QQQ"], "broad": ["AAA", "BBB", "BTC-USD", "NEW"]})
    assert rep["reference"] == {"symbols": ["SPY", "QQQ"], "latest_session": "2026-11-27",
                                "age_business_days": 1, "ok": True}
    broad = rep["tiers"]["broad"]
    assert broad["current"] == 1 and broad["missing"] == ["NEW"]
    assert {s["symbol"] for s in broad["stale"]} == {"BBB", "BTC-USD"}
    assert broad["ok"] is False and rep["tiers"]["macro"]["ok"] is True
    assert rep["fred"]["T10Y2Y"]["ok"] is False  # no observations yet


def test_stale_market_reference_fails_every_tier(tmp_path: Path) -> None:
    conn = _fresh_db(tmp_path, spy_last=date(2026, 11, 20))
    rep = build_report(conn, today=TODAY, cfg=CFG, universe={"macro": ["SPY", "QQQ"]})
    assert rep["reference"]["ok"] is False and rep["tiers"]["macro"]["ok"] is False and rep["ok"] is False


def test_require_fresh_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _fresh_db(tmp_path, spy_last=date(2026, 11, 27))
    monkeypatch.setattr("app.market_data.freshness.load_config", lambda: CFG)
    monkeypatch.setattr("app.market_data.freshness.resolve_universe", lambda c, cfg: {"macro": ["SPY", "QQQ"]})
    assert require_fresh(conn, tiers=["macro"], today=TODAY)["ok"] is False  # FRED missing, but not required
    with pytest.raises(StaleDataError, match="FRED T10Y2Y"):
        require_fresh(conn, tiers=["macro"], fred=["T10Y2Y"], today=TODAY)
    fred_store.upsert_series(conn, "T10Y2Y", [("2026-11-27", 0.5)])
    require_fresh(conn, tiers=["macro"], fred=["T10Y2Y"], today=TODAY)
    with pytest.raises(StaleDataError, match="unknown tier"):
        require_fresh(conn, tiers=["nope"], today=TODAY)


def test_weekly_fred_series_allowed_longer_gap(tmp_path: Path) -> None:
    conn = _fresh_db(tmp_path, spy_last=date(2026, 11, 27))
    fred_store.upsert_series(conn, "ICSA", [("2026-11-19", 220000.0)])
    fred_store.upsert_series(conn, "T10Y2Y", [("2026-11-21", 0.5)])  # daily: 9 days old
    rep = build_report(conn, today=TODAY, cfg=CFG, universe={})
    assert rep["fred"]["ICSA"]["ok"] is True and rep["fred"]["T10Y2Y"]["ok"] is True
    rep = build_report(conn, today=TODAY + timedelta(days=5), cfg=CFG, universe={})
    assert rep["fred"]["ICSA"]["ok"] is True and rep["fred"]["T10Y2Y"]["ok"] is False


def test_projected_bars_count_business_days() -> None:
    starts, projected = job._plan_tier(["A", "B"], {"A": "2026-11-20"}, today=TODAY, window_days=30,
                                       overlap_days=5, full=False)
    assert starts["A"] == date(2026, 11, 15) and starts["B"] == TODAY - timedelta(days=30)
    assert projected == int(np.busday_count(date(2026, 11, 20), TODAY)) + int(
        np.busday_count(TODAY - timedelta(days=30), TODAY))
    full_starts, _ = job._plan_tier(["A"], {"A": "2026-11-20"}, today=TODAY, window_days=30, overlap_days=5,
                                    full=True)
    assert full_starts["A"] == TODAY - timedelta(days=30)


def test_live_universe_is_never_fetched_but_still_checked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALPHA_LIVE_UNIVERSE", "SPY")
    path = _db(tmp_path)
    prov = FakeProvider()
    rec = job.refresh(path, fetch_bars=prov, fetch_fred=_fred, today=TODAY, include_fred=False,
                      sleep=lambda s: None, cfg=CFG)
    assert all("SPY" not in tickers for tickers, _ in prov.calls)
    assert rec["tiers"]["macro"]["symbols"] == 2
    conn = sqlite3.connect(path)
    assert mconf.resolve_universe(conn, CFG)["macro"] == ["QQQ", "SPY", "^VIX"]


def test_fred_api_used_with_key_and_key_never_in_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    import requests

    calls = []

    class Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"observations": [{"date": "2026-11-26", "value": "."}, {"date": "2026-11-27", "value": "0.55"}]}

    def get(url, timeout, params=None, headers=None):
        calls.append((url, params))
        if params and params.get("series_id") == "BAD":
            raise requests.ConnectionError(f"failed {url}?api_key={params['api_key']}&x=1")
        return Resp()

    monkeypatch.setenv("FRED_API_KEY", "sekret123")
    monkeypatch.setattr(requests, "get", get)
    assert fred_store.fetch_fred("T10Y2Y", "2026-11-01") == [("2026-11-27", 0.55)]
    assert calls[0][0] == fred_store.FRED_API_URL and calls[0][1]["api_key"] == "sekret123"
    with pytest.raises(RuntimeError) as err:
        fred_store.fetch_fred("BAD", "2026-11-01")
    assert "sekret123" not in str(err.value) and "<redacted>" in str(err.value)
    assert "sekret123" not in fred_store.redact("x api_key=sekret123&y")


def test_subscription_tier_uses_existing_refresh_without_blocking_core(tmp_path, monkeypatch):
    from app.market_data.coverage import replace_coverage, ingestion_health
    path = _db(tmp_path)
    cfg = copy.deepcopy(CFG)
    cfg['tiers'] = {'coverage': {'subscriptions': True, 'required': False, 'window_days': 30}}
    cfg['freshness']['min_coverage']['coverage'] = 0.0
    conn = sqlite3.connect(path)
    replace_coverage(conn, ['ZZTEST'])
    conn.close()
    result = job.refresh(path, cfg=cfg, today=TODAY, include_fred=False,
                         fetch_bars=lambda symbols, days: {}, sleep=lambda _: None)
    assert result['state'] == 'succeeded'
    assert result['tiers']['coverage']['state'] == 'partial'
    conn = sqlite3.connect(path)
    assert ingestion_health(conn, 'ZZTEST')['lastError'] == 'provider_returned_no_valid_bars'
    conn.close()
