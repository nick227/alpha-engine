"""Regression tests for MR 5: SEC EDGAR Point-in-Time Fundamental Intelligence."""
from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("httpx")
from starlette.testclient import TestClient

from app.research import fundamentals as FN


def test_xbrl_discrete_period_extraction_and_yoy_margins() -> None:
    sample_facts = {
        "facts": {
            "us-gaap": {
                "RevenueFromContractWithCustomerExcludingAssessedTax": {
                    "units": {
                        "USD": [
                            # Q1 2024 (~90d) -> kept
                            {"form": "10-Q", "start": "2024-01-01", "end": "2024-03-31", "filed": "2024-05-02", "val": 1000.0},
                            # Q1 2025 (~90d) -> kept (YoY +20%)
                            {"form": "10-Q", "start": "2025-01-01", "end": "2025-03-31", "filed": "2025-05-01", "val": 1200.0},
                            # YTD 180d -> must be excluded (neither quarterly nor annual)
                            {"form": "10-Q", "start": "2025-01-01", "end": "2025-06-30", "filed": "2025-08-01", "val": 2500.0},
                        ]
                    }
                },
                "OperatingIncomeLoss": {
                    "units": {
                        "USD": [
                            {"form": "10-Q", "start": "2024-01-01", "end": "2024-03-31", "filed": "2024-05-02", "val": 200.0},
                            {"form": "10-Q", "start": "2025-01-01", "end": "2025-03-31", "filed": "2025-05-01", "val": 300.0},
                        ]
                    }
                },
            }
        }
    }
    recs = FN.extract_discrete_periods(sample_facts, "TEST")
    assert len(recs) == 2
    assert [r["filed"] for r in recs] == ["2024-05-02", "2025-05-01"]
    q25 = recs[1]
    assert q25["derived"]["revenue_yoy_pct"] == pytest.approx(0.2)
    assert q25["derived"]["operating_margin"] == pytest.approx(0.25)
    assert q25["derived"]["operating_margin_yoy_bps"] == pytest.approx(500.0)


def test_columnar_pack_unpack_roundtrip() -> None:
    sample = {
        "AAPL": [
            {
                "period_end": "2025-03-31",
                "filed": "2025-05-02",
                "period_type": "quarterly",
                "form": "10-Q",
                "metrics": {"revenue": 1000.0, "operating_income": 300.0},
                "derived": {"operating_margin": 0.3, "revenue_yoy_pct": 0.1},
            }
        ]
    }
    schema, rows = FN.pack_companies_columnar(sample)
    unpacked = FN.unpack_fundamentals_payload({"filing_schema": schema, "companies_rows": rows})
    assert unpacked["companies"] == sample


def test_xbrl_balance_sheet_stability_extraction() -> None:
    sample_facts = {
        "facts": {
            "us-gaap": {
                "Revenues": {
                    "units": {
                        "USD": [
                            {"form": "10-Q", "start": "2025-01-01", "end": "2025-03-31", "filed": "2025-05-01", "val": 1000.0},
                        ]
                    }
                },
                "NetCashProvidedByUsedInOperatingActivities": {
                    "units": {
                        "USD": [
                            {"form": "10-Q", "start": "2025-01-01", "end": "2025-03-31", "filed": "2025-05-01", "val": 250.0},
                        ]
                    }
                },
                "Assets": {
                    "units": {
                        "USD": [
                            {"form": "10-Q", "end": "2025-03-31", "filed": "2025-05-01", "val": 5000.0},
                        ]
                    }
                },
                "StockholdersEquity": {
                    "units": {
                        "USD": [
                            {"form": "10-Q", "end": "2025-03-31", "filed": "2025-05-01", "val": 2000.0},
                        ]
                    }
                },
                "LongTermDebtNoncurrent": {
                    "units": {
                        "USD": [
                            {"form": "10-Q", "end": "2025-03-31", "filed": "2025-05-01", "val": 1000.0},
                        ]
                    }
                },
                "CashAndCashEquivalentsAtCarryingValue": {
                    "units": {
                        "USD": [
                            {"form": "10-Q", "end": "2025-03-31", "filed": "2025-05-01", "val": 600.0},
                        ]
                    }
                },
            }
        }
    }
    recs = FN.extract_discrete_periods(sample_facts, "TEST")
    assert len(recs) == 1
    d = recs[0]["derived"]
    assert d["cfo_margin"] == pytest.approx(0.25)
    assert d["debt_to_equity"] == pytest.approx(0.5)
    assert d["cash_to_debt"] == pytest.approx(0.6)


def test_packaged_fundamentals_pit_as_of_filter_and_http_route(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert FN.FUNDAMENTALS_FILE.exists(), "fundamental_intelligence.json must be packaged"
    assert FN.FUNDAMENTALS_FILE.stat().st_size < 1024 * 1024

    full = FN.load_fundamentals(ticker="AAPL", include_history=True)
    assert full["status"] == "available"
    assert full["summary"]["companies_covered"] >= 110
    assert full["summary"]["total_filings_stored"] >= 2000
    assert len(full["summary"]["sectors_covered"]) >= 10
    assert full["companies"][0]["sector"] == "Technology"
    assert full["governance"]["point_in_time_key"] == "sec_filed_date"
    assert full["governance"]["holdout_used"] is False
    aapl_hist = full["companies"][0]["history"]
    assert len(aapl_hist) >= 4
    first_filed = aapl_hist[0]["filed"]
    latest_filed = aapl_hist[-1]["filed"]
    assert first_filed < latest_filed

    # Strict point-in-time query before second filing excludes later filings
    pit_only = FN.load_fundamentals(ticker="AAPL", as_of=first_filed, include_history=True)
    assert all(f["filed"] <= first_filed for f in pit_only["companies"][0]["history"])
    assert pit_only["companies"][0]["latest_filing"]["filed"] == first_filed

    from app.db.repository import AlphaRepository
    from app.internal_read_v1.app import app

    db_path = tmp_path / "fund.db"
    AlphaRepository(db_path=str(db_path)).conn.close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "fund-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    with TestClient(app) as client:
        assert client.get("/api/research/fundamentals").status_code == 401
        r = client.get(
            "/api/research/fundamentals",
            headers={"X-Internal-Key": "fund-key"},
            params={"ticker": "MSFT", "include_history": "true"},
        )
        assert r.status_code == 200
        body = r.json()
        assert body["contract"] == FN.CONTRACT
        assert body["companies"][0]["ticker"] == "MSFT"
        assert body["companies"][0]["latest_quarterly"]["metrics"]["revenue"] > 0
        assert client.get("/api/research/fundamentals", headers={"X-Internal-Key": "fund-key"}, params={"ticker": "ZZZZZZ"}).status_code == 422
