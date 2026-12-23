"""Compare/Discover: PIT alignment, transforms, lags, exposure, privacy, domain independence."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from app.research import correlation as C
from app.research import warehouse as WH
from app.research.correlation_spec import SPECS, SpecError, load
from app.research.correlation_stats import pair_lag
from app.research.dataset_adapter import DatasetSpec
from app.research.research_adapters import seed_catalog
from app.research.series_panel import AccessError, aggregate, transform


def _days(start: str, n: int) -> list[str]:
    return [d.date().isoformat() for d in pd.bdate_range(start, periods=n)]


def _register(conn, dataset_id: str, **kw) -> None:
    spec = DatasetSpec(dataset_id=dataset_id, kind="observation", knowable=kw.get("knowable", "session_close"),
                       unit=kw.get("unit", ""), frequency=kw.get("frequency", "daily"),
                       aggregation=kw.get("aggregation", "last"),
                       default_transform=kw.get("transform", "diff"),
                       visibility=kw.get("visibility", "catalog"), owner_id=kw.get("owner_id", ""),
                       source_kind="warehouse")
    WH.upsert_dataset(conn, spec.as_row())


def _write_series(conn, series: str, dates: list[str], values: np.ndarray, delay: int = 0) -> None:
    rows = []
    for d, v in zip(dates, values):
        avail = dates[min(len(dates) - 1, dates.index(d) + delay)] if delay else d
        rows.append((series, "", d, avail, float(v), avail, "{}"))
    WH.write_observations(conn, rows)


def _fixture(tmp: Path) -> Path:
    rng = np.random.default_rng(0)
    dates = _days("2018-01-01", 520)
    rain = rng.normal(5, 2, len(dates)).clip(0)
    rides = 1000 - 40 * rain + rng.normal(0, 15, len(dates))
    noise = rng.normal(0, 1, len(dates)).cumsum()
    db = tmp / "obs.db"
    conn = WH.connect(db)
    for ds, agg, tf, unit in (
        ("synth:rainfall", "sum", "diff", "mm"),
        ("synth:ridership", "sum", "count_change", "trips"),
        ("synth:noise", "last", "diff", "index"),
    ):
        _register(conn, ds, aggregation=agg, transform=tf, unit=unit)
    _write_series(conn, "synth:rainfall", dates, rain)
    _write_series(conn, "synth:ridership", dates, rides)
    _write_series(conn, "synth:noise", dates, noise)
    conn.commit()
    conn.close()
    return db


def test_catalog_registers_etf_aggregation_and_ownership(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    row = WH.get_dataset(conn, "etf:XLE")
    assert row["source_kind"] == "etf_bars"
    assert row["aggregation"] == "last"
    assert row["default_transform"] == "pct_change"
    assert row["visibility"] == "catalog"
    wti = WH.get_dataset(conn, "alfred:DCOILWTICO")
    assert wti["aggregation"] == "last" and wti["default_transform"] == "pct_change"
    unrate = WH.get_dataset(conn, "alfred:UNRATE")
    assert unrate["aggregation"] == "published" and unrate["default_transform"] == "rate_pp"
    conn.close()


def test_aggregation_respects_sum_mean_and_last() -> None:
    cal = ["2020-01-02", "2020-01-03", "2020-02-03"]
    vals = pd.Series([1.0, 3.0, 10.0], index=cal)
    assert float(aggregate(vals, cal, "monthly", "sum").loc["2020-01"]) == 4.0
    assert float(aggregate(vals, cal, "monthly", "mean").loc["2020-01"]) == 2.0
    assert float(aggregate(vals, cal, "monthly", "last").loc["2020-01"]) == 3.0
    assert float(transform(pd.Series([10.0, 12.0]), "pct_change").iloc[1]) == pytest.approx(0.2)
    assert float(transform(pd.Series([1.0, 1.5]), "rate_bp", unit="percent").iloc[1]) == pytest.approx(50.0)


def test_lag_direction_and_missing_periods_are_not_compressed() -> None:
    idx = ["2020-01-01", "2020-01-02", "2020-01-03", "2020-01-04"]
    left = pd.Series([1.0, 2.0, np.nan, 4.0], index=idx)
    right = pd.Series([10.0, 20.0, 30.0, 40.0], index=idx)
    paired = pair_lag(left, right, 1)
    assert list(paired.index) == ["2020-01-02", "2020-01-03"]
    assert paired.loc["2020-01-02", "left"] == 1.0
    assert paired.loc["2020-01-03", "left"] == 2.0
    assert "2020-01-04" not in paired.index


def test_nonfinancial_compare_and_negative_association(tmp_path: Path) -> None:
    db = _fixture(tmp_path)
    spec = load("rain_rides_v1.yaml")
    payload = C.compare(spec, warehouse=db, out_dir=tmp_path / "rain", exposure_path=tmp_path / "exp.json")
    assert payload["promotion"]["allowed"] is False
    lag0 = [f for f in payload["findings"] if f["lag"] == 0 and f["method"] == "pearson"][0]
    assert lag0["n"] >= 40
    assert lag0["r"] < 0
    assert lag0["direction"] == "inverse"
    assert lag0["verdict"] in {"supported", "not_supported", "insufficient_sample"}
    again = C.compare(spec, warehouse=db, persist=False, exposure_path=tmp_path / "exp.json")
    assert again["finding_sha256"] == payload["finding_sha256"]


def test_discover_is_exploratory_and_blocks_same_sample_confirmation(tmp_path: Path) -> None:
    db = _fixture(tmp_path)
    exp = tmp_path / "exp.json"
    disc = C.discover(load("synthetic_discover_v1.yaml"), warehouse=db, out_dir=tmp_path / "disc",
                      exposure_path=exp)
    assert disc["mode"] == "exploratory"
    assert disc["associations"]
    assert all(a["market_pattern"] is False for a in disc["associations"])
    with pytest.raises(SpecError, match="already exposed"):
        C.compare(load("rain_rides_v1.yaml"), warehouse=db, persist=False, exposure_path=exp)


def test_private_dataset_is_invisible_to_another_owner(tmp_path: Path) -> None:
    db = _fixture(tmp_path)
    conn = WH.connect(db)
    _register(conn, "synth:secret", visibility="private", owner_id="alice")
    conn.commit()
    conn.close()
    spec = yaml.safe_load((SPECS / "rain_rides_v1.yaml").read_text())
    spec["id"] = "secret_v1"
    spec["right"] = {"dataset_id": "synth:secret", "transform": "diff"}
    with pytest.raises(AccessError):
        C.compare(spec, warehouse=db, owner_id="bob", persist=False, exposure_path=tmp_path / "e.json")


def test_insufficient_sample_is_first_class(tmp_path: Path) -> None:
    db = _fixture(tmp_path)
    spec = yaml.safe_load((SPECS / "rain_rides_v1.yaml").read_text())
    spec["research_period"] = {"start": "2018-01-01", "end": "2018-01-20"}
    spec["validation"]["min_n"] = 40
    payload = C.compare(spec, warehouse=db, persist=False, exposure_path=tmp_path / "e.json")
    assert payload["findings"][0]["verdict"] == "insufficient_sample"


def test_shared_trend_flag_on_levels(tmp_path: Path) -> None:
    dates = _days("2018-01-01", 200)
    db = tmp_path / "obs.db"
    conn = WH.connect(db)
    _register(conn, "synth:a", transform="diff")
    _register(conn, "synth:b", transform="diff")
    rng = np.random.default_rng(1)
    _write_series(conn, "synth:a", dates, np.cumsum(rng.normal(0.4, 1.0, len(dates))))
    _write_series(conn, "synth:b", dates, np.cumsum(rng.normal(0.4, 1.0, len(dates))))
    conn.commit()
    conn.close()
    spec = yaml.safe_load((SPECS / "rain_rides_v1.yaml").read_text())
    spec["id"] = "trend_v1"
    spec["left"] = {"dataset_id": "synth:a", "transform": "diff"}
    spec["right"] = {"dataset_id": "synth:b", "transform": "diff"}
    spec["expected_sign"] = "either"
    spec["research_period"] = {"start": dates[0], "end": dates[-40]}
    spec["holdout"] = {"lock_from": dates[-39], "access": "forbidden"}
    payload = C.compare(spec, warehouse=db, persist=False, exposure_path=tmp_path / "e.json")
    trend_row = payload["findings"][0]["trend"]
    assert trend_row["level_r"] > 0.9
    assert trend_row["shared_trend"] is True
