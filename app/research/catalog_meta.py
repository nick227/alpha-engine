"""Dataset-aware frequency, aggregation and default transforms. Not engine hardcoding of studies."""
from __future__ import annotations

from typing import Any

from app.research.dataset_adapter import DatasetSpec

ETFS = ["SPY", "QQQ", "IWM", "DIA", "XLE", "XLF", "XLK", "XLV", "XLY", "XLP", "XLI", "XLU", "XLB"]

# aggregation: last | sum | mean | published | count
# default_transform: level | diff | pct_change | rate_pp | rate_bp | count_change
ALFRED_META: dict[str, dict[str, str]] = {
    "DCOILWTICO": {"frequency": "daily", "unit": "usd_per_barrel", "aggregation": "last", "default_transform": "pct_change"},
    "DCOILBRENTEU": {"frequency": "daily", "unit": "usd_per_barrel", "aggregation": "last", "default_transform": "pct_change"},
    "DHHNGSP": {"frequency": "daily", "unit": "usd_per_mmbtu", "aggregation": "last", "default_transform": "pct_change"},
    "DEXUSEU": {"frequency": "daily", "unit": "usd_per_eur", "aggregation": "last", "default_transform": "pct_change"},
    "DEXJPUS": {"frequency": "daily", "unit": "jpy_per_usd", "aggregation": "last", "default_transform": "pct_change"},
    "DEXUSUK": {"frequency": "daily", "unit": "usd_per_gbp", "aggregation": "last", "default_transform": "pct_change"},
    "DTWEXBGS": {"frequency": "daily", "unit": "index", "aggregation": "last", "default_transform": "pct_change"},
    "VIXCLS": {"frequency": "daily", "unit": "index", "aggregation": "last", "default_transform": "pct_change"},
    "VXVCLS": {"frequency": "daily", "unit": "index", "aggregation": "last", "default_transform": "pct_change"},
    "DGS10": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "DGS2": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "DGS3MO": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "T10Y2Y": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "DFII10": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "T5YIE": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "BAMLH0A0HYM2": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "BAMLC0A0CM": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "BAA10Y": {"frequency": "daily", "unit": "percent", "aggregation": "last", "default_transform": "rate_bp"},
    "ICSA": {"frequency": "weekly", "unit": "claims", "aggregation": "published", "default_transform": "diff"},
    "FEDFUNDS": {"frequency": "monthly", "unit": "percent", "aggregation": "published", "default_transform": "rate_bp"},
    "M2SL": {"frequency": "monthly", "unit": "usd", "aggregation": "published", "default_transform": "pct_change"},
    "UNRATE": {"frequency": "monthly", "unit": "percent", "aggregation": "published", "default_transform": "rate_pp"},
    "PAYEMS": {"frequency": "monthly", "unit": "thousands", "aggregation": "published", "default_transform": "diff"},
    "CIVPART": {"frequency": "monthly", "unit": "percent", "aggregation": "published", "default_transform": "rate_pp"},
    "CPIAUCSL": {"frequency": "monthly", "unit": "index", "aggregation": "published", "default_transform": "pct_change"},
    "CPILFESL": {"frequency": "monthly", "unit": "index", "aggregation": "published", "default_transform": "pct_change"},
    "PCEC96": {"frequency": "monthly", "unit": "usd", "aggregation": "published", "default_transform": "pct_change"},
    "RSAFS": {"frequency": "monthly", "unit": "usd", "aggregation": "published", "default_transform": "pct_change"},
    "UMCSENT": {"frequency": "monthly", "unit": "index", "aggregation": "published", "default_transform": "diff"},
    "HOUST": {"frequency": "monthly", "unit": "thousands", "aggregation": "published", "default_transform": "pct_change"},
    "CSUSHPISA": {"frequency": "monthly", "unit": "index", "aggregation": "published", "default_transform": "pct_change"},
    "INDPRO": {"frequency": "monthly", "unit": "index", "aggregation": "published", "default_transform": "pct_change"},
    "TCU": {"frequency": "monthly", "unit": "percent", "aggregation": "published", "default_transform": "rate_pp"},
    "GASREGW": {"frequency": "weekly", "unit": "usd_per_gallon", "aggregation": "published", "default_transform": "pct_change"},
    "BOPGSTB": {"frequency": "monthly", "unit": "usd", "aggregation": "published", "default_transform": "diff"},
    "WPU01": {"frequency": "monthly", "unit": "index", "aggregation": "published", "default_transform": "pct_change"},
}

ENTITY_META = {
    "wiki_pageviews": {"frequency": "daily", "unit": "pageviews", "aggregation": "sum", "default_transform": "pct_change"},
    "apewisdom_mentions": {"frequency": "daily", "unit": "mentions", "aggregation": "sum", "default_transform": "count_change"},
    "sec_edgar_xbrl": {"frequency": "quarterly", "unit": "usd", "aggregation": "published", "default_transform": "pct_change"},
}


def apply_meta(spec: DatasetSpec, meta: dict[str, str]) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=spec.dataset_id, kind=spec.kind, knowable=spec.knowable, licence=spec.licence,
        unit=meta.get("unit", spec.unit), geography=spec.geography,
        frequency=meta.get("frequency", spec.frequency), provenance=spec.provenance,
        quality_policy=spec.quality_policy, owner_id=spec.owner_id, visibility=spec.visibility,
        source_kind=spec.source_kind, aggregation=meta.get("aggregation", spec.aggregation),
        default_transform=meta.get("default_transform", spec.default_transform),
        max_rows=spec.max_rows, max_bytes=spec.max_bytes,
    )


def etf_spec(ticker: str, *, sha256: str = "", path: str = "") -> DatasetSpec:
    return DatasetSpec(
        dataset_id=f"etf:{ticker}", kind="observation", knowable="session_close",
        licence="yfinance auto_adjust; split and dividend adjusted; research use",
        unit="usd", geography="US", frequency="daily", aggregation="last",
        default_transform="pct_change", source_kind="etf_bars", visibility="catalog",
        provenance={
            "source": "yfinance", "adjustment": "auto_adjust split+dividend",
            "timestamp": "session date YYYY-MM-DD, knowable at session close",
            "path": path, "sha256": sha256, "ticker": ticker,
        },
        quality_policy={"missing": "null", "calendar": "etf_bars sessions"},
    )


def alfred_meta(series: str) -> dict[str, str]:
    return ALFRED_META.get(series, {"frequency": "source", "unit": "", "aggregation": "last",
                                    "default_transform": "pct_change"})
