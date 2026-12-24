"""Human-readable dataset names for result contracts. Internal ids stay in methodology."""
from __future__ import annotations

NAMES = {
    "alfred:DCOILWTICO": "WTI crude oil price",
    "alfred:DCOILBRENTEU": "Brent crude oil price",
    "alfred:DHHNGSP": "Henry Hub natural gas price",
    "alfred:DEXUSEU": "US dollar per euro",
    "alfred:DEXJPUS": "Japanese yen per US dollar",
    "alfred:DEXUSUK": "US dollar per British pound",
    "alfred:DTWEXBGS": "Trade-weighted US dollar index",
    "alfred:VIXCLS": "VIX equity volatility",
    "alfred:VXVCLS": "VIX 3-month volatility",
    "alfred:DGS10": "10-year Treasury yield",
    "alfred:DGS2": "2-year Treasury yield",
    "alfred:DGS3MO": "3-month Treasury yield",
    "alfred:T10Y2Y": "10-year minus 2-year Treasury spread",
    "alfred:DFII10": "10-year real Treasury yield",
    "alfred:T5YIE": "5-year inflation breakeven",
    "alfred:BAMLH0A0HYM2": "High-yield credit spread",
    "alfred:BAMLC0A0CM": "Investment-grade credit spread",
    "alfred:ICSA": "Initial jobless claims",
    "alfred:FEDFUNDS": "Federal funds rate",
    "alfred:M2SL": "M2 money supply",
    "alfred:UNRATE": "Unemployment rate",
    "etf:SPY": "S&P 500 ETF",
    "etf:QQQ": "Nasdaq-100 ETF",
    "etf:IWM": "Russell 2000 ETF",
    "etf:DIA": "Dow Jones ETF",
    "etf:XLE": "Energy sector ETF",
    "etf:XLF": "Financials sector ETF",
    "etf:XLK": "Technology sector ETF",
    "etf:XLV": "Health care sector ETF",
    "etf:XLY": "Consumer discretionary ETF",
    "etf:XLP": "Consumer staples ETF",
    "etf:XLI": "Industrials sector ETF",
    "etf:XLU": "Utilities sector ETF",
    "etf:XLB": "Materials sector ETF",
    "wiki_pageviews": "Wikipedia page views",
    "apewisdom_mentions": "Reddit mention counts",
    "sec_edgar_xbrl": "SEC company financials",
}


def display_name(dataset_id: str, *, entity: str = "", title: str = "") -> str:
    if title:
        return title
    base = NAMES.get(dataset_id, dataset_id)
    if entity:
        return f"{base} ({entity})"
    if dataset_id.startswith("user:"):
        return dataset_id.split(":", 1)[1].replace("_", " ")
    return base
