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
    "alfred:PAYEMS": "Nonfarm payrolls",
    "alfred:CIVPART": "Labour-force participation",
    "alfred:CPIAUCSL": "Consumer price index",
    "alfred:CPILFESL": "Core consumer price index",
    "alfred:PCEC96": "Real personal consumption",
    "alfred:RSAFS": "Advance retail sales",
    "alfred:UMCSENT": "Consumer sentiment",
    "alfred:HOUST": "Housing starts",
    "alfred:CSUSHPISA": "Case-Shiller home prices",
    "alfred:INDPRO": "Industrial production",
    "alfred:TCU": "Capacity utilization",
    "alfred:GASREGW": "US gasoline price",
    "alfred:BOPGSTB": "Trade balance",
    "alfred:WPU01": "Farm product prices",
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
    "noaa:USW00094728:TMAX": "New York Central Park max temperature",
    "noaa:USW00094728:PRCP": "New York Central Park precipitation",
    "noaa:USW00023183:TMAX": "Phoenix Airport max temperature",
    "noaa:USW00023183:PRCP": "Phoenix Airport precipitation",
    "noaa:USW00094846:TMAX": "Chicago O'Hare max temperature",
    "noaa:USW00094846:PRCP": "Chicago O'Hare precipitation",
    "noaa:USW00023234:TMAX": "San Francisco Airport max temperature",
    "noaa:USW00023234:PRCP": "San Francisco Airport precipitation",
    "noaa:USW00012960:TMAX": "Houston Bush Airport max temperature",
    "noaa:USW00012960:PRCP": "Houston Bush Airport precipitation",
    "noaa:USW00024233:TMAX": "Seattle-Tacoma Airport max temperature",
    "noaa:USW00024233:PRCP": "Seattle-Tacoma Airport precipitation",
    "noaa:USW00014922:TMAX": "Minneapolis-St Paul Airport max temperature",
    "noaa:USW00014922:PRCP": "Minneapolis-St Paul Airport precipitation",
    "noaa:USC00186350:TMAX": "Des Moines max temperature",
    "noaa:USC00186350:PRCP": "Des Moines precipitation",
}


def _gdelt_names() -> dict[str, str]:
    from app.research.gdelt import COUNTRIES, GLOBAL, dataset_id

    out = {dataset_id(GLOBAL): "Global news events (GDELT)"}
    out.update({dataset_id(code): f"{name} news events (GDELT)" for code, name in COUNTRIES.items()})
    return out


def _eia_names() -> dict[str, str]:
    from app.research.eia import SERIES

    return {s.dataset_id: s.name for s in SERIES}


def _bts_names() -> dict[str, str]:
    from app.research.bts_t100 import MEASURES, dataset_id

    return {dataset_id(m): name for m, (_, name, _) in MEASURES.items()}


NAMES.update(_gdelt_names())
NAMES.update(_eia_names())
NAMES.update(_bts_names())


def _storm_names() -> dict[str, str]:
    from app.research.noaa_storms import CLASSES

    return {c.dataset_id: c.name for c in CLASSES}


NAMES.update(_storm_names())


def _drought_names() -> dict[str, str]:
    from app.research.drought_monitor import catalog_specs, name

    return {s.dataset_id: name(s.provenance["region"], s.provenance["level"]) for s in catalog_specs()}


NAMES.update(_drought_names())


def _quake_names() -> dict[str, str]:
    from app.research.usgs_quakes import REGIONS

    return {r.dataset_id: r.name for r in REGIONS}


NAMES.update(_quake_names())


def _noaa_names() -> dict[str, str]:
    from app.research.noaa_ghcn import catalog_specs, name

    return {s.dataset_id: name(s.provenance["station"], s.provenance["element"]) for s in catalog_specs()}


for _id, _name in _noaa_names().items():
    NAMES.setdefault(_id, _name)


def _fare_names() -> dict[str, str]:
    from app.research.bts_fares import AIRPORTS, NATIONAL, dataset_id, name

    return {dataset_id(key): name(key) for key in (NATIONAL, *AIRPORTS)}


NAMES.update(_fare_names())


def _spending_names() -> dict[str, str]:
    from app.research.usaspending import SERIES

    return {s.dataset_id: s.name for s in SERIES}


NAMES.update(_spending_names())


def display_name(dataset_id: str, *, entity: str = "", title: str = "") -> str:
    if title:
        return title
    base = NAMES.get(dataset_id, dataset_id)
    if entity:
        return f"{base} ({entity})"
    if dataset_id.startswith("user:"):
        return dataset_id.split(":", 1)[1].replace("_", " ")
    return base
