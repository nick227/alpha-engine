"""Declarative market-data configuration (config/market_data.yaml) and universe resolution."""
from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = _ROOT / "config" / "market_data.yaml"
FACTORS_PATH = _ROOT / "config" / "factors.yaml"
_SYMBOL = re.compile(r"^[A-Z0-9^][A-Z0-9.\-=^]{0,14}$")
_FRED = re.compile(r"^[A-Z0-9]{2,20}$")


@dataclass(frozen=True)
class Tier:
    name: str
    window_days: int
    calendar: str
    symbols: tuple[str, ...]
    use_factors: bool
    use_active: bool
    from_db: dict[str, Any] | None


@lru_cache(maxsize=4)
def load_config(path: str | None = None) -> dict[str, Any]:
    data = yaml.safe_load(Path(path or CONFIG_PATH).read_text(encoding="utf-8")) or {}
    for key in ("tiers", "fetch", "storage", "fred", "freshness"):
        if key not in data:
            raise ValueError(f"market_data config missing section: {key}")
    return data


def tiers(cfg: dict[str, Any] | None = None) -> list[Tier]:
    cfg = cfg or load_config()
    out = []
    for name, t in cfg["tiers"].items():
        out.append(Tier(
            name=name,
            window_days=int(t.get("window_days", 400)),
            calendar=str(t.get("calendar", "exchange")),
            symbols=tuple(_valid_symbols(t.get("symbols") or [])),
            use_factors=bool(t.get("factors")),
            use_active=bool(t.get("active")),
            from_db=t.get("from_db"),
        ))
    return out


def _valid_symbols(raw: list[Any]) -> list[str]:
    syms = [str(s).strip().upper() for s in raw if str(s).strip()]
    bad = [s for s in syms if not _SYMBOL.match(s)]
    if bad:
        raise ValueError(f"invalid symbols in market data config: {bad}")
    return syms


@lru_cache(maxsize=2)
def factor_inputs(path: str | None = None) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """(concrete price symbols, FRED series) referenced by enabled factors."""
    data = yaml.safe_load(Path(path or FACTORS_PATH).read_text(encoding="utf-8")) or {}
    symbols: set[str] = set()
    series: set[str] = set()
    for f in data.get("factors") or []:
        if not isinstance(f, dict) or f.get("enabled") is False:
            continue
        src = f.get("source")
        if src in ("price", "price_relative"):
            for key in ("symbol", "benchmark"):
                s = str(f.get(key) or "").strip().upper()
                if s and "{" not in s and ":" not in s and _SYMBOL.match(s):
                    symbols.add(s)
        elif src == "fred":
            s = str(f.get("series") or "").strip().upper()
            if _FRED.match(s):
                series.add(s)
    return tuple(sorted(symbols)), tuple(sorted(series))


def fred_series(cfg: dict[str, Any] | None = None) -> list[str]:
    cfg = cfg or load_config()
    out = set(str(s).strip().upper() for s in cfg["fred"].get("series") or [])
    if cfg["fred"].get("factors"):
        out |= set(factor_inputs()[1])
    bad = [s for s in out if not _FRED.match(s)]
    if bad:
        raise ValueError(f"invalid FRED series: {bad}")
    return sorted(out)


def liquid_db_tickers(conn: sqlite3.Connection, spec: dict[str, Any]) -> list[str]:
    """Tickers already stored with recent bars that pass the discovery liquidity filters.

    Median of the last 20 stored sessions (dollar volume, close) — a single spike can't qualify.
    """
    since = str(spec.get("since") or "1900-01-01")
    min_close = float(spec.get("min_close", 0))
    min_dv = float(spec.get("min_dollar_volume", 0))
    cap = int(spec.get("max_symbols", 3000))
    rows = conn.execute(
        """
        WITH recent AS (
          SELECT ticker, close, close * volume AS dv,
                 ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY timestamp DESC) AS rn
          FROM price_bars
          WHERE tenant_id = 'default' AND timeframe = '1d' AND timestamp >= ? AND close > 0
        )
        SELECT ticker, close, dv FROM recent WHERE rn <= 20
        """,
        (since,),
    ).fetchall()
    by: dict[str, tuple[list[float], list[float]]] = {}
    for t, c, dv in rows:
        cs, dvs = by.setdefault(str(t).upper(), ([], []))
        cs.append(float(c))
        dvs.append(float(dv or 0))
    picked = []
    for t, (cs, dvs) in by.items():
        if not _SYMBOL.match(t):
            continue
        mc, mdv = _median(cs), _median(dvs)
        if mc >= min_close and mdv >= min_dv:
            picked.append((mdv, t))
    picked.sort(reverse=True)
    return sorted(t for _, t in picked[:cap])


def _median(xs: list[float]) -> float:
    s = sorted(xs)
    n = len(s)
    if not n:
        return 0.0
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def resolve_universe(conn: sqlite3.Connection, cfg: dict[str, Any] | None = None, *,
                     for_fetch: bool = False) -> dict[str, list[str]]:
    """tier -> symbols. A symbol belongs to the first tier that lists it.

    for_fetch=True leaves out the live universe: its bars back signed research publications and
    bar-sync fingerprints, so app.jobs.live_bars stays their only writer. Freshness still checks them.
    """
    cfg = cfg or load_config()
    seen: set[str] = set()
    if for_fetch:
        from app.research_publication.live_universe import live_universe

        seen |= set(live_universe())
    out: dict[str, list[str]] = {}
    for tier in tiers(cfg):
        syms: set[str] = set(tier.symbols)
        if tier.use_factors:
            syms |= set(factor_inputs()[0])
        if tier.use_active:
            from app.core.active_universe import get_active_universe_tickers

            syms |= {s for s in get_active_universe_tickers(sqlite_conn=conn) if _SYMBOL.match(s)}
        if cfg['tiers'][tier.name].get('subscriptions'):
            from app.market_data.coverage import coverage_symbols
            syms |= set(coverage_symbols(conn))
        if tier.from_db:
            syms |= set(liquid_db_tickers(conn, tier.from_db))
        out[tier.name] = sorted(syms - seen)
        seen |= syms
    return out
