"""Canonical security identity and coverage (alpha-engine-securities/v1).

Alpha Engine owns **identity** (one canonical symbol per security, aliases, kind, name, sector, issuer)
and **research coverage** (what Alpha Engine holds and computes for it). Trading Platform owns
**tradability**; nothing here says whether a security may be traded.

Three independent flags per security:
* ``directory.listed``: shown in a research directory. Decided by identity and research coverage only.
* ``monitoring.monitored``: refreshed nightly by a market-data tier or the live-bars job.
* (Trading Platform) simulation eligibility: not represented here.

Scopes:
* ``registry``: every security Alpha Engine knows by name or covers (monitoring lists, live universe,
  subscriptions, fundamentals, price ranges, identity config).
* ``observed``: the registry plus every symbol with stored daily bars (identity may be unknown).

Every coverage figure is read from stored rows at request time; nothing here fetches or writes data.
"""
from __future__ import annotations

import re
import sqlite3
import threading
import time
from functools import lru_cache
from pathlib import Path
from typing import Any

CONTRACT = "alpha-engine-securities/v1"
CONFIG = Path(__file__).resolve().parents[2] / "config" / "securities.yaml"
KINDS = ("company", "etf", "index", "future", "crypto", "other")
_SYMBOL = re.compile(r"^[A-Z0-9^][A-Z0-9.=^/-]{0,19}$")
_CACHE_SECONDS = 300
_cache: dict[str, tuple[float, Any]] = {}
_lock = threading.Lock()


# ── Identity ───────────────────────────────────────────────────────────────────────────────────────────
@lru_cache(maxsize=1)
def identity_config() -> dict[str, Any]:
    import yaml

    data = yaml.safe_load(CONFIG.read_text()) or {}
    alias_to: dict[str, str] = {}
    for canonical, aliases in (data.get("aliases") or {}).items():
        for a in aliases or []:
            alias_to[str(a).upper()] = str(canonical).upper()
    kinds: dict[str, tuple[str, str]] = {}
    for section, kind in (("etfs", "etf"), ("indices", "index"), ("futures", "future"), ("crypto", "crypto")):
        for sym, name in (data.get(section) or {}).items():
            kinds[str(sym)] = (kind, str(name))
    return {"aliases": {k.upper(): [str(a) for a in v] for k, v in (data.get("aliases") or {}).items()},
            "alias_to": alias_to, "kinds": kinds, "companies": data.get("companies") or {},
            "issuers": {str(k): str(v) for k, v in (data.get("issuers") or {}).items()}}


def canonical(symbol: str) -> str | None:
    """Canonical symbol for any spelling: upper case, '.' and '/' to '-', then aliases (BRK.B, BRKB -> BRK-B).
    Index and FX symbols keep their punctuation (^VIX, DX-Y.NYB, CL=F)."""
    s = str(symbol or "").strip().upper()
    if not s or not _SYMBOL.match(s):
        return None
    cfg = identity_config()
    if s in cfg["kinds"]:
        return s
    if s in cfg["alias_to"]:
        return cfg["alias_to"][s]
    norm = s if s.startswith("^") or "=" in s else s.replace(".", "-").replace("/", "-")
    return cfg["alias_to"].get(norm, norm)


def _pattern_kind(symbol: str) -> str:
    if symbol.startswith("^"):
        return "index"
    if symbol.endswith("=F"):
        return "future"
    if symbol.endswith("-USD"):
        return "crypto"
    return "other"


# ── Sources (each read once per request, cached briefly) ──────────────────────────────────────────────
def _cached(key: str, load: Any) -> Any:
    now = time.monotonic()
    with _lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < _CACHE_SECONDS:
            return hit[1]
    value = load()
    with _lock:
        _cache[key] = (now, value)
    return value


def clear_cache() -> None:
    with _lock:
        _cache.clear()


def _table(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name = ?", (name,)).fetchone() is not None


def _bars(conn: sqlite3.Connection) -> dict[str, dict[str, Any]]:
    if not _table(conn, "price_bars"):
        return {}
    return {t: {"first_session": str(a)[:10], "last_session": str(b)[:10], "bars": n, "_last_ts": b}
            for t, a, b, n in conn.execute("SELECT ticker, MIN(timestamp), MAX(timestamp), COUNT(*) FROM price_bars "
                                           "WHERE tenant_id = 'default' AND timeframe = '1d' AND close > 0 GROUP BY ticker")}


def _latest_closes(conn: sqlite3.Connection, bars: dict[str, dict[str, Any]], symbols: list[str]) -> dict[str, float]:
    """Close of each symbol's latest daily bar (primary-key lookups on the timestamp found by ``_bars``)."""
    out: dict[str, float] = {}
    for sym in symbols:
        ts = (bars.get(sym) or {}).get("_last_ts")
        if ts is None:
            continue
        row = conn.execute("SELECT close FROM price_bars WHERE tenant_id = 'default' AND ticker = ? AND timeframe = '1d' "
                           "AND timestamp = ?", (sym, ts)).fetchone()
        if row and row[0] is not None:
            out[sym] = float(row[0])
    return out


def _metadata_kinds(conn: sqlite3.Connection) -> dict[str, str]:
    if not _table(conn, "ticker_metadata"):
        return {}
    out: dict[str, str] = {}
    for t, a in conn.execute("SELECT ticker, asset_type FROM ticker_metadata"):
        kind = {"equity": "company", "etf": "etf"}.get(str(a), _pattern_kind(str(t)))
        out.setdefault(str(t), kind)
    return out


def _ranges(conn: sqlite3.Connection) -> dict[str, dict[str, str]]:
    if not _table(conn, "price_range_forecasts"):
        return {}
    out: dict[str, dict[str, str]] = {}
    for t, m, s in conn.execute("SELECT ticker, method, MAX(feature_session) FROM price_range_forecasts GROUP BY ticker, method"):
        out.setdefault(str(t), {})[str(m)] = str(s)
    return out


def _latest_by(conn: sqlite3.Connection, table: str, sym_col: str, date_col: str, where: str = "") -> dict[str, dict[str, Any]]:
    if not _table(conn, table):
        return {}
    return {str(t): {"latest": str(d)[:10] if d else None, "rows": n} for t, d, n in conn.execute(
        f"SELECT {sym_col}, MAX({date_col}), COUNT(*) FROM {table} {where} GROUP BY {sym_col}")}


def _tiers(conn: sqlite3.Connection) -> dict[str, str]:
    """symbol -> market-data tier (the first tier that lists it), as the nightly job resolves it."""
    from app.market_data.config import load_config, resolve_universe

    try:
        universe = resolve_universe(conn, load_config())
    except Exception:
        return {}
    out: dict[str, str] = {}
    for tier, symbols in universe.items():
        for s in symbols:
            out.setdefault(str(s), tier)
    return out


def _live() -> set[str]:
    try:
        from app.research_publication.live_universe import live_universe

        return set(live_universe())
    except Exception:
        return set()


def _core() -> set[str]:
    try:
        from app.market_data.coverage import core_symbols

        return set(core_symbols())
    except Exception:
        return set()


def _fundamentals() -> dict[str, dict[str, Any]]:
    from app.research import fundamentals as FN

    out = {}
    for c in FN.load_fundamentals(include_history=False).get("companies") or []:
        out[str(c["ticker"]).upper()] = c
    return out


def _industry_members() -> set[str]:
    try:
        from app.research import industry_research as IR

        return {str(c["ticker"]).upper() for c in IR.load_industries(limit=500).get("companies") or []}
    except Exception:
        return set()


def _subscriptions(conn: sqlite3.Connection) -> set[str]:
    from app.market_data.coverage import coverage_symbols

    try:
        return set(coverage_symbols(conn))
    except sqlite3.Error:
        return set()


def _sources(conn: sqlite3.Connection) -> dict[str, Any]:
    bars = _bars(conn)
    latest_session = max((b["last_session"] for b in bars.values()), default=None)
    from app.market_data.freshness import _reference_sessions

    try:
        sessions = _reference_sessions(conn, limit=30)
    except sqlite3.Error:
        sessions = []
    from app.market_data.config import load_config

    try:
        max_lag = int(load_config()["freshness"]["max_lag_sessions"])
    except Exception:
        max_lag = 2
    return {
        "max_lag": max_lag, "bars": bars, "sessions": sessions, "latest_session": sessions[-1] if sessions else latest_session,
        "meta_kinds": _metadata_kinds(conn), "ranges": _ranges(conn), "tiers": _tiers(conn),
        "observations": _latest_by(conn, "simulation_observations_v1", "symbol", "session"),
        "discovery": _latest_by(conn, "discovery_candidates", "symbol", "as_of_date", "WHERE tenant_id = 'default'"),
        "predictions": _latest_by(conn, "predictions", "ticker", "timestamp"),
        "subscriptions": _subscriptions(conn), "live": _live(), "core": _core(),
        "fundamentals": _fundamentals(), "industry": _industry_members(),
    }


# ── Records ────────────────────────────────────────────────────────────────────────────────────────────
def _range_status(methods: dict[str, str]) -> dict[str, Any] | None:
    if not methods:
        return None
    from app.contracts.outputs import OUTPUTS

    status_by_method = {o.method: o.status for o in OUTPUTS if o.method and o.method.startswith("price_range/")}
    rows = [{"method": m, "status": status_by_method.get(m, "retired"), "latest_session": s} for m, s in sorted(methods.items())]
    prod = [r for r in rows if r["status"] == "production"]
    return {"production": prod[0] if prod else None, "methods": rows}


def _record(sym: str, src: dict[str, Any], closes: dict[str, float]) -> dict[str, Any]:
    from app.research import fundamentals as FN

    cfg = identity_config()
    fund = src["fundamentals"].get(sym)
    meta = FN.COMPANY_METADATA.get(sym) or {}
    conf_company = cfg["companies"].get(sym) or {}
    if sym in cfg["kinds"]:
        kind, name = cfg["kinds"][sym]
        id_source = "config"
    elif fund or meta:
        kind, name, id_source = "company", (fund or {}).get("name") or meta.get("name"), "fundamentals"
    elif conf_company:
        kind, name, id_source = "company", conf_company.get("name"), "config"
    elif sym in src["meta_kinds"]:
        kind, name, id_source = src["meta_kinds"][sym], None, "ticker_metadata"
    else:
        kind, name, id_source = _pattern_kind(sym), None, "none"
    sector = (fund or {}).get("sector") or meta.get("sector") or conf_company.get("sector")
    industry = (fund or {}).get("industry") or meta.get("industry") or conf_company.get("industry")

    bars = src["bars"].get(sym)
    sessions = src["sessions"]
    history = None
    if bars:
        behind = len([s for s in sessions if s > bars["last_session"]]) if sessions else None
        history = {k: v for k, v in bars.items() if not k.startswith("_")}
        history.update(sessions_behind=behind, current=behind is not None and behind <= src["max_lag"])
    ranges = _range_status(src["ranges"].get(sym, {}))
    tier = src["tiers"].get(sym)
    live = sym in src["live"]
    sub = sym in src["subscriptions"]
    has_fund = bool(fund and (fund.get("filings_known_count") or 0) > 0)
    prod_range = bool(ranges and ranges["production"])

    if kind in ("company", "etf") and (has_fund or prod_range or name):
        listed, why = True, ("fundamentals" if has_fund else "price range" if prod_range else "identity")
    else:
        listed, why = False, ("not a company or ETF" if kind not in ("company", "etf") else "no identity or research coverage")

    return {
        "symbol": sym,
        "aliases": cfg["aliases"].get(sym, []),
        "kind": kind,
        "name": name,
        "sector": sector,
        "industry": industry,
        "issuer_cik": cfg["issuers"].get(sym),
        "identity_source": id_source,
        "directory": {"listed": listed, "reason": why},
        "monitoring": {"monitored": bool(tier or live), "tier": tier, "live_bars": live, "subscription": sub,
                       "core": sym in src["core"]},
        "history": history,
        "latest_observation": ({"session": bars["last_session"], "close": closes.get(sym)} if bars else None),
        "calculations": {
            "price_range": ranges,
            "simulation_observation": (src["observations"].get(sym) or {}).get("latest"),
            "discovery_screens": src["discovery"].get(sym),
            "technical_predictions": src["predictions"].get(sym),
            "market_regime": "on_request" if bars else None,
        },
        "fundamentals": ({"available": has_fund, "filings_count": fund.get("filings_known_count", 0),
                          "first_filed": fund.get("filings_first_filed"), "latest_filed": fund.get("filings_latest_filed")}
                         if fund else {"available": False}),
        "research": {"dossier": has_fund or prod_range, "industry_benchmark": sym in src["industry"]},
    }


def _registry_symbols(src: dict[str, Any]) -> set[str]:
    cfg = identity_config()
    syms = set(src["core"]) | src["live"] | src["subscriptions"] | set(src["fundamentals"]) | set(src["ranges"])
    syms |= set(cfg["kinds"]) | set(cfg["companies"])
    syms |= {s for s, t in src["tiers"].items() if t in ("macro", "active", "coverage")}
    return {c for c in (canonical(s) for s in syms) if c}


def _db_key(conn: sqlite3.Connection) -> str:
    row = conn.execute("PRAGMA database_list").fetchone()
    return str(row[2] if row else id(conn))


def build(conn: sqlite3.Connection, *, scope: str = "registry") -> list[dict[str, Any]]:
    key = _db_key(conn)
    src = _cached(f"{key}:sources", lambda: _sources(conn))
    syms = _registry_symbols(src)
    if scope == "observed":
        syms |= {c for c in (canonical(s) for s in src["bars"]) if c}
    ordered = sorted(syms)
    closes = _cached(f"{key}:closes:{scope}", lambda: _latest_closes(conn, src["bars"], [s for s in ordered if s in src["bars"]]))
    return [_record(s, src, closes) for s in ordered]


def summary(records: list[dict[str, Any]]) -> dict[str, Any]:
    def count(pred: Any) -> int:
        return sum(1 for r in records if pred(r))
    return {
        "securities": len(records),
        "by_kind": {k: count(lambda r, k=k: r["kind"] == k) for k in KINDS if count(lambda r, k=k: r["kind"] == k)},
        "listed": count(lambda r: r["directory"]["listed"]),
        "monitored": count(lambda r: r["monitoring"]["monitored"]),
        "live_bars": count(lambda r: r["monitoring"]["live_bars"]),
        "with_current_history": count(lambda r: (r["history"] or {}).get("current")),
        "with_fundamentals": count(lambda r: r["fundamentals"]["available"]),
        "with_production_range": count(lambda r: bool((r["calculations"]["price_range"] or {}).get("production"))),
        "listed_not_monitored": count(lambda r: r["directory"]["listed"] and not r["monitoring"]["monitored"]),
        "monitored_not_listed": count(lambda r: r["monitoring"]["monitored"] and not r["directory"]["listed"]),
    }


def list_securities(conn: sqlite3.Connection, *, scope: str = "registry", kind: str | None = None,
                    listed: bool | None = None, monitored: bool | None = None, q: str | None = None,
                    limit: int = 200, offset: int = 0) -> dict[str, Any]:
    records = build(conn, scope=scope)
    full = summary(records)
    rows = records
    if kind:
        rows = [r for r in rows if r["kind"] == kind]
    if listed is not None:
        rows = [r for r in rows if r["directory"]["listed"] is listed]
    if monitored is not None:
        rows = [r for r in rows if r["monitoring"]["monitored"] is monitored]
    if q:
        needle = q.strip().upper()
        rows = [r for r in rows if needle in r["symbol"] or needle in str(r["name"] or "").upper()
                or any(needle == a.upper() for a in r["aliases"])]
    return {"contract": CONTRACT, "scope": scope, "summary": full, "total": len(rows), "limit": limit,
            "offset": offset, "aliases": identity_config()["aliases"], "securities": rows[offset:offset + limit]}


def get_security(conn: sqlite3.Connection, symbol: str) -> dict[str, Any] | None:
    sym = canonical(symbol)
    if not sym:
        return None
    rec = next((r for r in build(conn, scope="observed") if r["symbol"] == sym), None)
    if rec is None:
        return None
    return {"contract": CONTRACT, "requested": symbol, "resolved_from_alias": sym != str(symbol).strip().upper(), **rec}
