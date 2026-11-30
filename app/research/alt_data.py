"""Local loaders for non-price research series (research only; nothing here runs on Railway).

    python -m app.research.alt_data industry      # SIC codes from Polygon ticker details (existing key, paced 5/min)
    python -m app.research.alt_data wiki-map      # ticker -> English Wikipedia article via Wikidata (P414/P249)
    python -m app.research.alt_data wiki-views    # daily pageviews from the Wikimedia REST API, 2015 onward
    python -m app.research.alt_data apewisdom     # daily snapshot of Reddit mention counts (forward-only; cron)
    python -m app.research.alt_data status

Everything lands in observations.db next to the FRED vintages:
  ticker_attributes(ticker, sic_code, sic_description, industry, as_of, fetched_at, status)
      SIC as Polygon reports it on the ticker's last session in pit.db. Industry membership is treated as
      static over the 2-year panel (a documented assumption, not a vintage).
  wiki_articles(ticker, qid, article, exchange, label, fetched_at, views_status)
  observations(series='apewisdom_mentions' | 'apewisdom_upvotes' | 'apewisdom_rank', entity=ticker,
      applies_at=UTC fetch day, available_at=fetch timestamp)
      ApeWisdom publishes current counts only (no history, no published API terms; collected for personal
      research at the user's direction, once a day, never redistributed). A timestamped available_at is
      later than its own date string, so it is first used by the next session (no same-day use).
  observations(series='wiki_pageviews', entity=ticker, applies_at=UTC day D, available_at=D+1)
      Wikimedia publishes a UTC day's counts within hours of its end (19:00 New York), so day D is known by
      the close of session D+1; the dataset joins it with available_at <= session (next-session rule).
Keys are never printed; Polygon errors are redacted. Wikimedia requests carry a generic User-Agent.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from typing import Any

from app.research import observations as O
from app.research.pit_data import BASE, WAREHOUSE, _get, _key

UA = "alpha-engine-research/1.0 (local research client; python-urllib)"
WIKI_START = "2015-07-01"            # first day of the Wikimedia REST per-article pageview series
DDL = """
CREATE TABLE IF NOT EXISTS ticker_attributes (
    ticker TEXT PRIMARY KEY, sic_code TEXT, sic_description TEXT, industry TEXT, as_of TEXT, fetched_at TEXT,
    status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wiki_articles (
    ticker TEXT PRIMARY KEY, qid TEXT, article TEXT, exchange TEXT, label TEXT, fetched_at TEXT);
CREATE TABLE IF NOT EXISTS wiki_failures (ticker TEXT PRIMARY KEY, article TEXT, error TEXT, at TEXT);
"""
APEWISDOM = "https://apewisdom.io/api/v1.0/filter/all-stocks/page/{page}"

# SIC (4-digit) -> a small set of industry groups. Ranges are inclusive; first match wins.
SIC_GROUPS: list[tuple[str, list[tuple[int, int]]]] = [
    ("healthcare", [(2830, 2836), (3840, 3851), (5047, 5047), (5122, 5122), (8000, 8099), (8731, 8731)]),
    ("technology", [(3570, 3579), (3600, 3699), (3812, 3812), (3820, 3829), (7370, 7379)]),
    ("energy", [(1300, 1399), (2900, 2999), (4610, 4619), (4920, 4925), (5171, 5172)]),
    ("utilities", [(4900, 4919), (4926, 4999)]),
    ("telecom_media", [(4800, 4899), (2700, 2799), (7800, 7899)]),
    ("real_estate", [(6500, 6599), (6798, 6798)]),
    ("financials", [(6000, 6499), (6700, 6797), (6799, 6799)]),
    ("materials", [(1000, 1299), (1400, 1499), (2400, 2499), (2600, 2699), (2800, 2829), (2837, 2899),
                   (3200, 3399)]),
    ("industrials", [(1500, 1799), (3400, 3569), (3580, 3599), (3700, 3811), (3813, 3819), (3830, 3839),
                     (3852, 3899), (4000, 4599), (4700, 4799), (8700, 8730), (8732, 8799)]),
    ("consumer", [(100, 999), (2000, 2399), (2500, 2599), (3000, 3199), (3900, 3999), (5000, 5999),
                  (7000, 7369), (7380, 7799), (7900, 7999), (8100, 8699), (8800, 8999)]),
]


def industry_group(sic: str | int | None) -> str | None:
    try:
        code = int(str(sic).strip())
    except (TypeError, ValueError):
        return None
    for name, ranges in SIC_GROUPS:
        if any(lo <= code <= hi for lo, hi in ranges):
            return name
    return "other"


def connect() -> sqlite3.Connection:
    conn = O.connect()
    conn.executescript(DDL)
    return conn


def universe(dataset: str = "pit_v2") -> list[str]:
    import pandas as pd

    from app.research.pit_features import DATASETS

    parts = sorted((DATASETS / dataset).glob("year=*/part-0.parquet"))
    return sorted(set().union(*(set(pd.read_parquet(p, columns=["ticker"]).ticker) for p in parts)))


# ── industry (Polygon SIC) ─────────────────────────────────────────────────────────────────────────────

def load_industry(conn: sqlite3.Connection, tickers: list[str], *, pace_s: float = 12.5, log=print) -> dict[str, int]:
    """Resumable: tickers already recorded are skipped. One request per ticker at <= 5/minute."""
    key = _key()
    pit = sqlite3.connect(f"file:{WAREHOUSE}?mode=ro", uri=True)
    last = dict(pit.execute("SELECT ticker, MAX(d) FROM pit_bars GROUP BY ticker"))
    done = {r[0] for r in conn.execute("SELECT ticker FROM ticker_attributes")}
    todo = [t for t in tickers if t not in done]
    counts = {"done_before": len(done & set(tickers)), "fetched": 0, "not_found": 0, "no_sic": 0}
    for i, t in enumerate(todo):
        as_of = last.get(t)
        url = f"{BASE}/v3/reference/tickers/{urllib.parse.quote(t)}" + (f"?date={as_of}" if as_of else "")
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        try:
            r = (_get(url, key).get("results") or {})
            sic = r.get("sic_code")
            status = "ok" if sic else "no_sic"
            conn.execute("INSERT OR REPLACE INTO ticker_attributes VALUES (?,?,?,?,?,?,?)",
                         (t, sic, r.get("sic_description"), industry_group(sic), as_of, now, status))
            counts["fetched" if sic else "no_sic"] += 1
        except RuntimeError as exc:
            if "HTTP 404" not in str(exc):
                raise
            conn.execute("INSERT OR REPLACE INTO ticker_attributes VALUES (?,?,?,?,?,?,?)",
                         (t, None, None, None, as_of, now, "not_found"))
            counts["not_found"] += 1
        conn.commit()
        if i % 50 == 0:
            log(json.dumps({"industry": f"{i + 1}/{len(todo)}", **counts}))
        time.sleep(pace_s)
    return counts


# ── Wikipedia ──────────────────────────────────────────────────────────────────────────────────────────

SPARQL = """
SELECT ?item ?itemLabel ?ticker ?exchangeLabel ?article WHERE {
  VALUES ?exchange { wd:Q13677 wd:Q82059 wd:Q846626 wd:Q2632892 wd:Q1145521 }
  ?item p:P414 ?st . ?st ps:P414 ?exchange ; pq:P249 ?ticker .
  FILTER NOT EXISTS { ?st pq:P582 ?ended }
  ?article schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> .
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
}"""


def _http_json(url: str, *, data: bytes | None = None, headers: dict | None = None, retries: int = 5) -> Any:
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, data=data, headers={"User-Agent": UA, **(headers or {})})
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code in (429, 500, 502, 503, 504):
                time.sleep(5 * (attempt + 1))
                continue
            raise
        except urllib.error.URLError:
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"giving up on {url.split('?')[0]}")


def load_wiki_map(conn: sqlite3.Connection, tickers: list[str]) -> dict[str, Any]:
    """Ticker -> article through Wikidata: items listed on NYSE / Nasdaq / NYSE American / NYSE Arca / Cboe BZX
    with ticker symbol (P249) qualifiers that have no end date (P582), and an English Wikipedia article.
    A ticker claimed by several items is left unmapped (ambiguous)."""
    url = "https://query.wikidata.org/sparql?" + urllib.parse.urlencode({"query": SPARQL, "format": "json"})
    res = _http_json(url, headers={"Accept": "application/sparql-results+json"})
    claims: dict[str, set[tuple[str, str, str, str]]] = {}
    for b in res["results"]["bindings"]:
        t = b["ticker"]["value"].strip().upper().replace(".", "")
        art = urllib.parse.unquote(b["article"]["value"].rsplit("/", 1)[-1])
        claims.setdefault(t, set()).add((b["item"]["value"].rsplit("/", 1)[-1], art,
                                         b.get("exchangeLabel", {}).get("value", ""), b.get("itemLabel", {}).get("value", "")))
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    wanted = {t.upper().replace(".", ""): t for t in tickers}
    mapped = ambiguous = 0
    for norm, t in wanted.items():
        c = claims.get(norm)
        if not c:
            continue
        if len({x[0] for x in c}) > 1:
            ambiguous += 1
            continue
        qid, art, ex, label = sorted(c)[0]
        conn.execute("INSERT OR REPLACE INTO wiki_articles VALUES (?,?,?,?,?,?)", (t, qid, art, ex, label, now))
        mapped += 1
    conn.commit()
    return {"universe": len(tickers), "wikidata_tickers": len(claims), "mapped": mapped, "ambiguous": ambiguous,
            "mapped_share": round(mapped / max(len(tickers), 1), 4)}


def load_wiki_views(conn: sqlite3.Connection, *, end: str | None = None, pace_s: float = 1.0, log=print) -> dict[str, int]:
    """Daily user pageviews per mapped article, WIKI_START..end (default yesterday UTC). Resumable per ticker;
    an article that keeps failing is recorded in wiki_failures and skipped (rerun to retry)."""
    end = end or (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    have = {r[0] for r in conn.execute("SELECT DISTINCT entity FROM observations WHERE series = 'wiki_pageviews'")}
    arts = [(t, a) for t, a in conn.execute("SELECT ticker, article FROM wiki_articles ORDER BY ticker") if t not in have]
    rows_total = failed = 0
    for i, (t, art) in enumerate(arts):
        url = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/"
               f"{urllib.parse.quote(art.replace(' ', '_'), safe='')}/daily/{WIKI_START.replace('-', '')}00/"
               f"{end.replace('-', '')}00")
        try:
            res = _http_json(url) or {"items": []}
        except (RuntimeError, urllib.error.HTTPError) as exc:
            conn.execute("INSERT OR REPLACE INTO wiki_failures VALUES (?,?,?,?)",
                         (t, art, str(exc)[:200], datetime.now(timezone.utc).isoformat(timespec="seconds")))
            conn.commit()
            failed += 1
            time.sleep(30)
            continue
        conn.execute("DELETE FROM wiki_failures WHERE ticker = ?", (t,))
        rows = []
        for it in res.get("items", []):
            d = f"{it['timestamp'][:4]}-{it['timestamp'][4:6]}-{it['timestamp'][6:8]}"
            avail = (date.fromisoformat(d) + timedelta(days=1)).isoformat()
            rows.append(("wiki_pageviews", t, d, avail, float(it["views"]), "wikimedia_rest", json.dumps({"article": art})))
        O.upsert(conn, rows)
        conn.commit()
        rows_total += len(rows)
        if i % 100 == 0:
            log(json.dumps({"wiki_views": f"{i + 1}/{len(arts)}", "rows": rows_total}))
        time.sleep(pace_s)
    return {"articles": len(arts), "rows": rows_total, "failed": failed}


def collect_apewisdom(conn: sqlite3.Connection, *, max_pages: int = 20, pace_s: float = 2.0) -> dict[str, Any]:
    """One snapshot of every page of the all-stocks filter (100 tickers per page)."""
    fetched = datetime.now(timezone.utc).isoformat(timespec="seconds")
    day = fetched[:10]
    rows, page, pages = [], 1, 1
    while page <= min(pages, max_pages):
        res = _http_json(APEWISDOM.format(page=page)) or {}
        pages = int(res.get("pages") or 1)
        for r in res.get("results") or []:
            t = str(r.get("ticker", "")).strip().upper()
            if not t:
                continue
            for series, field in (("apewisdom_mentions", "mentions"), ("apewisdom_upvotes", "upvotes"),
                                  ("apewisdom_rank", "rank")):
                try:
                    v = float(r.get(field))
                except (TypeError, ValueError):
                    continue
                rows.append((series, t, day, fetched, v, fetched, json.dumps({"page": page})))
        page += 1
        time.sleep(pace_s)
    O.upsert(conn, rows)
    conn.commit()
    return {"fetched_at": fetched, "pages": min(pages, max_pages), "tickers": len({r[1] for r in rows}), "rows": len(rows)}


def status(conn: sqlite3.Connection) -> dict[str, Any]:
    return {
        "industry": dict(conn.execute("SELECT status, COUNT(*) FROM ticker_attributes GROUP BY 1")),
        "industry_groups": dict(conn.execute("SELECT COALESCE(industry, '-'), COUNT(*) FROM ticker_attributes GROUP BY 1")),
        "wiki_mapped": conn.execute("SELECT COUNT(*) FROM wiki_articles").fetchone()[0],
        "wiki_failures": conn.execute("SELECT COUNT(*) FROM wiki_failures").fetchone()[0],
        "apewisdom": conn.execute("SELECT COUNT(DISTINCT applies_at), COUNT(DISTINCT entity) FROM observations "
                                  "WHERE series = 'apewisdom_mentions'").fetchone(),
        "wiki_views": conn.execute("SELECT COUNT(DISTINCT entity), COUNT(*), MIN(applies_at), MAX(applies_at) "
                                   "FROM observations WHERE series = 'wiki_pageviews'").fetchone(),
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["industry", "wiki-map", "wiki-views", "apewisdom", "status"])
    ap.add_argument("--dataset", default="pit_v2")
    a = ap.parse_args()
    conn = connect()
    if a.cmd == "industry":
        print(json.dumps(load_industry(conn, universe(a.dataset))))
    elif a.cmd == "wiki-map":
        print(json.dumps(load_wiki_map(conn, universe(a.dataset))))
    elif a.cmd == "wiki-views":
        print(json.dumps(load_wiki_views(conn)))
    elif a.cmd == "apewisdom":
        print(json.dumps(collect_apewisdom(conn)))
    else:
        print(json.dumps(status(conn), default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
