"""Read-only inventory of what each local or snapshotted Alpha Engine store actually holds.

For every SQLite store given: row counts per table, and for the tables research depends on, the measured
coverage and quality facts Phase 1 needs before any dataset is built:

* price stores (``price_bars``, ``pit_bars``, legacy ``price_data``): per tenant/timeframe rows, tickers,
  first/last session, timestamp formats, weekend rows, non-positive closes, duplicate sessions and how
  many duplicates disagree on the close;
* ``macro_series``: per series rows, date range, last fetch, source;
* ``events`` / ``raw_events`` / ``scored_events``: per source rows, time range, timestamp formats;
* production research outputs (``feature_snapshot``, discovery, predictions, price ranges): sessions
  covered and rows per session, so it is clear which historical comparisons they can support;
* ``pit_tickers`` / ``pit_days``: universe composition and download completeness;
* ``fundamentals_snapshot``: rows and dates (filing vs fetch meaning is a documented open question).

The report is deterministic for a given store (sorted keys, no wall-clock fields inside the facts) and
carries a ``fingerprint``: sha256 of the canonical JSON of the facts, so two runs over the same bytes can be
compared. Stores are opened ``mode=ro`` with ``query_only``; nothing is written to them.

    python -m app.research.data_inventory report --db ~/alpha-research/warehouse/pit.db --db ... [--out f.json]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

# Timestamp shapes seen across adapters, classified in SQL (GLOB) so large tables are not pulled into Python.
TS_FORMATS = (
    ("date", "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]"),
    ("midnight_utc_offset", "????-??-??T00:00:00+00:00"),
    ("midnight_z", "????-??-??T00:00:00Z"),
    ("iso_offset", "????-??-??T??:??:??*+??:??"),
    ("iso_z", "????-??-??T??:??:??*Z"),
    ("iso_naive", "????-??-??T??:??:??*"),
    ("space_naive", "????-??-?? ??:??:??*"),
)


def _ts_case(col: str) -> str:
    arms = " ".join(f"WHEN {col} GLOB '{g}' THEN '{name}'" for name, g in TS_FORMATS)
    return f"CASE {arms} ELSE 'other' END"


def open_readonly(path: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{Path(path).expanduser()}?mode=ro", uri=True)
    conn.execute("PRAGMA query_only = 1")
    return conn


def _tables(conn: sqlite3.Connection) -> dict[str, list[str]]:
    names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")]
    return {n: [r[1] for r in conn.execute(f'PRAGMA table_info("{n}")')] for n in names}


def _one(conn: sqlite3.Connection, sql: str, args: tuple = ()) -> Any:
    return conn.execute(sql, args).fetchone()


def _rows(conn: sqlite3.Connection, sql: str, args: tuple = ()) -> list[tuple]:
    return conn.execute(sql, args).fetchall()


def _formats(conn: sqlite3.Connection, table: str, col: str, where: str = "1", args: tuple = ()) -> dict[str, int]:
    return {k: n for k, n in _rows(conn, f"SELECT {_ts_case(col)} AS f, COUNT(*) FROM {table} WHERE {where} "
                                          f"GROUP BY f ORDER BY f", args)}


# ── per-table probes ────────────────────────────────────────────────────────────────────────────────────

def price_bars(conn: sqlite3.Connection) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for tenant, tf, n, tickers, first, last in _rows(
            conn, "SELECT tenant_id, timeframe, COUNT(*), COUNT(DISTINCT ticker), MIN(substr(timestamp,1,10)), "
                  "MAX(substr(timestamp,1,10)) FROM price_bars GROUP BY 1, 2 ORDER BY 1, 2"):
        key = f"{tenant}/{tf}"
        w, a = "tenant_id = ? AND timeframe = ?", (tenant, tf)
        rec: dict[str, Any] = {"rows": n, "tickers": tickers, "first": first, "last": last,
                               "timestamp_formats": _formats(conn, "price_bars", "timestamp", w, a),
                               "non_positive_close": _one(conn, f"SELECT COUNT(*) FROM price_bars WHERE {w} "
                                                                f"AND NOT close > 0", a)[0]}
        if tf == "1d":
            rec["weekend_rows"] = _one(conn, f"SELECT COUNT(*) FROM price_bars WHERE {w} AND "
                                             f"strftime('%w', substr(timestamp,1,10)) IN ('0','6')", a)[0]
            dup, disagree, big = _one(conn, f"""SELECT COUNT(*), SUM(hi > lo * (1 + 1e-6)), SUM(hi > lo * 1.02) FROM (
                SELECT MAX(close) hi, MIN(close) lo FROM price_bars WHERE {w}
                GROUP BY ticker, substr(timestamp,1,10) HAVING COUNT(*) > 1)""", a)
            rec["duplicate_sessions"] = dup
            rec["duplicate_sessions_close_disagrees"] = int(disagree or 0)
            rec["duplicate_sessions_close_disagrees_gt_2pct"] = int(big or 0)
            per = _rows(conn, f"SELECT c FROM (SELECT ticker, COUNT(DISTINCT substr(timestamp,1,10)) c "
                              f"FROM price_bars WHERE {w} GROUP BY ticker) ORDER BY c", a)
            if per:
                v = [r[0] for r in per]
                rec["sessions_per_ticker"] = {"min": v[0], "median": v[len(v) // 2], "max": v[-1],
                                              "tickers_ge_252": sum(x >= 252 for x in v),
                                              "tickers_ge_756": sum(x >= 756 for x in v)}
        out[key] = rec
    return out


def pit(conn: sqlite3.Connection, tables: dict[str, list[str]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if "pit_bars" in tables:
        n, tickers, first, last, dates = _one(conn, "SELECT COUNT(*), COUNT(DISTINCT ticker), MIN(d), MAX(d), "
                                                    "COUNT(DISTINCT d) FROM pit_bars")
        per_day = [r[0] for r in _rows(conn, "SELECT COUNT(*) FROM pit_bars GROUP BY d ORDER BY 1")]
        out["pit_bars"] = {"rows": n, "tickers": tickers, "first": first, "last": last, "sessions": dates,
                           "tickers_per_session": {"min": per_day[0], "median": per_day[len(per_day) // 2],
                                                   "max": per_day[-1]} if per_day else None,
                           "non_positive_close": _one(conn, "SELECT COUNT(*) FROM pit_bars WHERE NOT c > 0")[0],
                           "duplicate_sessions": _one(conn, "SELECT COUNT(*) FROM (SELECT 1 FROM pit_bars "
                                                            "GROUP BY d, ticker HAVING COUNT(*) > 1)")[0],
                           "adjustment_basis": "recorded nowhere in the store; pit_data downloads adjusted=true "
                                               "(split-adjusted, not dividend-adjusted)"}
    if "pit_days" in tables:
        out["pit_days"] = {s: n for s, n in _rows(conn, "SELECT status, COUNT(*) FROM pit_days GROUP BY 1 ORDER BY 1")}
    if "pit_tickers" in tables:
        out["pit_tickers"] = {
            "by_type": {str(t): n for t, n in _rows(conn, "SELECT type, COUNT(*) FROM pit_tickers GROUP BY 1 "
                                                          "ORDER BY 2 DESC LIMIT 12")},
            "common_stock_active": _one(conn, "SELECT COUNT(*) FROM pit_tickers WHERE type='CS' AND active=1")[0],
            "common_stock_delisted": _one(conn, "SELECT COUNT(*) FROM pit_tickers WHERE type='CS' AND active=0")[0]}
    return out


def legacy_price_data(conn: sqlite3.Connection) -> dict[str, Any]:
    n, tickers, first, last = _one(conn, "SELECT COUNT(*), COUNT(DISTINCT ticker), MIN(substr(date,1,10)), "
                                         "MAX(substr(date,1,10)) FROM price_data")
    return {"rows": n, "tickers": tickers, "first": first, "last": last,
            "date_formats": _formats(conn, "price_data", "date")}


def macro(conn: sqlite3.Connection) -> dict[str, Any]:
    return {s: {"rows": n, "first": a, "last": b, "last_fetched": f, "sources": src}
            for s, n, a, b, f, src in _rows(
                conn, "SELECT series_id, COUNT(*), MIN(date), MAX(date), MAX(fetched_at), "
                      "GROUP_CONCAT(DISTINCT source) FROM macro_series GROUP BY 1 ORDER BY 1")}


def events(conn: sqlite3.Connection, table: str, src_col: str, ts_col: str) -> dict[str, Any]:
    out = {}
    for src, n, a, b in _rows(conn, f"SELECT {src_col}, COUNT(*), MIN({ts_col}), MAX({ts_col}) FROM {table} "
                                    f"GROUP BY 1 ORDER BY 1"):
        out[str(src)] = {"rows": n, "first": a, "last": b,
                         "timestamp_formats": _formats(conn, table, ts_col, f"{src_col} IS ?", (src,))}
    return out


def scored_events(conn: sqlite3.Connection) -> dict[str, Any]:
    """scored_events has no time column of its own: its time is the raw event's, so report via the join."""
    return {str(cat): {"rows": n, "tickers": k, "first": a, "last": b, "scorer_versions": v}
            for cat, n, k, a, b, v in _rows(
                conn, "SELECT s.category, COUNT(*), COUNT(DISTINCT s.primary_ticker), MIN(r.timestamp), "
                      "MAX(r.timestamp), GROUP_CONCAT(DISTINCT s.scorer_version) FROM scored_events s "
                      "LEFT JOIN raw_events r ON r.id = s.raw_event_id GROUP BY 1 ORDER BY 1")}


def event_time_quality(conn: sqlite3.Connection) -> dict[str, Any]:
    """Rows whose event timestamp is later than the time the row was written: values that cannot have been
    known at their stated time (leakage risk if joined as-of the event timestamp)."""
    n, after, beyond = _one(conn, "SELECT COUNT(*), SUM(substr(timestamp,1,19) > substr(created_at,1,19)), "
                                  "SUM(substr(timestamp,1,10) > substr(created_at,1,10)) FROM events")
    by = {str(s): k for s, k in _rows(conn, "SELECT source, COUNT(*) FROM events WHERE substr(timestamp,1,10) > "
                                            "substr(created_at,1,10) GROUP BY 1 ORDER BY 1")}
    return {"rows": n, "timestamp_after_created_at": int(after or 0), "dated_after_created_day": int(beyond or 0),
            "dated_after_created_day_by_source": by}


def by_session(conn: sqlite3.Connection, table: str, date_col: str, where: str = "1") -> dict[str, Any]:
    n, sessions, first, last = _one(conn, f"SELECT COUNT(*), COUNT(DISTINCT substr({date_col},1,10)), "
                                          f"MIN(substr({date_col},1,10)), MAX(substr({date_col},1,10)) "
                                          f"FROM {table} WHERE {where}")
    per = [r[0] for r in _rows(conn, f"SELECT COUNT(*) FROM {table} WHERE {where} "
                                     f"GROUP BY substr({date_col},1,10) ORDER BY 1")]
    rec: dict[str, Any] = {"rows": n, "sessions": sessions, "first": first, "last": last}
    if per:
        rec["rows_per_session"] = {"min": per[0], "median": per[len(per) // 2], "max": per[-1]}
    return rec


def feature_snapshot(conn: sqlite3.Connection, cols: list[str]) -> dict[str, Any]:
    rec = by_session(conn, "feature_snapshot", "as_of_date")
    feats = [c for c in cols if c not in ("id", "symbol", "as_of_date")]
    filled = _one(conn, "SELECT " + ", ".join(f"AVG({c} IS NOT NULL)" for c in feats) + " FROM feature_snapshot")
    rec["columns"] = feats
    rec["filled_share"] = {c: round(float(v or 0), 4) for c, v in zip(feats, filled)}
    rec["symbols"] = _one(conn, "SELECT COUNT(DISTINCT symbol) FROM feature_snapshot")[0]
    # Sessions per calendar year: which historical comparison universes can be reconstructed.
    rec["sessions_by_year"] = {y: n for y, n in _rows(
        conn, "SELECT substr(as_of_date,1,4), COUNT(DISTINCT as_of_date) FROM feature_snapshot GROUP BY 1 ORDER BY 1")}
    return rec


def discovery(conn: sqlite3.Connection, tables: dict[str, list[str]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if "discovery_candidates" in tables:
        out["candidates_by_source"] = {
            str(s): {"rows": n, "first": a, "last": b, "strategies": k}
            for s, n, a, b, k in _rows(conn, "SELECT json_extract(metadata_json,'$.source'), COUNT(*), MIN(as_of_date), "
                                             "MAX(as_of_date), COUNT(DISTINCT strategy_type) FROM discovery_candidates "
                                             "GROUP BY 1 ORDER BY 1")}
    if "discovery_candidate_outcomes" in tables:
        out["outcomes"] = {f"{h}s": {"rows": n, "completed": c, "first_entry": a, "last_exit": b}
                           for h, n, c, a, b in _rows(conn, "SELECT horizon_days, COUNT(*), SUM(exit_close IS NOT NULL), "
                                                            "MIN(entry_date), MAX(exit_date) FROM discovery_candidate_outcomes "
                                                            "GROUP BY 1 ORDER BY 1")}
    return out


def predictions(conn: sqlite3.Connection, tables: dict[str, list[str]]) -> dict[str, Any]:
    out: dict[str, Any] = {"by_mode_source": {
        f"{m}/{s}": {"rows": n, "first": a, "last": b, "strategies": k}
        for m, s, n, a, b, k in _rows(conn, "SELECT mode, json_extract(feature_snapshot_json,'$.source'), COUNT(*), "
                                            "MIN(substr(timestamp,1,10)), MAX(substr(timestamp,1,10)), "
                                            "COUNT(DISTINCT strategy_id) FROM predictions GROUP BY 1, 2 ORDER BY 1, 2")}}
    if "prediction_outcomes" in tables:
        out["outcomes"] = {"rows": _one(conn, "SELECT COUNT(*) FROM prediction_outcomes")[0],
                           "quarantined": _one(conn, "SELECT COUNT(*) FROM prediction_outcomes "
                                                     "WHERE COALESCE(is_quarantined,0)=1")[0]
                           if "is_quarantined" in tables["prediction_outcomes"] else None}
    return out


def fundamentals(conn: sqlite3.Connection) -> dict[str, Any]:
    n, tickers, a, b = _one(conn, "SELECT COUNT(*), COUNT(DISTINCT ticker), MIN(as_of_date), MAX(as_of_date) "
                                  "FROM fundamentals_snapshot")
    return {"rows": n, "tickers": tickers, "first": a, "last": b,
            "as_of_date_meaning": "unverified (filing date vs fetch date); unusable for point-in-time research until settled"}


def ml(conn: sqlite3.Connection, tables: dict[str, list[str]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if "ml_models" in tables:
        out["models"] = {f"{t}/{h}": {"models": n, "last_train_end": e}
                         for t, h, n, e in _rows(conn, "SELECT tenant_id, horizon, COUNT(*), MAX(train_end) FROM ml_models "
                                                       "GROUP BY 1, 2 ORDER BY 1, 2")}
    if "ml_learning_rows" in tables:
        out["learning_rows"] = {f"{t}/{h}": {"rows": n, "first": a, "last": b, "with_label": y}
                                for t, h, n, a, b, y in _rows(
                                    conn, "SELECT tenant_id, horizon, COUNT(*), MIN(substr(timestamp,1,10)), "
                                          "MAX(substr(timestamp,1,10)), SUM(future_return IS NOT NULL) "
                                          "FROM ml_learning_rows GROUP BY 1, 2 ORDER BY 1, 2")}
    return out


PROBES: list[tuple[str, Callable[[sqlite3.Connection, dict[str, list[str]]], Any], tuple[str, ...]]] = [
    ("price_bars", lambda c, t: price_bars(c), ("price_bars",)),
    ("pit", pit, ()),
    ("price_data_legacy", lambda c, t: legacy_price_data(c), ("price_data",)),
    ("macro_series", lambda c, t: macro(c), ("macro_series",)),
    ("events", lambda c, t: events(c, "events", "source", "timestamp"), ("events",)),
    ("raw_events", lambda c, t: events(c, "raw_events", "source", "timestamp"), ("raw_events",)),
    ("scored_events", lambda c, t: scored_events(c), ("scored_events",)),
    ("events_time_quality", lambda c, t: event_time_quality(c), ("events",)),
    ("feature_snapshot", lambda c, t: feature_snapshot(c, t["feature_snapshot"]), ("feature_snapshot",)),
    ("discovery", discovery, ("discovery_candidates",)),
    ("predictions", predictions, ("predictions",)),
    ("price_range_forecasts", lambda c, t: by_session(c, "price_range_forecasts", "feature_session"),
     ("price_range_forecasts",)),
    ("fundamentals_snapshot", lambda c, t: fundamentals(c), ("fundamentals_snapshot",)),
    ("ml", ml, ()),
]


def inventory(path: str | Path, *, hash_file: bool = False) -> dict[str, Any]:
    """Facts about one store. Deterministic for identical bytes; `fingerprint` hashes the facts."""
    p = Path(path).expanduser()
    conn = open_readonly(p)
    try:
        tables = _tables(conn)
        facts: dict[str, Any] = {"table_rows": {t: _one(conn, f'SELECT COUNT(*) FROM "{t}"')[0] for t in tables}}
        for name, probe, needs in PROBES:
            if all(t in tables for t in needs) and any(facts["table_rows"].get(t) for t in (needs or tables)):
                facts[name] = probe(conn, tables)
        facts = {k: v for k, v in facts.items() if v}
        facts["empty_tables"] = sorted(t for t, n in facts["table_rows"].items() if n == 0)
    finally:
        conn.close()
    canonical = json.dumps(facts, sort_keys=True, separators=(",", ":"), default=str)
    rec: dict[str, Any] = {"store": str(p), "bytes": p.stat().st_size,
                           "fingerprint": hashlib.sha256(canonical.encode()).hexdigest(), "facts": facts}
    if hash_file:
        h = hashlib.sha256()
        with p.open("rb") as f:
            for chunk in iter(lambda: f.read(1 << 22), b""):
                h.update(chunk)
        rec["sha256"] = h.hexdigest()
    return rec


def scan_files(root: str | Path) -> dict[str, Any]:
    """Raw dump folders (parquet/csv/json): file counts and bytes per subfolder; missing folders are reported."""
    r = Path(root).expanduser()
    if not r.exists():
        return {"path": str(r), "exists": False}
    groups: dict[str, dict[str, int]] = {}
    for f in sorted(r.rglob("*")):
        if f.is_file():
            g = groups.setdefault(str(f.parent.relative_to(r)) or ".", {"files": 0, "bytes": 0})
            g["files"] += 1
            g["bytes"] += f.stat().st_size
    return {"path": str(r), "exists": True, "folders": groups}


def report(dbs: list[str], dirs: list[str], *, hash_files: bool = False) -> dict[str, Any]:
    return {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "stores": [inventory(d, hash_file=hash_files) for d in dbs],
            "folders": [scan_files(d) for d in dirs]}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("report")
    r.add_argument("--db", action="append", default=[], help="SQLite store (repeatable)")
    r.add_argument("--dir", action="append", default=[], help="raw dump folder (repeatable)")
    r.add_argument("--sha256", action="store_true", help="also hash each store file")
    r.add_argument("--out", help="write the JSON report here")
    a = ap.parse_args()
    rep = report(a.db, a.dir, hash_files=a.sha256)
    text = json.dumps(rep, indent=1, sort_keys=True, default=str)
    if a.out:
        Path(a.out).expanduser().write_text(text)
        for s in rep["stores"]:
            print(s["store"], s["fingerprint"][:16], len(s["facts"].get("table_rows", {})), "tables")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
