"""Stock-specific price-range forecasts (price_range/v2).

The one forecasting method that passed a walk-forward test in the 2026-11-29 assessment: a
volatility-scaled range. For ticker i at the close of session T and horizon H sessions,

    sigma_i  = sqrt(0.5 s63^2 + 0.5 s252^2): the stock's 63-session daily volatility shrunk toward its own
               252-session volatility (v2; v1 used s63 alone and under-covered low-volatility stocks)
    z_q      = empirical quantile q of standardized H-session outcomes  r / (sigma * sqrt(H)),
               pooled over the universe, using ONLY outcomes realized by T
    range_q  = close_T * (1 + z_q * sigma_i * sqrt(H))

reported at q = 10/25/50/75/90% (80% and 50% ranges plus the median). The median is historical drift,
not a directional view; direction carries no validated skill and is reported as such. Nothing else
(price targets, confidence) is produced.

Every run also measures the method's own walk-forward coverage over stored history (historical
simulation), and the evaluation stage scores matured forecasts (forward coverage). Daily moves beyond
+/-40% are treated as data discontinuities and excluded from volatility and calibration.

    python -m app.forecast.price_range --once [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np

from app.market_data.bars_store import session_bars

METHOD = "price_range/v2"
LONG_VOL_WINDOW = 252
LONG_VOL_MIN_OBS = 120
# v1 -> v2 (2026-11-29, survivorship-free panel, 1,000 names, out of sample): interval score improved
# t = -4.7 (5 sessions) and -3.2 (21), coverage spread across volatility quintiles 6.1 -> 2.8 points (5).
TENANT = "default"
HORIZONS = (5, 21)
QUANTILES = (0.10, 0.25, 0.50, 0.75, 0.90)
VOL_WINDOW = 63
VOL_MIN_OBS = 40
LOOKBACK_SESSIONS = 760          # ~3 years of history for calibration
MAX_DAILY_MOVE = 0.40
BACKTEST_SESSIONS = 252          # walk-forward coverage over the last year of stored history
MIN_CALIBRATION = 2000           # pooled standardized outcomes required before forecasting

DDL = """
CREATE TABLE IF NOT EXISTS price_range_forecasts (
    ticker TEXT NOT NULL,
    feature_session TEXT NOT NULL,
    horizon_sessions INTEGER NOT NULL,
    method TEXT NOT NULL,
    run_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    close REAL NOT NULL,
    sigma_daily REAL NOT NULL,
    lower80 REAL NOT NULL, lower50 REAL NOT NULL, median REAL NOT NULL, upper50 REAL NOT NULL, upper80 REAL NOT NULL,
    z_quantiles_json TEXT NOT NULL,
    calibration_n INTEGER NOT NULL,
    calibration_start TEXT, calibration_end TEXT,
    realized_session TEXT, realized_close REAL, inside80 INTEGER, inside50 INTEGER, evaluated_at TEXT,
    experimental_json TEXT,
    PRIMARY KEY (ticker, feature_session, horizon_sessions, method)
);
CREATE INDEX IF NOT EXISTS idx_price_range_session ON price_range_forecasts(feature_session, horizon_sessions);
CREATE TABLE IF NOT EXISTS price_range_calibration (
    run_id TEXT NOT NULL,
    method TEXT NOT NULL,
    horizon_sessions INTEGER NOT NULL,
    computed_at TEXT NOT NULL,
    feature_session TEXT NOT NULL,
    test_start TEXT, test_end TEXT,
    test_dates INTEGER NOT NULL, forecasts INTEGER NOT NULL,
    coverage80 REAL, coverage50 REAL, coverage80_ci_low REAL, coverage80_ci_high REAL,
    mean_width80_pct REAL, mean_width50_pct REAL,
    PRIMARY KEY (run_id, horizon_sessions)
);
"""


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(DDL)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(price_range_forecasts)")}
    if "experimental_json" not in cols:
        conn.execute("ALTER TABLE price_range_forecasts ADD COLUMN experimental_json TEXT")
    if "state_json" not in cols:            # today's state at the forecast (live band check); never served
        conn.execute("ALTER TABLE price_range_forecasts ADD COLUMN state_json TEXT")


# Experimental directional reading attached to 5-session forecasts: the strongest (but unsupported)
# pre-registered directional hypothesis, H01 short-term reversal. Relative to the universe, not absolute.
REVERSAL_HORIZON = 5


def reversal_readings(closes: np.ndarray, tickers: list[str], at: int) -> dict[str, dict[str, Any]]:
    """Percentile of each name's 5-session return across the universe at `at` (0 = weakest)."""
    if at < REVERSAL_HORIZON:
        return {}
    with np.errstate(invalid="ignore", divide="ignore"):
        r5 = closes[at] / closes[at - REVERSAL_HORIZON] - 1.0
    ok = np.isfinite(r5)
    if ok.sum() < 10:
        return {}
    ranks = r5[ok].argsort().argsort() / (ok.sum() - 1)
    out, k = {}, 0
    for j, t in enumerate(tickers):
        if ok[j]:
            p = float(ranks[k]); k += 1
            tilt = ("above the universe median" if p <= 1 / 3 else
                    "below the universe median" if p >= 2 / 3 else "no tilt (middle third)")
            out[t] = {"signal": "H01 short-term reversal", "return_5_sessions": float(r5[j]), "percentile": p,
                      "tilt": tilt, "relative_to": "the active universe, next 5 sessions", "qualified": False}
    return out


# ── data ──────────────────────────────────────────────────────────────────────

def load_closes(conn: sqlite3.Connection, tickers: list[str], through: str,
                sessions: int = LOOKBACK_SESSIONS + VOL_WINDOW + 30) -> tuple[list[str], np.ndarray, list[str]]:
    """(session dates, close matrix [dates x tickers] with NaN gaps, tickers kept). One bar per weekday
    session; the canonical-timestamp row wins over legacy duplicates of the same date."""
    by: dict[str, dict[str, float]] = {}
    for t in tickers:
        series = session_bars(conn, t, through=through, last=sessions, tenant=TENANT)
        if series:
            by[t] = {d: float(c) for d, c in series}
    dates = sorted({d for s in by.values() for d in s})[-sessions:]
    kept = sorted(by)
    m = np.full((len(dates), len(kept)), np.nan)
    idx = {d: i for i, d in enumerate(dates)}
    for j, t in enumerate(kept):
        for d, v in by[t].items():
            if d in idx:
                m[idx[d], j] = v
    return dates, m, kept


def daily_vol(closes: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(returns with discontinuities removed, trailing VOL_WINDOW std at each row)."""
    import warnings

    warnings.filterwarnings("ignore", message="Degrees of freedom <= 0", category=RuntimeWarning)
    with np.errstate(invalid="ignore", divide="ignore"):
        r = closes[1:] / closes[:-1] - 1.0
    r = np.vstack([np.full((1, closes.shape[1]), np.nan), r])
    r[np.abs(r) > MAX_DAILY_MOVE] = np.nan
    sig = np.full_like(r, np.nan)
    for i in range(VOL_WINDOW, len(r)):
        w = r[i - VOL_WINDOW + 1:i + 1]
        n = np.sum(~np.isnan(w), axis=0)
        s = np.nanstd(w, axis=0, ddof=1)
        sig[i] = np.where(n >= VOL_MIN_OBS, s, np.nan)
    import pandas as pd

    long = pd.DataFrame(r).rolling(LONG_VOL_WINDOW, min_periods=LONG_VOL_MIN_OBS).std().values
    blended = np.sqrt(0.5 * sig ** 2 + 0.5 * np.where(np.isfinite(long), long, sig) ** 2)
    return r, blended


def standardized_outcomes(closes: np.ndarray, sig: np.ndarray, rets: np.ndarray, h: int, *, upto: int) -> np.ndarray:
    """z = (close[d+h]/close[d] - 1) / (sigma[d] sqrt(h)) for every d with d + h <= upto (realized by row upto),
    skipping windows that contain a discontinuity."""
    last = upto - h
    if last < 0:
        return np.array([])
    c0, c1, s0 = closes[:last + 1], closes[h:upto + 1], sig[:last + 1]
    with np.errstate(invalid="ignore", divide="ignore"):
        z = (c1 / c0 - 1.0) / (s0 * math.sqrt(h))
    # windows containing a removed discontinuity are excluded
    bad = np.zeros_like(z, dtype=bool)
    for k in range(1, h + 1):
        bad |= np.isnan(rets[k:last + 1 + k])
    z[bad] = np.nan
    return z[np.isfinite(z)]


# ── forecasts ─────────────────────────────────────────────────────────────────

def forecast(dates: list[str], closes: np.ndarray, tickers: list[str], *, at: int | None = None,
             vol: tuple[np.ndarray, np.ndarray] | None = None) -> dict[int, dict[str, Any]]:
    """Forecasts at row `at` (default: last row) for every horizon, from data through that row only.
    `vol` = precomputed daily_vol(closes); row i of it depends only on rows <= i, so it is reusable."""
    at = len(dates) - 1 if at is None else at
    rets, sig = (daily_vol(closes[:at + 1]) if vol is None else (vol[0][:at + 1], vol[1][:at + 1]))
    out: dict[int, dict[str, Any]] = {}
    for h in HORIZONS:
        z = standardized_outcomes(closes[:at + 1], sig, rets, h, upto=at)
        if len(z) < MIN_CALIBRATION:
            out[h] = {"error": f"insufficient calibration sample ({len(z)} < {MIN_CALIBRATION})"}
            continue
        zq = {q: float(np.quantile(z, q)) for q in QUANTILES}
        rows = []
        for j, t in enumerate(tickers):
            c, s = closes[at, j], sig[at, j]
            if not (np.isfinite(c) and np.isfinite(s)):
                continue
            scale = s * math.sqrt(h)
            p = {q: float(c * (1.0 + zq[q] * scale)) for q in QUANTILES}
            rows.append({"ticker": t, "close": float(c), "sigma_daily": float(s), "lower80": p[0.10], "lower50": p[0.25],
                         "median": p[0.50], "upper50": p[0.75], "upper80": p[0.90]})
        out[h] = {"z_quantiles": zq, "calibration_n": int(len(z)), "calibration_start": dates[0],
                  "calibration_end": dates[max(0, at - h)], "rows": rows}
    return out


def backtest_coverage(dates: list[str], closes: np.ndarray, tickers: list[str], h: int,
                      sessions: int = BACKTEST_SESSIONS,
                      vol: tuple[np.ndarray, np.ndarray] | None = None, vol_at=None) -> dict[str, Any]:
    """Walk-forward coverage over the last `sessions` rows: forecasts on non-overlapping dates (every h rows),
    each from data through its own date only, scored against the realized close h sessions later."""
    n = len(dates)
    starts = list(range(max(VOL_WINDOW + h + 50, n - sessions - h), n - h, h))
    hits80, hits50, widths80, widths50, per_date = [], [], [], [], []
    vol = daily_vol(closes) if vol is None and vol_at is None else vol
    for at in starts:
        v = vol_at(at) if vol_at is not None else vol            # vol_at: a scale refitted with data <= at only
        fc = forecast(dates, closes, tickers, at=at, vol=v).get(h, {})
        if "rows" not in fc:
            continue
        d80 = []
        for row in fc["rows"]:
            j = tickers.index(row["ticker"])
            real = closes[at + h, j]
            if not np.isfinite(real):
                continue
            i80 = row["lower80"] <= real <= row["upper80"]
            hits80.append(i80)
            hits50.append(row["lower50"] <= real <= row["upper50"])
            widths80.append((row["upper80"] - row["lower80"]) / row["close"])
            widths50.append((row["upper50"] - row["lower50"]) / row["close"])
            d80.append(i80)
        if d80:
            per_date.append(np.mean(d80))
    if not hits80:
        return {"horizon_sessions": h, "test_dates": 0, "forecasts": 0}
    # date-clustered bootstrap for the coverage interval (same-day outcomes move together)
    rng = np.random.default_rng(0)
    pd_ = np.array(per_date)
    boots = [pd_[rng.integers(0, len(pd_), len(pd_))].mean() for _ in range(1000)] if len(pd_) > 1 else [pd_.mean()]
    return {"horizon_sessions": h, "test_start": dates[starts[0]], "test_end": dates[min(n - 1, starts[-1] + h)],
            "test_dates": len(per_date), "forecasts": len(hits80), "coverage80": float(np.mean(hits80)),
            "coverage50": float(np.mean(hits50)), "coverage80_ci95": [float(np.percentile(boots, 2.5)),
                                                                       float(np.percentile(boots, 97.5))],
            "mean_width80_pct": float(np.mean(widths80)), "mean_width50_pct": float(np.mean(widths50))}


# ── persistence ───────────────────────────────────────────────────────────────

def persist(conn: sqlite3.Connection, fc: dict[int, dict[str, Any]], backtests: list[dict[str, Any]], *,
            session: str, run_id: str, now: str, method: str = METHOD,
            states: dict[str, dict[str, Any]] | None = None) -> dict[str, int]:
    written = 0
    for h, f in fc.items():
        if "rows" not in f:
            continue
        zq = json.dumps({str(q): v for q, v in f["z_quantiles"].items()})
        for r in f["rows"]:
            exp = r.get("experimental")
            cur = conn.execute(
                "INSERT OR IGNORE INTO price_range_forecasts (ticker, feature_session, horizon_sessions, method, run_id, "
                "created_at, close, sigma_daily, lower80, lower50, median, upper50, upper80, z_quantiles_json, "
                "calibration_n, calibration_start, calibration_end, experimental_json, state_json) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (r["ticker"], session, h, method, run_id, now, r["close"], r["sigma_daily"], r["lower80"], r["lower50"],
                 r["median"], r["upper50"], r["upper80"], zq, f["calibration_n"], f["calibration_start"],
                 f["calibration_end"], json.dumps(exp) if exp else None,
                 json.dumps(states[r["ticker"]]) if states and r["ticker"] in states else None))
            written += cur.rowcount
    for b in backtests:
        if not b.get("forecasts"):
            continue
        conn.execute(
            "INSERT OR REPLACE INTO price_range_calibration VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, method, b["horizon_sessions"], now, session, b["test_start"], b["test_end"], b["test_dates"],
             b["forecasts"], b["coverage80"], b["coverage50"], b["coverage80_ci95"][0], b["coverage80_ci95"][1],
             b["mean_width80_pct"], b["mean_width50_pct"]))
    return {"forecasts_written": written}


def evaluate_matured(conn: sqlite3.Connection, *, now: str) -> dict[str, int]:
    """Score forecasts whose horizon has passed: realized close h stored sessions after the feature session."""
    if conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'price_range_forecasts'").fetchone() is None:
        return {"evaluated": 0, "pending": 0}
    pending = conn.execute("SELECT ticker, feature_session, horizon_sessions, method, lower80, upper80, lower50, upper50 "
                           "FROM price_range_forecasts WHERE evaluated_at IS NULL").fetchall()
    done = 0
    cache: dict[tuple[str, str], list[tuple[str, float]]] = {}
    for t, s, h, m, l80, u80, l50, u50 in pending:
        key = (t, s)
        if key not in cache:   # the shared session reader: same canonical-row rule as every other stage
            cache[key] = [(d, float(c)) for d, c in session_bars(conn, t, since=s, tenant=TENANT) if d > s][:80]
        after = cache[key]
        if len(after) < h:
            continue
        d, real = after[h - 1]
        conn.execute("UPDATE price_range_forecasts SET realized_session = ?, realized_close = ?, inside80 = ?, "
                     "inside50 = ?, evaluated_at = ? WHERE ticker = ? AND feature_session = ? AND horizon_sessions = ? "
                     "AND method = ?", (d, real, int(l80 <= real <= u80), int(l50 <= real <= u50), now, t, s, h, m))
        done += 1
    return {"evaluated": done, "pending": len(pending) - done}


# ── job ───────────────────────────────────────────────────────────────────────

def _shadow(conn: sqlite3.Connection, session: str) -> dict[str, Any]:
    """Shadow methods for index/sector ETFs; any failure is recorded and never affects the served method."""
    try:
        from app.forecast.range_shadow import shadow_forecasts

        return shadow_forecasts(conn, session)
    except Exception as exc:  # recorded, never silent, never fatal
        return {"state": "failed", "error": f"{type(exc).__name__}: {exc}"[:300]}


def status_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "price-range-status.json"


def read_status(db_path: str) -> dict[str, Any] | None:
    try:
        return json.loads(status_path(db_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _write_status(db_path: str, rec: dict[str, Any]) -> None:
    p = status_path(db_path)
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(rec, indent=2, sort_keys=True, default=str), encoding="utf-8")
    os.replace(tmp, p)


def run(db_path: str, *, today: date | None = None, dry_run: bool = False, trigger: str = "manual") -> dict[str, Any]:
    from app.jobs import pipeline_control
    from app.market_data.config import resolve_universe
    from app.market_data.freshness import StaleDataError, require_fresh

    today = today or datetime.now(timezone.utc).date()
    now = datetime.now(timezone.utc).isoformat()
    run_id = f"rng_{uuid.uuid4().hex[:12]}"
    from app.forecast import range_band as RB

    rec: dict[str, Any] = {"run_id": run_id, "method": RB.SERVED_METHOD, "trigger": trigger, "dry_run": dry_run,
                           "started_at": now}
    lock = None if dry_run else pipeline_control.try_lock(db_path)
    if not dry_run and lock is None:
        rec.update(state="skipped", reason="writer_lock_held")
        _write_status(db_path, rec)
        return rec
    try:
        conn = sqlite3.connect(db_path, timeout=60, isolation_level=None)
        try:
            report = require_fresh(conn, tiers=["macro", "active"], today=today)
            session = report["reference"]["latest_session"]
            tickers = [t for t in resolve_universe(conn).get("active", []) if not t.startswith("^")]
            dates, closes, kept = load_closes(conn, tickers, session)
            if not dates or dates[-1] != session:
                raise StaleDataError(f"no bars for {session}", report)
            vol = daily_vol(closes)
            fc = forecast(dates, closes, kept, vol=vol)          # price_range/v2: scored shadow from the switch on
            # served (price_range/v2-cluster/v1): the 5-session range widened after big moves, v2's 21-session range
            try:
                served_5 = RB.served_forecast(dates, closes, kept, vol)
            except ValueError as exc:                            # never v2 under the served name
                served_5 = {"error": f"clustering scale unavailable: {exc}"}
            served = {RB.CLUSTER_H: served_5, 21: fc[21]}
            # forecasts only for tickers whose own last bar is the session
            current = {t for j, t in enumerate(kept) if np.isfinite(closes[-1, j])}
            readings = reversal_readings(closes, kept, len(dates) - 1)
            m1 = RB.move1(vol[0][-1], vol[1][-1])
            states = {t: {"move1": float(m1[j])} for j, t in enumerate(kept) if np.isfinite(m1[j])}
            for out in (fc, served):
                for h, f in out.items():
                    if "rows" in f:
                        f["rows"] = [r for r in f["rows"] if r["ticker"] in current]
                        if h == REVERSAL_HORIZON:
                            for r in f["rows"]:
                                r["experimental"] = readings.get(r["ticker"])
            backtests = [backtest_coverage(dates, closes, kept, h, vol=vol) for h in HORIZONS]
            served_backtests = [RB.backtest(dates, closes, kept, vol) if "rows" in served_5 else {"horizon_sessions": 5},
                                backtests[1]]
            shadow = _shadow(conn, session)                # recorded and scored, never served (range_shadow.py)
            rec["shadow"] = {k: v for k, v in shadow.items() if k != "methods"}
            if "methods" in shadow:
                rec["shadow"]["forecasts"] = {m: {h: len(f.get("rows", [])) for h, f in fc_.items()}
                                              for m, (fc_, _) in shadow["methods"].items()}
            summary = lambda bts: {b["horizon_sessions"]: {k: b.get(k) for k in (     # noqa: E731
                "forecasts", "coverage80", "coverage50", "coverage80_ci95", "mean_width80_pct")} for b in bts}
            rec.update(feature_session=session, tickers=len(tickers),
                       forecasts={h: len(f.get("rows", [])) for h, f in served.items()},
                       errors={h: f["error"] for h, f in served.items() if "error" in f},
                       backtest=summary(served_backtests),
                       v2_shadow={"method": METHOD, "forecasts": {h: len(f.get("rows", [])) for h, f in fc.items()},
                                  "backtest": summary(backtests)})
            if not dry_run:
                ensure_schema(conn)  # executescript commits on its own: never inside the transaction below
                conn.execute("BEGIN IMMEDIATE")
                try:
                    rec["persisted"] = persist(conn, served, served_backtests, session=session, run_id=run_id, now=now,
                                               method=RB.SERVED_METHOD, states=states)
                    rec["v2_shadow"]["persisted"] = persist(conn, fc, backtests, session=session,
                                                            run_id=f"{run_id}-v2", now=now, states=states)
                    if "methods" in shadow:
                        from app.forecast import range_shadow as RS

                        conn.execute("SAVEPOINT shadow")    # a shadow failure never rolls back the served method
                        try:
                            rec["shadow"]["persisted"] = {
                                m: persist(conn, fc_, bt, session=session, run_id=f"{run_id}-{RS.RUN_SUFFIX[m]}",
                                           now=now, method=m)["forecasts_written"]
                                for m, (fc_, bt) in shadow["methods"].items()}
                            conn.execute("RELEASE shadow")
                        except Exception as exc:
                            conn.execute("ROLLBACK TO shadow")
                            conn.execute("RELEASE shadow")
                            rec["shadow"].update(state="failed", error=f"{type(exc).__name__}: {exc}"[:300])
                    # scoring matured forecasts belongs to this stage: it needs bars only, so a failed
                    # discovery or predictions stage (which holds back evaluation) no longer withholds it
                    rec["evaluated"] = evaluate_matured(conn, now=now)
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
            rec["state"] = "succeeded" if any("rows" in f and f["rows"] for f in served.values()) else "failed"
            if rec["state"] == "failed":
                rec["error"] = "no forecasts produced"
        finally:
            conn.close()
    except StaleDataError as exc:
        rec.update(state="blocked", reason="stale_inputs", detail=str(exc))
    except Exception as exc:  # recorded, never silent
        rec.update(state="failed", error=f"{type(exc).__name__}: {exc}"[:500])
    finally:
        if lock is not None:
            pipeline_control._release(lock)
    rec["finished_at"] = datetime.now(timezone.utc).isoformat()
    if not dry_run:
        _write_status(db_path, rec)
    return rec


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--once", action="store_true", required=True)
    ap.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    rec = run(a.db, dry_run=a.dry_run)
    print(json.dumps(rec, indent=2, default=str))
    return 0 if rec.get("state") == "succeeded" else 1


if __name__ == "__main__":
    raise SystemExit(main())
