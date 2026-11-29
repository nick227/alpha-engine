"""Can the stored ML models run on production data today? (read-only diagnostic)

For each horizon with a passed-gate model: the newest such model, its age against the
expiration gate, and — with the strict production FeatureBuilder (default-tenant bars,
macro_series FRED, staleness limits) — how many of that model's features are available per
ticker on the next decision date. Never relaxes the gate: an expired model is reported as
expired, and coverage is still measured so the gap is visible before retraining.

    python -m app.ml.inference_readiness [--tickers AAPL,MSFT]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_MAX_AGE_DAYS = 30
DEFAULT_MIN_COVERAGE = 0.8
READY_SHARE = 0.9  # share of tickers that must meet min coverage


def _strategy_limits(conn: sqlite3.Connection, horizon: str) -> tuple[int, float]:
    try:
        rows = conn.execute("SELECT config_json FROM strategies WHERE strategy_type = 'ml_factor'").fetchall()
    except sqlite3.OperationalError:
        rows = []
    for (cfg_json,) in rows:
        cfg = json.loads(cfg_json or "{}")
        if str(cfg.get("horizon")) == horizon:
            return int(cfg.get("max_model_age_days", DEFAULT_MAX_AGE_DAYS)), float(
                cfg.get("min_feature_coverage", DEFAULT_MIN_COVERAGE))
    return DEFAULT_MAX_AGE_DAYS, DEFAULT_MIN_COVERAGE


def readiness(db_path: str, *, tickers: list[str], as_of: date | None = None,
              model_tenant: str | None = None) -> dict[str, Any]:
    from app.discovery.autonomous import decision_date
    from app.market_data.freshness import _reference_sessions
    from app.ml.feature_builder import FeatureBuilder
    from app.ml.predict import _fred_max_age_days

    tenant = model_tenant or os.getenv("ML_MODEL_TENANT") or "ml_train"
    conn = sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        sessions = _reference_sessions(conn)
        if as_of is None:
            if not sessions:
                return {"ready": False, "reason": "no market reference sessions", "horizons": {}}
            as_of = date.fromisoformat(decision_date(sessions[-1]))
        horizons = [r[0] for r in conn.execute(
            "SELECT DISTINCT horizon FROM ml_models WHERE tenant_id = ? AND passed_gate = 1 ORDER BY 1", (tenant,))]
        out: dict[str, Any] = {"as_of": as_of.isoformat(), "model_tenant": tenant, "feature_tenant": "default",
                               "tickers": len(tickers), "horizons": {}}
        fb = FeatureBuilder(db_path=db_path, tenant_id="default", strict=True, fred_source="auto",
                            fred_max_age_days=_fred_max_age_days())
        try:
            for h in horizons:
                m = conn.execute("SELECT model_id, created_at, train_start, train_end, model_accuracy, ic_score, "
                                 "weights_json FROM ml_models WHERE tenant_id = ? AND horizon = ? AND passed_gate = 1 "
                                 "ORDER BY created_at DESC LIMIT 1", (tenant, h)).fetchone()
                max_age, min_cov = _strategy_limits(conn, h)
                created = datetime.fromisoformat(str(m["created_at"]).replace(" ", "T")).replace(tzinfo=timezone.utc)
                age = (datetime.now(timezone.utc) - created).days
                names = json.loads(m["weights_json"]).get("feature_names", [])
                missing: Counter[str] = Counter()
                covs = []
                for t in tickers:
                    feats, _ = fb.build(t, as_of, h)
                    have = [n for n in names if n in feats]
                    covs.append(len(have) / len(names) if names else 0.0)
                    missing.update(n for n in names if n not in feats)
                meeting = sum(c >= min_cov for c in covs)
                within = age <= max_age
                share = meeting / len(covs) if covs else 0.0
                out["horizons"][h] = {
                    "model_id": m["model_id"], "created_at": m["created_at"], "train_window": [m["train_start"], m["train_end"]],
                    "model_accuracy": m["model_accuracy"], "ic_score": m["ic_score"],
                    "age_days": age, "max_age_days": max_age, "within_age_gate": within,
                    "model_features": len(names), "min_feature_coverage": min_cov,
                    "tickers_meeting_coverage": meeting, "median_coverage": sorted(covs)[len(covs) // 2] if covs else None,
                    "missing_features": dict(missing.most_common()),
                    "ready": bool(within and share >= READY_SHARE),
                    "blocking": [r for r, bad in (("model_expired", not within),
                                                  ("feature_coverage", share < READY_SHARE)) if bad],
                }
        finally:
            fb.close()
        out["ready"] = any(v["ready"] for v in out["horizons"].values())
        return out
    finally:
        conn.close()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    ap.add_argument("--tickers", default="", help="default: the live universe")
    a = ap.parse_args()
    from app.research_publication.live_universe import live_universe

    tickers = [t.strip().upper() for t in a.tickers.split(",") if t.strip()] or live_universe()
    print(json.dumps(readiness(a.db, tickers=tickers), indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
