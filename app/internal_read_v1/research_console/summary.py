"""Consolidated Alpha Engine summary (alpha-engine-summary/v1): GET /api/console/summary.

One read-only payload with the strongest *verified* headline numbers, prediction accuracy against
baselines, forecast error, strategy effectiveness and the latest research findings. Every number says
which evidence it is (``forward`` vs ``historical_simulation``) and nothing unverified is promoted:

* ``strongest_experimental`` always lists the strongest available results — validated or not — with
  their figures, sample sizes and limitations: research visibility never depends on validation.
* ``headline.items`` (qualification) only ever holds forward results that pass the validation rule used by the
  recommendation gate (n ≥ 30, Wilson 95% lower bound above the always-up rate of the same windows,
  positive excess over SPY) or a research publication whose holdout beat its baseline out of sample.
  When nothing qualifies, ``headline.status = "no_verified_result"``; nothing is substituted.
* historical simulations are reported with the same statistics but can only ``pass_rule_in_simulation``;
  known data-quality problems are flagged next to the numbers they affect.
* metrics that cannot be computed are listed in ``unavailable`` with the reason.

Reuses: the research-data evidence rules, ``forward_evaluation.wilson`` / ``MIN_SAMPLE`` and
``strategy_forward_performance`` (the gate's own table), Cursor's brief publication reader, stored
``prediction_scores`` and ``strategy_trust``. Pure reads; cached for ``CACHE_SECONDS``.
"""

from __future__ import annotations

import sqlite3
import statistics
import threading
import time
from datetime import datetime, timezone
from typing import Any

from app.internal_read_v1.research_console.common import columns, envelope, fetch_all, fetch_one, table_present

CONTRACT = "alpha-engine-summary/v1"
CACHE_SECONDS = 600
LEGACY_STOP_LOSS = -0.15
SUSPECT_MEAN_5D = 0.05     # a mean 5-session candidate return above 5% is not plausible for liquid equities
# historical replays/backtests were written under the backfill tenant; they are research evidence too
HISTORICAL_TENANT = "backfill"
UP = {"up", "buy", "long", "bullish"}
DOWN = {"down", "sell", "short", "bearish"}

_cache_lock = threading.Lock()
_cache: dict[str, tuple[float, dict[str, Any]]] = {}


# ── shared statistics ─────────────────────────────────────────────────────────

def _rule():
    from app.engine.forward_evaluation import MIN_SAMPLE, wilson

    return MIN_SAMPLE, wilson


def _stats(rows: list[dict[str, Any]], *, evidence: str) -> dict[str, Any]:
    """rows: {hit: bool, signed: float, baseline_hit: bool, excess: float|None}."""
    min_n, wilson = _rule()
    n = len(rows)
    hits = sum(1 for r in rows if r["hit"])
    lo, hi = wilson(hits, n)
    base = sum(1 for r in rows if r["baseline_hit"]) / n if n else None
    signed = [r["signed"] for r in rows if r["signed"] is not None]
    ex = [r["excess"] for r in rows if r.get("excess") is not None]
    mean_ex = sum(ex) / len(ex) if ex else None
    if n < min_n:
        ok, reason = False, f"insufficient_sample ({n} < {min_n})"
    elif lo is None or base is None or lo <= base:
        ok, reason = False, "hit_rate_not_above_baseline"
    elif mean_ex is None:
        ok, reason = False, "excess_return_unavailable"
    elif mean_ex <= 0:
        ok, reason = False, "no_excess_return"
    else:
        ok, reason = True, "passes"
    out = {
        "evidence": evidence, "n": n, "hits": hits, "hit_rate": hits / n if n else None,
        "hit_rate_ci95": [lo, hi], "baseline_always_up": base,
        "edge_vs_baseline": (hits / n - base) if n and base is not None else None,
        "mean_signed_return": sum(signed) / len(signed) if signed else None,
        "median_signed_return": statistics.median(signed) if signed else None,
        "mean_excess_vs_spy": mean_ex, "excess_n": len(ex),
    }
    if evidence == "forward":
        out.update(verified=ok, validation=reason)
    else:
        out.update(verified=False, pass_rule_in_simulation=ok, validation=reason)
    return out


def _sign(direction: Any) -> int | None:
    d = str(direction or "").strip().lower()
    return 1 if d in UP else -1 if d in DOWN else None


def _spy(conn: sqlite3.Connection) -> dict[str, float]:
    rows = fetch_all(conn, "SELECT substr(timestamp, 1, 10) AS d, close FROM price_bars WHERE tenant_id = 'default' "
                           "AND ticker = 'SPY' AND timeframe = '1d' AND close > 0 ORDER BY timestamp") or []
    return {r["d"]: float(r["close"]) for r in rows}


# ── prediction outcomes ──────────────────────────────────────────────────────

def _prediction_rows(conn: sqlite3.Connection, tenant_id: str) -> tuple[list[dict[str, Any]], int]:
    if not (table_present(conn, "prediction_outcomes") and table_present(conn, "predictions")):
        return [], 0
    from app.internal_read_v1.research_data import CATALOG_BY_NAME

    ev = CATALOG_BY_NAME["predictions"].evidence_sql.replace("mode", "p.mode")
    ocols = columns(conn, "prediction_outcomes")
    actual = "o.actual_return" if "actual_return" in ocols else "NULL"
    quar = "COALESCE(o.is_quarantined, 0)" if "is_quarantined" in ocols else "0"
    key = "o.idempotency_key" if "idempotency_key" in ocols else "NULL"
    target = "json_extract(p.feature_snapshot_json, '$.target')" if "feature_snapshot_json" in columns(conn, "predictions") else "NULL"
    rows = fetch_all(conn, f"""
        SELECT p.strategy_id, p.horizon, ({ev}) AS evidence_kind, p.prediction, o.direction_correct,
               o.return_pct, {actual} AS actual_return, o.residual_alpha, {quar} AS quarantined,
               {key} AS okey, {target} AS target
        FROM prediction_outcomes o JOIN predictions p ON p.id = o.prediction_id
        WHERE o.tenant_id IN (?, ?)""", (tenant_id, HISTORICAL_TENANT)) or []
    out, quarantined = [], 0
    for r in rows:
        if r["quarantined"]:
            quarantined += 1
            continue
        sign = _sign(r["prediction"])
        forward_eval = str(r["okey"] or "").startswith("forward_eval/v1:")
        # forward_eval rows store the signed return and the raw move separately; legacy rows store the raw move
        raw = r["actual_return"] if forward_eval and r["actual_return"] is not None else r["return_pct"]
        if sign is None or raw is None:
            continue
        excess = r["residual_alpha"] if forward_eval else None  # legacy residual_alpha was never computed (0.0)
        if r["target"] == "excess_vs_spy" and excess is not None:
            signed, baseline_hit = excess, (excess * sign) > 0
        else:
            signed, baseline_hit = sign * float(raw), float(raw) > 0
        out.append({"strategy_id": r["strategy_id"], "horizon": r["horizon"],
                    "evidence": "forward" if r["evidence_kind"] == "forward" else
                                "historical_simulation" if r["evidence_kind"] in ("backtest", "replay") else "unclassified",
                    "hit": bool(r["direction_correct"]), "signed": signed, "baseline_hit": baseline_hit,
                    "excess": excess, "source": "forward_eval/v1" if forward_eval else "legacy"})
    return out, quarantined


def _group(rows: list[dict[str, Any]], keys: tuple[str, ...]) -> list[dict[str, Any]]:
    groups: dict[tuple, list] = {}
    for r in rows:
        groups.setdefault(tuple(r[k] for k in keys), []).append(r)
    out = []
    for k, rs in sorted(groups.items(), key=lambda kv: (-len(kv[1]), kv[0])):
        sources = sorted({r["source"] for r in rs})
        out.append({**dict(zip(keys, k)), **_stats(rs, evidence=k[keys.index("evidence")]), "sources": sources})
    return out


def _pending(conn: sqlite3.Connection, tenant_id: str) -> int | None:
    if not table_present(conn, "predictions"):
        return None
    row = fetch_one(conn, "SELECT COUNT(*) AS n FROM predictions WHERE tenant_id = ? AND mode = 'forward' "
                          "AND scored_outcome_id IS NULL", (tenant_id,))
    return None if row is None else int(row.get("n") or 0)


# ── discovery outcomes ───────────────────────────────────────────────────────

def _discovery(conn: sqlite3.Connection, tenant_id: str, spy: dict[str, float]) -> list[dict[str, Any]]:
    if not table_present(conn, "discovery_candidate_outcomes"):
        return []
    from app.internal_read_v1.research_data import CATALOG_BY_NAME

    ev = CATALOG_BY_NAME["discovery_candidate_outcomes"].evidence_sql
    rows = fetch_all(conn, f"""
        SELECT strategy_type, horizon_days, ({ev}) AS evidence_kind, entry_date, exit_date, return_pct
        FROM discovery_candidate_outcomes
        WHERE tenant_id = ? AND exit_close IS NOT NULL AND return_pct IS NOT NULL""", (tenant_id,)) or []
    groups: dict[tuple, list] = {}
    for r in rows:
        evidence = "forward" if r["evidence_kind"] == "forward" else "historical_simulation"
        s0, s1 = spy.get(str(r["entry_date"])[:10]), spy.get(str(r["exit_date"])[:10])
        ret = float(r["return_pct"])
        groups.setdefault((r["strategy_type"], int(r["horizon_days"]), evidence), []).append({
            "hit": ret > 0, "signed": ret, "baseline_hit": (s1 / s0 - 1.0) > 0 if s0 and s1 else False,
            "excess": ret - (s1 / s0 - 1.0) if s0 and s1 else None,
            "capped": abs(ret - LEGACY_STOP_LOSS) < 1e-9})
    out = []
    for (stype, h, evidence), rs in sorted(groups.items(), key=lambda kv: (kv[0][2], -len(kv[1]))):
        st = _stats(rs, evidence=evidence)
        # long-only picks: the baseline is "SPY rose over the same window"
        st["baseline_definition"] = "share of the same entry/exit windows in which SPY rose"
        capped = sum(r["capped"] for r in rs)
        ex = [r["excess"] for r in rs if r["excess"] is not None]
        flags = []
        if capped:
            flags.append(f"{capped} returns carry the legacy close-based -15% stop-loss cap (losses understated)")
        if h == 5 and st["mean_signed_return"] is not None and st["mean_signed_return"] > SUSPECT_MEAN_5D:
            flags.append("implausible mean 5-session return: price data contamination (unadjusted splits, mock rows)")
        out.append({"strategy": stype, "horizon_sessions": h, **st,
                    "median_excess_vs_spy": statistics.median(ex) if ex else None,
                    "capped_returns": capped, "quality": "suspect" if flags else "ok", "quality_flags": flags})
    return out


# ── stored aggregates reused as-is ───────────────────────────────────────────

def _forward_performance(conn: sqlite3.Connection, tenant_id: str) -> list[dict[str, Any]]:
    if not table_present(conn, "strategy_forward_performance"):
        return []
    rows = fetch_all(conn, "SELECT * FROM strategy_forward_performance WHERE tenant_id = ? "
                           "ORDER BY validated_edge DESC, n DESC", (tenant_id,)) or []
    return [{"strategy": r["strategy_id"], "horizon": r["horizon"], "family": r["family"], "evidence": "forward",
             "n": r["n"], "hit_rate": r["hit_rate"], "hit_rate_ci95": [r.get("hit_rate_ci_low"), r.get("hit_rate_ci_high")],
             "baseline_always_up": r.get("baseline_hit_rate"), "mean_signed_return": r.get("mean_signed_return"),
             "mean_excess_vs_spy": r.get("mean_excess_return"), "verified": bool(r["validated_edge"]),
             "validation": r["reason"], "window": [r.get("first_session"), r.get("last_exit")],
             "computed_at": r["computed_at"]} for r in rows]


def _forecast_error(conn: sqlite3.Connection, tenant_id: str) -> dict[str, Any]:
    out: dict[str, Any] = {"forward": None, "historical_simulation": []}
    if table_present(conn, "prediction_scores"):
        rows = fetch_all(conn, """
            SELECT strategy_id, COUNT(*) AS n, AVG(direction_hit_rate) AS direction_hit_rate,
                   AVG(ABS(total_return_error)) AS mean_abs_total_return_error, AVG(magnitude_error) AS mean_magnitude_error,
                   AVG(sync_rate) AS mean_sync_rate, MIN(created_at) AS first, MAX(created_at) AS last
            FROM prediction_scores WHERE tenant_id IN (?, ?) GROUP BY strategy_id ORDER BY n DESC""",
                          (tenant_id, HISTORICAL_TENANT)) or []
        out["historical_simulation"] = [{**r, "evidence": "historical_simulation",
                                         "source": "prediction_scores (forecast-series scoring of backfill runs)"} for r in rows]
    return out


def _calibration(conn: sqlite3.Connection, tenant_id: str) -> list[dict[str, Any]]:
    if not table_present(conn, "strategy_trust"):
        return []
    rows = fetch_all(conn, """
        SELECT strategy_id, horizon, sample_size, realized_accuracy, mean_confidence, brier, calibration_score,
               evidence_start_at, evidence_end_at FROM strategy_trust WHERE tenant_id IN (?, ?)
        ORDER BY sample_size DESC""", (tenant_id, HISTORICAL_TENANT)) or []
    return [{**r, "evidence": "historical_simulation", "source": "strategy_trust"} for r in rows]


def _ml(conn: sqlite3.Connection) -> dict[str, Any]:
    if not table_present(conn, "ml_models"):
        return {"dataset_status": "unavailable"}
    import os

    tenant = os.getenv("ML_MODEL_TENANT") or "ml_train"
    row = fetch_one(conn, """
        SELECT COUNT(*) AS models, COALESCE(SUM(passed_gate), 0) AS passed_training_gate, MAX(created_at) AS newest,
               SUM(CASE WHEN julianday('now') - julianday(created_at) <= 30 AND passed_gate = 1 THEN 1 ELSE 0 END) AS servable,
               SUM(CASE WHEN baseline_accuracy = 0 THEN 1 ELSE 0 END) AS without_baseline
        FROM ml_models WHERE tenant_id = ?""", (tenant,)) or {}
    return {"model_tenant": tenant, **row, "inference_active": bool(row.get("servable")),
            "note": "stored validation metrics are in-sample holdouts from training; out-of-sample walk-forward "
                    "validation runs in the local research lab and is not stored in production"}


# ── findings ─────────────────────────────────────────────────────────────────

def _lifecycle(conn: sqlite3.Connection) -> dict[str, Any] | None:
    if not table_present(conn, "research_runs"):
        return None
    from app.jobs.research_lifecycle import completion

    row = fetch_one(conn, "SELECT MAX(market_session) AS s FROM research_runs WHERE stage = 'evaluation' "
                          "AND state = 'succeeded'")
    session = (row or {}).get("s")
    return completion(conn, session) if session else {"market_session": None, "complete": False}


def _publication(conn: sqlite3.Connection, tenant_id: str) -> dict[str, Any]:
    from app.internal_read_v1.research_console.brief import _publication as brief_publication

    pub = brief_publication(conn, tenant_id)
    holdout = pub.get("holdout") or {}
    verified = pub.get("verdict") == "beat_baseline"
    return {"strategy": pub.get("strategy"), "market_date": pub.get("as_of"), "dataset_status": pub.get("dataset_status"),
            "verdict": pub.get("verdict"), "holdout_hit_rate": holdout.get("precision"),
            "baseline_always_up": holdout.get("baseline_rate"), "holdout_signals": holdout.get("signals"),
            "holdout_window": [holdout.get("start"), holdout.get("end")], "evidence": "historical_simulation",
            "verified": verified, "call_count": pub.get("call_count")}


def _compute(conn: sqlite3.Connection, tenant_id: str) -> dict[str, Any]:
    spy = _spy(conn)
    pred_rows, quarantined = _prediction_rows(conn, tenant_id)
    accuracy = _group(pred_rows, ("evidence", "horizon"))
    by_strategy = _group(pred_rows, ("evidence", "strategy_id", "horizon"))
    forward_perf = _forward_performance(conn, tenant_id)
    discovery = _discovery(conn, tenant_id, spy)
    publication = _publication(conn, tenant_id)
    lifecycle = _lifecycle(conn)
    ml = _ml(conn)
    from app.internal_read_v1.research_console.forecasts import _forward as range_forward, _historical as range_hist

    ranges = ({"historical_simulation": range_hist(conn, None), "forward": range_forward(conn, None)}
              if table_present(conn, "price_range_forecasts") else None)
    pending = _pending(conn, tenant_id)

    verified = [dict(p, kind="strategy_forward_evidence") for p in forward_perf if p["verified"]]
    if publication["verified"]:
        verified.append({"kind": "research_publication", **publication})
    headline = {"status": "verified" if verified else "no_verified_result", "items": verified,
                "rule": "forward evidence only: n >= 30, Wilson 95% lower bound > always-up rate of the same windows, "
                        "mean excess over SPY > 0; or a publication whose holdout beat its baseline out of sample"}
    fwd_scored = sum(p["n"] for p in forward_perf if p["family"] == "prediction")
    findings = []
    if lifecycle and lifecycle.get("market_session"):
        findings.append({"kind": "lifecycle", "as_of": lifecycle["market_session"], "verified": None,
                         "finding": f"research cycle for {lifecycle['market_session']} "
                                    f"{'complete' if lifecycle.get('complete') else 'incomplete'}"})
    if publication["verdict"]:
        findings.append({"kind": "research_publication", "as_of": publication["market_date"], "verified": publication["verified"],
                         "evidence": "historical_simulation",
                         "finding": f"{publication['strategy']}: holdout hit rate {publication['holdout_hit_rate']} vs "
                                    f"always-up {publication['baseline_always_up']} → {publication['verdict']}"})
    findings.append({"kind": "forward_evidence", "as_of": None, "verified": bool(verified), "evidence": "forward",
                     "finding": f"{fwd_scored} forward predictions scored, {pending} awaiting their horizon; "
                                f"{sum(1 for p in forward_perf if p['verified'])} strategies validated"})
    findings.append({"kind": "ml", "as_of": ml.get("newest"), "verified": False,
                     "finding": f"{ml.get('models')} retained models, {ml.get('servable') or 0} inside the 30-day "
                                f"expiry with a passed gate; ML inference {'active' if ml.get('inference_active') else 'inactive'}"})
    if ranges and ranges["historical_simulation"]:
        parts = [f"{r['horizon_sessions']}-session 80% range covered {r['coverage80']:.1%} "
                 f"(width {r['mean_width80_pct']:.1%})" for r in ranges["historical_simulation"]]
        findings.append({"kind": "price_range", "as_of": ranges["historical_simulation"][0]["computed_at"],
                         "verified": False, "evidence": "historical_simulation",
                         "finding": "price_range/v1 walk-forward: " + "; ".join(parts) + " — see /api/console/forecasts"})
    lab = _research_lab()
    if lab:
        best = max(lab["hypotheses"], key=lambda r: r.get("ic_t_nw") or -9)
        findings.append({"kind": "research_lab", "as_of": lab["panel"]["last"], "verified": False,
                         "evidence": "historical_simulation",
                         "finding": f"{lab['tests']} pre-registered hypotheses on a survivorship-free "
                                    f"{int(lab['panel']['names_per_date'])}-name panel: {len(lab['supported'])} supported; "
                                    f"strongest {best['id']} {best['name']} (rank IC {best['rank_ic']:+.3f}, t {best['ic_t_nw']:.2f})"})
    suspect = [d for d in discovery if d["quality"] == "suspect"]
    if suspect:
        findings.append({"kind": "data_quality", "as_of": None, "verified": None, "evidence": "historical_simulation",
                         "finding": f"{len(suspect)} historical discovery groups flagged (legacy -15% stop-loss cap, "
                                    f"implausible returns); not usable as performance claims"})

    unavailable = [
        {"metric": "forward_forecast_error", "reason": "no deployed forward strategy emits a return magnitude "
                                                       "(predicted_return is 0.0); ML inference is inactive"},
        {"metric": "ml_out_of_sample_validation", "reason": "computed in the local research lab "
                                                            "(app.ml.research_lab), not stored in production"},
        {"metric": "legacy_prediction_excess_vs_spy", "reason": "legacy outcomes never computed residual_alpha "
                                                                "(stored as 0.0); excess is reported for forward_eval/v1 rows only"},
        {"metric": "consensus_and_recommendation_performance", "reason": "no consensus from validated strategies yet; "
                                                                         "legacy consensus rows are not linked to outcomes"},
    ]
    if not verified:
        unavailable.insert(0, {"metric": "verified_headline", "reason": "no forward result or publication has passed "
                                                                        "validation yet"})
    return {
        "summary_contract": CONTRACT,
        "tenants": {"forward": tenant_id, "historical_simulation": [tenant_id, HISTORICAL_TENANT]},
        "evidence_kinds": {"forward": "produced before the outcome was known and evaluated after it",
                           "historical_simulation": "backtests, replays and holdouts computed over past data",
                           "unclassified": "no reliable basis to tell"},
        "headline": headline,
        "prediction_accuracy": {"by_evidence_and_horizon": accuracy, "quarantined_excluded": quarantined,
                                "forward_pending": pending},
        "baselines": {"always_up": "share of the same outcome windows in which the predicted asset rose "
                                   "(for excess-vs-SPY targets: outperformed SPY)",
                      "coin_flip": 0.5, "spy": "SPY close-to-close over the same entry/exit dates",
                      "publication": "holdout baseline rate stored with each research publication"},
        "forecast_error": _forecast_error(conn, tenant_id),
        "price_range_forecasts": ranges,
        "research_lab": _research_lab(),
        "strategy_effectiveness": {"forward": forward_perf, "predictions": by_strategy, "discovery": discovery,
                                   "calibration": _calibration(conn, tenant_id)},
        "ml": ml,
        "research_publication": publication,
        "lifecycle": lifecycle,
        "latest_findings": findings,
        "unavailable": unavailable,
    }


EXPERIMENTAL_MIN_N = 30   # below this a rate is too unstable to rank; such rows stay listed in their own sections
EXPERIMENTAL_LIMIT = 12


def _limitations(item: dict[str, Any], *, family: str) -> list[str]:
    out = []
    if item.get("evidence") != "forward":
        out.append("historical simulation, not a forward track record")
    if not item.get("verified"):
        out.append(f"not validated: {item.get('validation')}")
    if item.get("mean_excess_vs_spy") is None:
        out.append("excess return vs SPY not available for these rows")
    out.append("interval assumes independent outcomes; overlapping horizons and same-day correlation make it too narrow")
    if family == "discovery":
        out.append("universe chosen from today's listings (survivorship): long picks beat SPY partly by construction")
    out.extend(item.get("quality_flags") or [])
    return out


def strongest_experimental(body: dict[str, Any]) -> list[dict[str, Any]]:
    """The strongest results available, validated or not, ranked by edge over their own baseline."""
    cands = []
    for g in body["strategy_effectiveness"]["predictions"]:
        cands.append(("prediction_strategy", g, f"{g['strategy_id']} {g['horizon']}"))
    for g in body["strategy_effectiveness"]["discovery"]:
        cands.append(("discovery", g, f"{g['strategy']} {g['horizon_sessions']} sessions"))
    for g in body["strategy_effectiveness"]["forward"]:
        cands.append(("forward_strategy", {**g, "edge_vs_baseline": (g["hit_rate"] - g["baseline_always_up"])
                      if g.get("hit_rate") is not None and g.get("baseline_always_up") is not None else None},
                      f"{g['strategy']} {g['horizon']}"))
    lab = body.get("research_lab") or {}
    for hyp in lab.get("hypotheses", []):
        if hyp.get("hit_vs_median") is None:
            continue
        cands.append(("research_lab", {"evidence": "historical_simulation", "n": hyp.get("nonoverlapping_dates"),
                      "hit_rate": hyp["hit_vs_median"], "baseline_always_up": 0.5,
                      "edge_vs_baseline": hyp["hit_vs_median"] - 0.5, "hit_rate_ci95": hyp.get("hit_ci95"),
                      "mean_signed_return": hyp.get("decile_spread"), "verified": False,
                      "validation": "supported" if hyp["supported"] else f"not supported (Holm p = {hyp.get('p_holm')})",
                      "quality_flags": [f"n is non-overlapping forecast dates; minimum detectable rank IC "
                                        f"{hyp.get('min_detectable_ic_80pct_power') or 0:.3f} at 80% power"]},
                      f"{hyp['id']} {hyp['name']} ({hyp['horizon_sessions']} sessions)"))
    pub = body["research_publication"]
    if pub.get("holdout_hit_rate") is not None and pub.get("baseline_always_up") is not None:
        cands.append(("research_publication", {**pub, "n": pub.get("holdout_signals"), "hit_rate": pub["holdout_hit_rate"],
                      "edge_vs_baseline": pub["holdout_hit_rate"] - pub["baseline_always_up"], "validation": pub["verdict"]},
                      pub["strategy"]))
    ranked = []
    for family, g, label in cands:
        if g.get("edge_vs_baseline") is None or (g.get("n") or 0) < (5 if family == "research_lab" else EXPERIMENTAL_MIN_N):
            continue
        ranked.append({"label": label, "family": family, "evidence": g.get("evidence"), "n": g.get("n"),
                       "hit_rate": g.get("hit_rate"), "baseline_always_up": g.get("baseline_always_up"),
                       "edge_vs_baseline": g["edge_vs_baseline"], "hit_rate_ci95": g.get("hit_rate_ci95"),
                       "mean_signed_return": g.get("mean_signed_return"),
                       "median_signed_return": g.get("median_signed_return"),
                       "mean_excess_vs_spy": g.get("mean_excess_vs_spy"), "verified": bool(g.get("verified")),
                       "validation": g.get("validation"), "limitations": _limitations(g, family=family)})
    ranked.sort(key=lambda r: r["edge_vs_baseline"], reverse=True)
    return ranked[:EXPERIMENTAL_LIMIT]


def _research_lab() -> dict[str, Any] | None:
    """Pre-registered hypotheses on the survivorship-free panel (packaged lab results)."""
    from app.research.findings import load

    f = load()
    if not f:
        return None
    return {"evidence": "historical_simulation", "registered": f["registered"], "panel": f["panel"],
            "data_quality": f["data_quality"], "tests": f["tests"], "supported": f["supported"],
            "hypotheses": f["hypotheses"],
            "note": "every registered test is reported, pass or fail; p-values are adjusted across all of them"}


def _key(conn: sqlite3.Connection, tenant_id: str) -> str:
    row = conn.execute("PRAGMA database_list").fetchone()
    return f"{row[2] if row else ''}|{tenant_id}"


def build_summary(conn: sqlite3.Connection, *, tenant_id: str = "default", **_unused: Any) -> dict[str, Any]:
    key, now = _key(conn, tenant_id), time.monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < CACHE_SECONDS:
            return envelope("summary", **hit[1], cached=True)
    started = time.monotonic()
    body = _compute(conn, tenant_id)
    # visibility is separate from qualification: always show the strongest results, validated or not
    body["strongest_experimental"] = strongest_experimental(body)
    body["compute_seconds"] = round(time.monotonic() - started, 3)
    body["computed_at"] = datetime.now(timezone.utc).isoformat()
    with _cache_lock:
        _cache[key] = (now, body)
    return envelope("summary", **body, cached=False)


def clear_cache() -> None:
    with _cache_lock:
        _cache.clear()
