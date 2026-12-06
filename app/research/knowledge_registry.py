"""Canonical Research Knowledge Registry (`alpha-engine-research-knowledge/v1`).

Packages compact, read-only metadata from the local research lab (`lab.db`) into
``app/research/findings_data/lab_ledger.json`` and serves a unified, versioned
registry of what Alpha Engine has tested, calibrated, invalidated, or closed.

    python -m app.research.knowledge_registry package
"""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
from datetime import date, datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any

from app.internal_read_v1.research_console.common import fetch_all, table_present
from app.research import base_rates as BR
from app.research import findings as F
from app.research import lab_rules as LR

CONTRACT = "alpha-engine-research-knowledge/v1"
LAB_LEDGER_SCHEMA = "lab-ledger-snapshot/v1"
LAB_LEDGER_FILE = Path(__file__).resolve().parent / "findings_data" / "lab_ledger.json"

VALID_CATEGORIES = (
    "directional_hypothesis",
    "price_range",
    "base_rates",
    "forward_strategy",
    "lab_experiment",
    "closed_path",
    "commissioned_experiment",
    "empirical_discovery",
    "multi_horizon_study",
    "fundamental_study",
    "macro_study",
    "connected_investigation",
    "contradiction",
    "research_synthesis",
    "unresolved_question",
)
VALID_STATUSES = ("supported", "unsupported", "experimental", "closed", "calibration")

_METRIC_KEYS = (
    "rows",
    "dates",
    "independent_dates",
    "interval_score",
    "rank_ic",
    "brier",
    "coverage80",
    "median_width",
    "vs_baseline",
    "status",
    "reason",
)
_BASELINE_KEYS = ("name", "rows", "dates", "independent_dates", "interval_score", "rank_ic", "brier", "coverage80", "median_width", "members")
_STAGES_FOR_SNAPSHOT = ("full", "holdout", "combine", "screen", "decision")
_MAX_EXPERIMENTS = 45


def _clean_dict(raw: Any, allowed: tuple[str, ...]) -> dict[str, Any]:
    if not isinstance(raw, dict):
        return {}
    out: dict[str, Any] = {}
    for k in allowed:
        if k in raw and k != "per_date":
            v = raw[k]
            if isinstance(v, dict):
                out[k] = {sk: sv for sk, sv in v.items() if sk != "per_date"}
            else:
                out[k] = v
    return out


def _parse_json(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except ValueError:
        return {}


def package_lab_ledger(
    lab_db_path: Path | None = None,
    out_path: Path = LAB_LEDGER_FILE,
) -> dict[str, Any]:
    """Snapshot local lab.db runs, family trials, closed paths, and holdout locks into compact JSON."""
    from app.research.lab import LEDGER

    src = Path(lab_db_path) if lab_db_path is not None else LEDGER
    if not src.is_file():
        raise FileNotFoundError(f"lab ledger database not found: {src}")

    conn = sqlite3.connect(f"file:{src.resolve()}?mode=ro", uri=True, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    try:
        has_holdout = bool(conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='holdout_periods'").fetchone())
        spent_periods = (
            [
                {
                    "period": r["period"],
                    "first_day": r["first_day"],
                    "last_day": r["last_day"],
                    "run_id": r["run_id"],
                    "scenario_id": r["scenario_id"],
                    "spent_at": r["spent_at"],
                }
                for r in conn.execute("SELECT period, first_day, last_day, run_id, scenario_id, spent_at FROM holdout_periods ORDER BY first_day")
            ]
            if has_holdout
            else []
        )

        family_trials = [
            {"family": r["family"], "trials": int(r["trials"]), "holdout_trials": int(r["holdout_trials"] or 0)}
            for r in conn.execute(
                "SELECT family, COUNT(*) AS trials, SUM(stage = 'holdout') AS holdout_trials "
                "FROM runs GROUP BY family ORDER BY trials DESC, family ASC"
            )
        ]

        placeholders = ",".join("?" * len(_STAGES_FOR_SNAPSHOT))
        rows = conn.execute(
            f"""
            SELECT r.run_id, r.scenario_id, r.family, r.target, r.stage,
                   r.scenario_hash, r.dataset_hash, r.code_commit, r.folds,
                   r.metrics_json, r.baseline_json, r.created_at
            FROM runs r
            JOIN (
                SELECT scenario_id, target, stage, dataset_hash, MAX(created_at) AS max_created
                FROM runs
                WHERE stage IN ({placeholders})
                GROUP BY scenario_id, target, stage, dataset_hash
            ) latest
              ON latest.scenario_id = r.scenario_id
             AND latest.target = r.target
             AND latest.stage = r.stage
             AND latest.dataset_hash = r.dataset_hash
             AND latest.max_created = r.created_at
            ORDER BY r.created_at DESC
            """,
            _STAGES_FOR_SNAPSHOT,
        ).fetchall()
    finally:
        conn.close()

    closed_paths: list[dict[str, Any]] = []
    seen_closed: set[str] = set()
    experiments: list[dict[str, Any]] = []

    for r in rows:
        metrics = _clean_dict(_parse_json(r["metrics_json"]), _METRIC_KEYS)
        baseline = _clean_dict(_parse_json(r["baseline_json"]), _BASELINE_KEYS)
        if r["stage"] == "decision" and metrics.get("status") == "closed":
            cid = str(r["scenario_id"])
            seen_closed.add(cid)
            closed_paths.append(
                {
                    "id": cid,
                    "family": r["family"],
                    "target": r["target"],
                    "lane": "any",
                    "reason": metrics.get("reason") or "closed in lab decision record",
                    "created_at": r["created_at"],
                    "source_ref": f"alpha-engine:lab-closed:{cid}",
                }
            )
            continue
        if len(experiments) < _MAX_EXPERIMENTS:
            experiments.append(
                {
                    "run_id": r["run_id"],
                    "scenario_id": r["scenario_id"],
                    "family": r["family"],
                    "target": r["target"],
                    "stage": r["stage"],
                    "dataset_hash": str(r["dataset_hash"])[:12],
                    "code_commit": r["code_commit"],
                    "folds": int(r["folds"]),
                    "metrics": metrics,
                    "baseline": baseline,
                    "created_at": r["created_at"],
                }
            )

    # Documented stock-lane closure for kNN conformal ranges (passes macro sandbox, fails stock panel).
    knn_stock_fail = any(
        e["family"] == "knn_conformal" and int(e.get("folds") or 0) >= 10 and (e.get("metrics", {}).get("vs_baseline") or {}).get("better") is False
        for e in experiments
    )
    if knn_stock_fail and "knn_conformal:stock_closed" not in seen_closed:
        closed_paths.append(
            {
                "id": "knn_conformal:stock_closed",
                "family": "knn_conformal",
                "target": "range_5s,range_21s",
                "lane": "stock",
                "reason": "kNN ranges improve the macro sandbox (-3.2% interval score) but underperform price_range/v2 on the survivorship-free stock panel (+2.2% worse); closed for stocks (docs/research/2026-12-01-knn-conformal.md).",
                "created_at": max((e["created_at"] for e in experiments if e["family"] == "knn_conformal"), default=None),
                "source_ref": "alpha-engine:lab-closed:knn_conformal:stock_closed",
            }
        )

    payload = {
        "schema": LAB_LEDGER_SCHEMA,
        "packaged_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "holdout_governance": {
            "lock_from": LR.LOCK_FROM,
            "lanes": list(LR.LANES),
            "market_prefixes": list(LR.MARKET_PREFIXES),
            "policy": "rolling_monthly_single_use",
            "agent_holdout_access": "forbidden",
            "spent_periods": spent_periods,
        },
        "family_trials": family_trials,
        "closed_paths": closed_paths,
        "experiments": experiments,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=1, default=str), encoding="utf-8")
    load_lab_ledger.cache_clear()
    return payload


@lru_cache(maxsize=1)
def load_lab_ledger() -> dict[str, Any] | None:
    try:
        return json.loads(LAB_LEDGER_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _base_rates_summary(*, as_of_session: str | None = None) -> dict[str, Any] | None:
    loaded = BR.load()
    if not loaded:
        return None
    man, df = loaded
    compatible = True if not as_of_session else str(man.get("tableAsOf") or "") <= as_of_session
    notable: list[dict[str, Any]] = []
    if compatible and df is not None and "std_spread_label" in df.columns:
        flagged = df[df["std_spread_label"].isin(["more than its usual range", "less than its usual range"])].copy()
        if not flagged.empty and "std_spread_ratio" in flagged.columns:
            flagged["_dist"] = (flagged["std_spread_ratio"].astype(float) - 1.0).abs()
            for _, row in flagged.sort_values("_dist", ascending=False).head(12).iterrows():
                notable.append(
                    {
                        "view": str(row["view"]),
                        "cell": str(row["cell"]),
                        "horizon": int(row["horizon"]),
                        "n": int(row["n"]),
                        "episodes": int(row["episodes"]),
                        "label": str(row["label"]),
                        "std_spread_ratio": round(float(row["std_spread_ratio"]), 4),
                        "std_spread_ci95": [round(float(row["std_spread_ci_low"]), 4), round(float(row["std_spread_ci_high"]), 4)],
                        "std_spread_label": str(row["std_spread_label"]),
                    }
                )
    return {
        "table_as_of": man.get("tableAsOf"),
        "dataset": man.get("dataset"),
        "dataset_hash": man.get("dataset_hash"),
        "holdout_start": man.get("holdout_start"),
        "as_of_compatible": compatible,
        "horizons": man.get("horizons"),
        "min_episodes": man.get("min_episodes"),
        "cells": man.get("cells"),
        "cells_with_enough_episodes": man.get("cells_with_enough_episodes"),
        "cells_differ_from_normal": man.get("cells_differ_from_normal"),
        "cells_spread_differs": man.get("cells_spread_differs"),
        "cells_std_spread_differs": man.get("cells_std_spread_differs"),
        "stability_rule": man.get("stability_rule"),
        "dimensions": man.get("edges"),
        "notable_dispersion_cells": notable,
    }


def _live_range_calibration(conn: sqlite3.Connection | None, cutoff: str | None) -> dict[str, Any]:
    if conn is None or not table_present(conn, "price_range_forecasts"):
        return {"historical_simulation": [], "forward": []}
    from app.internal_read_v1.research_console.forecasts import _forward, _historical

    return {
        "historical_simulation": _historical(conn, None, cutoff),
        "forward": _forward(conn, None, cutoff),
    }


def _forward_strategies(conn: sqlite3.Connection | None, tenant_id: str, cutoff: str | None) -> list[dict[str, Any]]:
    if conn is None or not table_present(conn, "strategy_forward_performance"):
        return []
    where = "WHERE tenant_id = ?"
    params: list[Any] = [tenant_id]
    if cutoff:
        where += " AND julianday(computed_at) <= julianday(?) AND (last_exit IS NULL OR last_exit <= ?)"
        params.extend([cutoff, cutoff[:10]])
    rows = fetch_all(
        conn,
        f"SELECT strategy_id, horizon, family, n, hit_rate, hit_rate_ci_low, hit_rate_ci_high, "
        f"baseline_hit_rate, mean_signed_return, mean_excess_return, validated_edge, reason, "
        f"first_session, last_exit, computed_at FROM strategy_forward_performance {where} "
        f"ORDER BY validated_edge DESC, n DESC",
        tuple(params),
    ) or []
    return rows


def build_knowledge_registry(
    conn: sqlite3.Connection | None,
    *,
    tenant_id: str = "default",
    as_of_session: str | None = None,
    category: str | None = None,
    status: str | None = None,
) -> dict[str, Any]:
    """Assemble the read-only Research Knowledge Registry."""
    cutoff: str | None = None
    if as_of_session is not None:
        if date.fromisoformat(as_of_session).isoformat() != as_of_session:
            raise ValueError("as_of must be YYYY-MM-DD")
        cutoff = f"{as_of_session}T23:59:59.999Z"
    if category is not None and category not in VALID_CATEGORIES:
        raise ValueError(f"unknown category: {category}")
    if status is not None and status not in VALID_STATUSES:
        raise ValueError(f"unknown status: {status}")

    pit = F.load()
    br = _base_rates_summary(as_of_session=as_of_session)
    lab = load_lab_ledger()
    live_cal = _live_range_calibration(conn, cutoff)
    fwd_rows = _forward_strategies(conn, tenant_id, cutoff)

    findings: list[dict[str, Any]] = []

    # 1. Pre-registered directional hypotheses (0/16 supported in pit_findings/v1)
    pit_panel_last = (pit or {}).get("panel", {}).get("last")
    pit_compatible = bool(pit) and (not as_of_session or not pit_panel_last or str(pit_panel_last) <= as_of_session)
    if pit and pit_compatible:
        for h in pit.get("hypotheses", []):
            supported = bool(h.get("supported"))
            findings.append(
                {
                    "id": f"pit:{h['id']}",
                    "category": "directional_hypothesis",
                    "title": f"{h['id']}: {h['name']}",
                    "status": "supported" if supported else "unsupported",
                    "evidence_kind": h.get("evidence") or "historical_simulation",
                    "horizon_sessions": h.get("horizon_sessions"),
                    "sample": {
                        "dates": h.get("dates"),
                        "nonoverlapping_dates": h.get("nonoverlapping_dates"),
                    },
                    "metrics": {
                        "rank_ic": h.get("rank_ic"),
                        "ic_t_nw": h.get("ic_t_nw"),
                        "p_value": h.get("p_value"),
                        "p_holm": h.get("p_holm"),
                        "p_bh": h.get("p_bh"),
                        "min_detectable_ic_80pct_power": h.get("min_detectable_ic_80pct_power"),
                        "decile_spread": h.get("decile_spread"),
                        "hit_vs_median": h.get("hit_vs_median"),
                    },
                    "limitations": [
                        "Survivorship-free historical panel simulation, not live trading.",
                        "Failed Holm-Bonferroni multiple-testing gate across 16 pre-registered tests." if not supported else "Requires prospective forward validation.",
                    ],
                    "source_ref": f"alpha-engine:pit-findings:{h['id']}",
                }
            )

    # 2. Calibrated price ranges (PIT out-of-universe + live production calibration)
    calibrated_ranges: dict[str, Any] = {
        "target_coverage": {"coverage80": 0.80, "coverage50": 0.50},
        "out_of_universe_simulation": {},
        "production_calibration": live_cal,
    }
    if pit and pit_compatible:
        for label, bucket in (pit.get("price_range_out_of_universe") or {}).items():
            all_stats = (bucket or {}).get("all")
            if not isinstance(all_stats, dict):
                continue
            horizon_sessions = 5 if label.startswith("5") else 21 if label.startswith("21") else None
            calibrated_ranges["out_of_universe_simulation"][label] = {
                "horizon_sessions": horizon_sessions,
                "n": all_stats.get("n"),
                "dates": all_stats.get("dates"),
                "coverage80": all_stats.get("coverage80"),
                "coverage80_ci95": all_stats.get("coverage80_ci95"),
                "coverage50": all_stats.get("coverage50"),
                "median_width80": all_stats.get("median_width80"),
            }
            findings.append(
                {
                    "id": f"range:pit_{horizon_sessions}s",
                    "category": "price_range",
                    "title": f"Out-of-universe {horizon_sessions}-session 80% price range calibration",
                    "status": "calibration",
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": horizon_sessions,
                    "sample": {"n": all_stats.get("n"), "dates": all_stats.get("dates")},
                    "metrics": {
                        "coverage80": all_stats.get("coverage80"),
                        "coverage80_ci95": all_stats.get("coverage80_ci95"),
                        "coverage50": all_stats.get("coverage50"),
                        "median_width80": all_stats.get("median_width80"),
                    },
                    "limitations": [
                        "Measures move-size uncertainty calibration, not directional edge.",
                        "Pooled across survivorship-free US equities.",
                    ],
                    "source_ref": f"alpha-engine:price-range:pit:{horizon_sessions}s",
                }
            )

    for ev_kind, items in (("historical_simulation", live_cal.get("historical_simulation") or []), ("forward", live_cal.get("forward") or [])):
        for c in items:
            h = c.get("horizon_sessions")
            findings.append(
                {
                    "id": f"range:prod_{ev_kind}_{h}s",
                    "category": "price_range",
                    "title": f"Production {h}-session price range ({ev_kind})",
                    "status": "calibration",
                    "evidence_kind": ev_kind,
                    "horizon_sessions": h,
                    "sample": {"forecasts": c.get("forecasts"), "dates": c.get("test_dates") or c.get("forecast_dates")},
                    "metrics": {
                        "coverage80": c.get("coverage80"),
                        "coverage80_ci95": c.get("coverage80_ci95"),
                        "coverage50": c.get("coverage50"),
                        "mean_width80_pct": c.get("mean_width80_pct"),
                        "calibration_status": c.get("status"),
                    },
                    "limitations": ["Pooled across the forecast universe; not ticker-specific."],
                    "source_ref": f"alpha-engine:price-range:prod:{ev_kind}:{h}s",
                }
            )

    # 3. Historical base rates summary
    if br and br.get("as_of_compatible"):
        findings.append(
            {
                "id": "base_rates:pit_v4_summary",
                "category": "base_rates",
                "title": "Historical base rates across 404 market/stock condition cells",
                "status": "calibration",
                "evidence_kind": "historical_simulation",
                "horizon_sessions": None,
                "sample": {
                    "cells": br.get("cells"),
                    "cells_with_enough_episodes": br.get("cells_with_enough_episodes"),
                    "min_episodes": br.get("min_episodes"),
                },
                "metrics": {
                    "cells_differ_from_normal": br.get("cells_differ_from_normal"),
                    "cells_spread_differs": br.get("cells_spread_differs"),
                    "cells_std_spread_differs": br.get("cells_std_spread_differs"),
                },
                "limitations": [
                    "0 cells showed a reliable mean return difference across both split halves.",
                    "41 cells retained dispersion differences after normalizing by expected volatility.",
                ],
                "source_ref": "alpha-engine:base-rates:pit_v4",
            }
        )

    # 4. Forward strategy evaluations
    for row in fwd_rows:
        validated = bool(row.get("validated_edge"))
        sid = row["strategy_id"]
        h = row["horizon"]
        findings.append(
            {
                "id": f"forward:{sid}:{h}",
                "category": "forward_strategy",
                "title": f"{sid} ({h})",
                "status": "supported" if validated else "experimental",
                "evidence_kind": "forward",
                "horizon_sessions": None,
                "sample": {"n": row.get("n"), "window": [row.get("first_session"), row.get("last_exit")]},
                "metrics": {
                    "hit_rate": row.get("hit_rate"),
                    "hit_rate_ci95": [row.get("hit_rate_ci_low"), row.get("hit_rate_ci_high")],
                    "baseline_hit_rate": row.get("baseline_hit_rate"),
                    "mean_signed_return": row.get("mean_signed_return"),
                    "mean_excess_return": row.get("mean_excess_return"),
                    "reason": row.get("reason"),
                },
                "limitations": ["Unvalidated forward evaluation; requires >=30 independent periods and Wilson lower bound above baseline."] if not validated else [],
                "source_ref": f"alpha-engine:forward-strategy:{sid}:{h}",
            }
        )

    # 5. Lab closed paths & experiments (cutoff-filtered if as_of_session supplied)
    closed_paths = []
    recent_runs = []
    holdout_gov = None
    family_trials: list[dict[str, Any]] = []
    if lab:
        holdout_gov = dict(lab.get("holdout_governance") or {})
        if cutoff and holdout_gov.get("spent_periods"):
            holdout_gov["spent_periods"] = [
                p for p in holdout_gov["spent_periods"] if not p.get("spent_at") or str(p["spent_at"]) <= cutoff
            ]
        family_trials = list(lab.get("family_trials") or [])
        for cp in lab.get("closed_paths") or []:
            if cutoff and cp.get("created_at") and str(cp["created_at"]) > cutoff:
                continue
            closed_paths.append(cp)
            findings.append(
                {
                    "id": f"closed:{cp['id']}",
                    "category": "closed_path",
                    "title": f"Closed path: {cp['id']}",
                    "status": "closed",
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": None,
                    "sample": {"family": cp.get("family"), "lane": cp.get("lane")},
                    "metrics": {"target": cp.get("target")},
                    "limitations": [cp.get("reason") or "Closed by lab governance."],
                    "source_ref": cp.get("source_ref") or f"alpha-engine:lab-closed:{cp['id']}",
                }
            )
        for exp in lab.get("experiments") or []:
            if cutoff and exp.get("created_at") and str(exp["created_at"]) > cutoff:
                continue
            if exp.get("stage") not in ("full", "holdout", "combine"):
                continue
            recent_runs.append(exp)
            vs = (exp.get("metrics") or {}).get("vs_baseline") or {}
            exp_status = "unsupported" if vs.get("better") is False else "experimental"
            findings.append(
                {
                    "id": f"lab:{exp['run_id']}",
                    "category": "lab_experiment",
                    "title": f"{exp['scenario_id']} ({exp['target']}, {exp['stage']})",
                    "status": exp_status,
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": 5 if "5s" in str(exp.get("target")) else 21 if "21s" in str(exp.get("target")) else None,
                    "sample": {"folds": exp.get("folds"), "dates": (exp.get("metrics") or {}).get("dates"), "independent_dates": (exp.get("metrics") or {}).get("independent_dates")},
                    "metrics": exp.get("metrics") or {},
                    "limitations": [f"Lab {exp['stage']} evaluation on dataset {exp.get('dataset_hash')}; not live forward validation."],
                    "source_ref": f"alpha-engine:lab-run:{exp['run_id']}",
                }
            )

    # 6. Auto-published commissioned experiments (live SQLite) + MR2/MR4/MR5/MR6 studies + unresolved questions
    commissioned_published = 0
    if conn is not None and table_present(conn, "commissioned_experiment_results") and table_present(conn, "commissioned_experiments"):
        c_rows = conn.execute(
            "SELECT r.result_id, r.request_id, r.run_id, r.verdict, r.published_at, r.summary_json, "
            "e.requested_by_agent, e.hypothesis, e.family, e.dataset, e.target, e.horizon, e.stage "
            "FROM commissioned_experiment_results r "
            "JOIN commissioned_experiments e ON e.request_id = r.request_id "
            "ORDER BY r.published_at DESC LIMIT 50"
        ).fetchall()
        for res_id, req_id, run_id, verdict, pub_at, sum_json, agent, hyp, fam, ds, tgt, h, st in c_rows:
            if cutoff and str(pub_at) > cutoff:
                continue
            commissioned_published += 1
            sum_obj = json.loads(sum_json)
            v_str = str(verdict or "").lower()
            mapped_status = "supported" if v_str == "supported" else ("unsupported" if v_str in ("not_supported", "error") else "experimental")
            findings.append(
                {
                    "id": f"commissioned:{res_id}",
                    "category": "commissioned_experiment",
                    "title": f"[{agent}] {hyp[:110]}",
                    "status": mapped_status,
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": int(h) if h is not None else None,
                    "sample": sum_obj.get("sample") or {"dataset": ds, "stage": st, "family": fam},
                    "metrics": {
                        "verdict": verdict,
                        "metrics": sum_obj.get("metrics"),
                        "baseline": sum_obj.get("baseline"),
                        "vs_baseline": sum_obj.get("vs_baseline"),
                        "family_trials_at_run": sum_obj.get("family_trials_at_run"),
                    },
                    "limitations": list(sum_obj.get("limitations") or []),
                    "source_ref": f"alpha-engine:lab-run:{run_id}",
                }
            )

    from app.research import contradictions as CT
    from app.research import discovery_engine as DE
    from app.research import fundamentals as FN
    from app.research import incremental_refresh as IRF
    from app.research import industry_research as IR
    from app.research import investigations as INV
    from app.research import knowledge_graph as KG
    from app.research import macro_intelligence as MI
    from app.research import multi_horizon as MH
    from app.research import syntheses as SYN

    disc_data = DE.load_discoveries(findings_path=DE.FINDINGS_FILE, limit=100)
    disc_supported = 0
    disc_unsupported = 0
    if disc_data.get("status") == "available":
        for d in disc_data.get("discoveries") or []:
            dv = str(d.get("verdict") or "not_supported")
            if dv == "supported":
                d_stat = "supported"
                disc_supported += 1
            elif dv == "tentative":
                d_stat = "experimental"
            else:
                d_stat = "unsupported"
                disc_unsupported += 1
            findings.append(
                {
                    "id": f"discovery:{d['id']}",
                    "category": "empirical_discovery",
                    "title": str(d.get("hypothesis") or d["id"]),
                    "status": d_stat,
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": d.get("horizon_sessions"),
                    "sample": {
                        "dataset": d.get("dataset"),
                        "lane": d.get("lane"),
                        "independent_episodes": d.get("independent_episodes"),
                    },
                    "metrics": {
                        "effect": d.get("effect"),
                        "t_nw": d.get("t_nw"),
                        "p_value": d.get("p_value"),
                        "p_holm": d.get("p_holm"),
                        "split_half_consistent": d.get("split_half_consistent"),
                    },
                    "limitations": list(disc_data.get("limitations") or []),
                    "source_ref": f"alpha-engine:discovery:{d['id']}",
                }
            )

    mh_data = MH.load_multi_horizon(science_path=MH.SCIENCE_FILE)
    if mh_data.get("status") == "available":
        for hs in mh_data.get("horizon_summary") or []:
            h = int(hs["horizon_sessions"])
            n_sig = int(hs.get("holm_significant_non_random_walk") or 0)
            findings.append(
                {
                    "id": f"horizon_study:{h}s",
                    "category": "multi_horizon_study",
                    "title": f"Multi-horizon {h}s ({hs.get('horizon_label')}) scaling & 80% calibration",
                    "status": "supported" if n_sig > 0 else "calibration",
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": h,
                    "sample": {"entities_evaluated": hs.get("entities_evaluated")},
                    "metrics": hs,
                    "limitations": list(mh_data.get("limitations") or []),
                    "source_ref": f"alpha-engine:multi-horizon:{h}s",
                }
            )

    fn_data = FN.load_fundamentals(fundamentals_path=FN.FUNDAMENTALS_FILE)
    if fn_data.get("status") == "available":
        for st in fn_data.get("empirical_studies") or []:
            sv = str(st.get("verdict") or "not_supported")
            findings.append(
                {
                    "id": f"fundamental_study:{st['id']}",
                    "category": "fundamental_study",
                    "title": str(st.get("hypothesis") or st["id"]),
                    "status": "supported" if sv == "supported" else ("experimental" if sv == "insufficient_sample" else "unsupported"),
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": 21 if "21s" in str(st["id"]) else 5,
                    "sample": {"n_high": st.get("n_high"), "n_low": st.get("n_low")},
                    "metrics": {k: st.get(k) for k in ("diff", "t_stat", "p_value", "verdict") if st.get(k) is not None},
                    "limitations": list(fn_data.get("limitations") or []),
                    "source_ref": f"alpha-engine:fundamental-study:{st['id']}",
                }
            )

    ir_data = IR.load_industries()
    if ir_data.get("status") == "available":
        for cst in ir_data.get("cross_sector_studies") or []:
            sv = str(cst.get("verdict") or "not_supported")
            findings.append(
                {
                    "id": f"fundamental_study:{cst['id']}",
                    "category": "fundamental_study",
                    "title": str(cst.get("hypothesis") or cst["id"]),
                    "status": "supported" if sv == "supported" else "unsupported",
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": None,
                    "sample": {"groups": cst.get("groups"), "observations": cst.get("observations")},
                    "metrics": {
                        k: cst.get(k)
                        for k in ("h_statistic", "df", "approx_p_value", "significant_dispersion")
                        if cst.get(k) is not None
                    },
                    "limitations": list(ir_data.get("limitations") or []),
                    "source_ref": f"alpha-engine:industry-study:{cst['id']}",
                }
            )

    mi_data = MI.load_macro_intelligence(macro_path=MI.MACRO_FILE)
    if mi_data.get("status") == "available":
        for ctr in (mi_data.get("regime_contrasts") or [])[:12]:
            cv = str(ctr.get("verdict") or "not_supported")
            findings.append(
                {
                    "id": f"macro_study:{ctr['id']}",
                    "category": "macro_study",
                    "title": f"{ctr['asset']} {ctr['horizon_sessions']}s {ctr['regime_type']} ({ctr['high_regime']} vs {ctr['low_regime']})",
                    "status": "supported" if cv == "supported" else ("experimental" if cv == "tentative" else "unsupported"),
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": ctr.get("horizon_sessions"),
                    "sample": {"episodes_high": ctr.get("episodes_high"), "episodes_low": ctr.get("episodes_low")},
                    "metrics": {k: ctr.get(k) for k in ("diff", "t_stat", "p_value", "p_holm") if ctr.get(k) is not None},
                    "limitations": list(mi_data.get("limitations") or []),
                    "source_ref": f"alpha-engine:macro-study:{ctr['id']}",
                }
            )

    inv_data = INV.load_investigations()
    inv_count = 0
    if inv_data.get("status") == "available":
        for item in inv_data.get("investigations") or []:
            inv_count += 1
            iv = str(item.get("verdict") or "not_supported")
            findings.append(
                {
                    "id": f"investigation:{item['investigation_id']}",
                    "category": "connected_investigation",
                    "title": str(item.get("title") or item["investigation_id"]),
                    "status": "supported" if iv == "supported" else ("experimental" if iv in ("mixed", "insufficient_sample") else "unsupported"),
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": None,
                    "sample": {"dataset": item.get("dataset"), "sample_size": item.get("sample_size")},
                    "metrics": item.get("metrics") or {},
                    "limitations": list(item.get("limitations") or []),
                    "source_ref": f"alpha-engine:investigation:{item['investigation_id']}",
                }
            )

    contra_data = CT.load_contradictions()
    contra_count = 0
    if contra_data.get("status") == "available":
        for c in contra_data.get("contradictions") or []:
            contra_count += 1
            findings.append(
                {
                    "id": f"contradiction:{c['contradiction_id']}",
                    "category": "contradiction",
                    "title": str(c.get("title") or c["contradiction_id"]),
                    "status": "experimental",
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": None,
                    "sample": {"kind": c.get("kind"), "related_tickers": c.get("related_tickers") or []},
                    "metrics": {"status": c.get("status")},
                    "limitations": [str(c.get("condition_explaining_difference") or "")],
                    "source_ref": f"alpha-engine:contradiction:{c['contradiction_id']}",
                }
            )

    syn_data = SYN.load_syntheses()
    syn_count = 0
    if syn_data.get("status") == "available":
        for s in syn_data.get("syntheses") or []:
            syn_count += 1
            conf = str(s.get("confidence_label") or "moderate_evidence")
            findings.append(
                {
                    "id": f"synthesis:{s['synthesis_id']}",
                    "category": "research_synthesis",
                    "title": str(s.get("title") or s["synthesis_id"]),
                    "status": "supported" if conf == "high_evidence" else "experimental",
                    "evidence_kind": "historical_simulation",
                    "horizon_sessions": None,
                    "sample": s.get("evidence_summary") or {},
                    "metrics": {"confidence_label": conf},
                    "limitations": list(s.get("limitations") or []),
                    "source_ref": f"alpha-engine:synthesis:{s['synthesis_id']}",
                }
            )

    graph = KG.build_knowledge_graph(conn)
    unresolved_count = 0
    for q_node in graph.get("nodes") or []:
        if q_node.get("node_type") != "open_question":
            continue
        unresolved_count += 1
        findings.append(
            {
                "id": str(q_node["id"]),
                "category": "unresolved_question",
                "title": str(q_node.get("label") or q_node["id"]),
                "status": "experimental",
                "evidence_kind": "historical_simulation",
                "horizon_sessions": None,
                "sample": {"family": q_node.get("family")},
                "metrics": {"status": q_node.get("status")},
                "limitations": ["Open scientific question derived from tentative results or insufficient pre-holdout sample."],
                "source_ref": str(q_node.get("source_ref") or f"alpha-engine:{q_node['id']}"),
            }
        )

    filtered = [
        f
        for f in findings
        if (category is None or f["category"] == category) and (status is None or f["status"] == status)
    ]

    directional = [f for f in findings if f["category"] == "directional_hypothesis"]
    forward_items = [f for f in findings if f["category"] == "forward_strategy"]
    supported_directional = sum(1 for f in directional if f["status"] == "supported")
    validated_forward = sum(1 for f in forward_items if f["status"] == "supported")

    refresh_stat = IRF.load_refresh_status()

    return {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "tenant_id": tenant_id,
        "as_of_session": as_of_session,
        "filters": {"category": category, "status": status},
        "metadata": {
            "refresh_status": {
                "status": refresh_stat.get("status"),
                "generated_at": refresh_stat.get("generated_at"),
                "watermarks": refresh_stat.get("watermarks"),
                "total_packaged_bytes": refresh_stat.get("total_packaged_bytes"),
                "status_sha256": refresh_stat.get("status_sha256"),
            },
        },
        "summary": {
            "total_findings": len(filtered),
            "directional_hypotheses_tested": len(directional),
            "directional_hypotheses_supported": supported_directional,
            "forward_strategies_validated": validated_forward,
            "forward_strategies_evaluated": len(forward_items),
            "base_rate_cells": br.get("cells") if br else 0,
            "base_rate_mean_differences": br.get("cells_differ_from_normal") if br else 0,
            "base_rate_std_dispersion_differences": br.get("cells_std_spread_differs") if br else 0,
            "closed_paths_count": len(closed_paths),
            "lab_experiments_recorded": len(recent_runs),
            "commissioned_experiments_published": commissioned_published,
            "discoveries_supported": disc_supported,
            "discoveries_not_supported": disc_unsupported,
            "investigations_count": inv_count,
            "contradictions_count": contra_count,
            "syntheses_count": syn_count,
            "unresolved_questions_count": unresolved_count,
            "knowledge_graph_nodes": graph["summary"]["total_nodes"],
            "knowledge_graph_edges": graph["summary"]["total_edges"],
        },
        "findings": filtered,
        "calibrated_ranges": calibrated_ranges,
        "base_rates": br,
        "laboratory_publications": {
            "graph_contract": graph["contract"],
            "graph_sha256": graph["graph_sha256"],
            "discovery_sha256": disc_data.get("artifact_sha256"),
            "horizon_sha256": mh_data.get("artifact_sha256"),
            "fundamentals_sha256": fn_data.get("artifact_sha256"),
            "macro_sha256": mi_data.get("artifact_sha256"),
        },
        "experiments": {
            "holdout_governance": holdout_gov,
            "family_trials": family_trials,
            "closed_paths": closed_paths,
            "recent_runs": recent_runs[:25],
        },
        "data_quality": pit.get("data_quality") if (pit and pit_compatible) else None,
        "limitations": [
            "Historical simulation and lab experiments are not forward track records.",
            "Directional edge is currently unsupported (0/16 pre-registered tests; 0 validated forward strategies).",
            "Alpha Engine currently provides strongest empirical support for uncertainty/range calibration and dispersion base rates.",
            "Agents cannot access locked holdout periods or run confirmatory --holdout tests.",
        ],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("cmd", choices=["package"])
    ap.add_argument("--lab-db", type=Path, default=None)
    ap.add_argument("--out", type=Path, default=LAB_LEDGER_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "package":
        out = package_lab_ledger(lab_db_path=args.lab_db, out_path=args.out)
        print(
            json.dumps(
                {
                    "schema": out["schema"],
                    "experiments": len(out["experiments"]),
                    "closed_paths": len(out["closed_paths"]),
                    "family_trials": len(out["family_trials"]),
                    "spent_periods": len(out["holdout_governance"]["spent_periods"]),
                    "file": str(args.out),
                }
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
