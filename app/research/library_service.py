"""Unified Research Library, Single-Record Detail, and Evaluation Contracts (MR A1).

Exposes read-only endpoints powered by existing Alpha Engine empirical artifacts and SQLite tables:
- `alpha-engine-research-library/v1` (GET /api/research/library)
- `alpha-engine-research-record/v1` (GET /api/research/records/{record_id})
- `alpha-engine-research-evaluation/v1` (GET /api/research/evaluation)

Never accesses locked holdout periods (`holdout_used: False`, `agent_holdout_access: "forbidden"`).
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import table_present
from app.research import check_grading as CG
from app.research import discovery_engine as DE
from app.research import findings as FI
from app.research import fundamentals as FN
from app.research import knowledge_graph as KG
from app.research import knowledge_registry as KR
from app.research import lab_rules as LR
from app.research import macro_intelligence as MI
from app.research import multi_horizon as MH
from app.research_publication.contract import canonical, sha256_hex

LIBRARY_CONTRACT = "alpha-engine-research-library/v1"
RECORD_CONTRACT = "alpha-engine-research-record/v1"
EVALUATION_CONTRACT = "alpha-engine-research-evaluation/v1"

NEGATIVE_OR_INCONCLUSIVE_STATUSES = frozenset({
    "not_supported",
    "unsupported",
    "inconclusive",
    "closed",
    "experimental",
    "failed",
    "error",
})

_METHODOLOGY_NOTES: dict[str, str] = {
    "directional_hypothesis": "Pre-registered walk-forward rank IC with Newey-West t-statistic and Holm-Bonferroni / BH family adjustment on survivorship-free pit_v4.",
    "price_range": "Empirical quantile interval evaluation across out-of-universe simulation and canonical forward session_bars.",
    "base_rates": "Split-half permutation & interquartile dispersion cell tests normalized by expected volatility.",
    "forward_strategy": "Prospective forward signal evaluation requiring >=30 independent periods and Wilson lower bound above baseline.",
    "lab_experiment": "Walk-forward pre-holdout lab run comparing candidate model interval score / rank IC against baseline.",
    "closed_path": "Research branch formally closed after failing out-of-sample pre-holdout improvement criteria.",
    "commissioned_experiment": "Pre-registered bounded experiment queued by an AI researcher and executed locally off holdout data.",
    "empirical_discovery": "Automated discovery scan with Newey-West standard errors, Holm-Bonferroni correction, and split-half consistency check.",
    "multi_horizon_study": "Horizon-scaling variance ratio and walk-forward 80% range calibration across 1s, 5s, 21s, and 63s windows.",
    "fundamental_study": "Point-in-time SEC EDGAR XBRL post-filing event study indexed strictly by SEC `filed` date.",
    "macro_study": "ALFRED first-known vintage macro regime partition (available_at < session) with Holm-adjusted contrasts.",
    "connected_investigation": "Pre-holdout follow-up study testing or explaining an earlier discovery, negative result, or cross-dataset pattern.",
    "contradiction": "Documented empirical contradiction or regime-conditional disagreement comparing two real published findings.",
    "research_synthesis": "Plain-language synthesis connecting supporting studies, ruled-out paths, and contradictions into actionable conclusions.",
    "unresolved_question": "Open scientific question surfaced by tentative signals or insufficient pre-holdout sample size.",
}


def _sanitize_json(obj: Any) -> Any:
    """Recursively convert NaN/Inf floats to None so FastAPI JSON encoding never fails."""
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, dict):
        return {k: _sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_json(v) for v in obj]
    return obj


def _infer_dataset(item: dict[str, Any]) -> str:
    sample = item.get("sample") or {}
    ds = sample.get("dataset")
    if isinstance(ds, str) and ds:
        return ds
    cat = str(item.get("category") or "")
    rid = str(item.get("id") or "")
    if cat in ("fundamental_study", "connected_investigation") and "sandbox" not in rid:
        return "sec_edgar_xbrl" if "growth" in rid or "leverage" in rid or "vol_decay" in rid else ("sandbox_v1" if "asset_class" in rid else "pit_v4")
    if cat == "macro_study":
        return "alfred_macro_vintages"
    if cat in ("multi_horizon_study", "research_synthesis", "contradiction") or "sandbox" in rid:
        return "sandbox_v1"
    if cat == "forward_strategy" or "prod_forward" in rid:
        return "live_session_bars"
    return "pit_v4"


def _infer_lane(item: dict[str, Any], dataset: str) -> str:
    sample = item.get("sample") or {}
    lane = sample.get("lane")
    if isinstance(lane, str) and lane:
        return lane
    if dataset in ("sandbox_v1", "alfred_macro_vintages"):
        return "macro"
    if dataset == "sec_edgar_xbrl":
        return "fundamental"
    if dataset == "live_session_bars":
        return "forward"
    return "stock"


def _graph_node_for_record(record: dict[str, Any], nodes_by_id: dict[str, dict[str, Any]]) -> str | None:
    rid = str(record["id"])
    candidates = [rid]
    if rid.startswith("pit:"):
        hid = rid.split(":", 1)[1]
        candidates.extend([f"finding:{hid}", f"hypothesis:{hid}"])
    elif rid.startswith("closed:"):
        candidates.append(f"finding:closed:{rid.split(':', 1)[1]}")
    elif rid.startswith("lab:"):
        candidates.append(f"experiment:lab:{rid.split(':', 1)[1]}")
    elif rid.startswith("commissioned:"):
        tail = rid.split(":", 1)[1]
        candidates.extend([f"finding:commissioned:{tail}", f"experiment:commissioned:{tail}", f"hypothesis:commissioned:{tail}"])
    elif rid.startswith("horizon_study:"):
        candidates.append(f"finding:horizon:{rid.split(':', 1)[1]}")
    elif rid.startswith("fundamental_study:"):
        candidates.append(f"finding:fundamental:{rid.split(':', 1)[1]}")
    elif rid.startswith("macro_study:"):
        candidates.append(f"finding:macro:{rid.split(':', 1)[1]}")
    elif rid == "base_rates:pit_v4_summary":
        candidates.append("finding:base_rates_dispersion")
    elif rid.startswith("investigation:"):
        candidates.append(rid)
    elif rid.startswith("contradiction:"):
        candidates.append(rid)
    elif rid.startswith("synthesis:"):
        candidates.append(rid)
    req_id = record.get("request_id")
    if req_id:
        candidates.extend([f"experiment:commissioned:{req_id}", f"hypothesis:commissioned:{req_id}"])
    for cid in candidates:
        if cid in nodes_by_id:
            return cid
    return None


_FINDINGS_DIR = Path(__file__).resolve().parent / "findings_data"


def _load_artifact(name: str) -> dict[str, Any]:
    try:
        return json.loads((_FINDINGS_DIR / name).read_text())
    except (OSError, ValueError):
        return {}


def _study_period_sources() -> dict[str, Any]:
    """The data ranges the packaged studies were run over, as each artifact records them. Nothing is inferred."""
    pit = (_load_artifact("pit_findings.json").get("panel") or {})
    disc = (_load_artifact("discovery_findings.json").get("datasets") or {})
    macro = (_load_artifact("macro_intelligence.json").get("summary") or {})
    return {"pit_panel": pit, "discovery_datasets": disc, "macro": macro}


def _study_period(rec: dict[str, Any], src: dict[str, Any]) -> dict[str, Any] | None:
    """A finding's study period, only where its own artifact records the range it was computed on.

    - directional_hypothesis: the panel the pre-registered tests ran on (pit_findings.json ``panel``).
    - empirical_discovery: the pre-holdout slice of the record's dataset (discovery_findings.json ``datasets``).
    - macro_study: the pre-holdout sessions of the macro study (macro_intelligence.json ``summary``).
    - forward_strategy: the record's own forward ``sample.window``.
    Other records (lab runs, investigations, contradictions, syntheses, ...) carry no range and get None.
    """
    cat = rec.get("category")
    first = last = source = None
    if cat == "directional_hypothesis":
        p = src["pit_panel"]
        first, last, source = p.get("first"), p.get("last"), "pit_findings.json panel"
    elif cat == "empirical_discovery":
        d = src["discovery_datasets"].get(str(rec.get("dataset"))) or {}
        first, last, source = d.get("pre_holdout_first"), d.get("pre_holdout_last"), f"discovery_findings.json datasets.{rec.get('dataset')}"
    elif cat == "macro_study":
        m = src["macro"]
        first, last, source = m.get("pre_holdout_first"), m.get("pre_holdout_last"), "macro_intelligence.json summary"
    elif cat == "forward_strategy":
        w = (rec.get("sample") or {}).get("window")
        if isinstance(w, (list, tuple)) and len(w) == 2:
            first, last, source = w[0], w[1], "record sample.window"
    if not first or not last:
        return None
    return {"first": str(first)[:10], "last": str(last)[:10], "source": source}


def _build_unified_records(conn: sqlite3.Connection | None) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], dict[str, Any]]:
    """Build normalized catalog across registry findings, lab runs, and commissioned requests."""
    reg = KR.build_knowledge_registry(conn)
    lab = KR.load_lab_ledger() or {}
    disc_data = DE.load_discoveries(findings_path=DE.FINDINGS_FILE, limit=250)
    disc_by_id = {str(d["id"]): d for d in (disc_data.get("discoveries") or [])}

    records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    periods = _study_period_sources()

    def _add(rec: dict[str, Any]) -> None:
        rid = str(rec["id"])
        if rid in seen_ids:
            return
        seen_ids.add(rid)
        rec["study_period"] = _study_period(rec, periods)
        records.append(_sanitize_json(rec))

    # 1. Registry findings (PIT hypotheses, ranges, base rates, forward strategies, closed, full lab, commissioned results, MR2/4/5/6, open questions)
    lab_by_run = {f"lab:{e['run_id']}": e for e in (lab.get("experiments") or [])}
    for f in reg.get("findings") or []:
        rid = str(f["id"])
        ds = _infer_dataset(f)
        lane = _infer_lane(f, ds)
        raw_lab = lab_by_run.get(rid)
        raw_disc = disc_by_id.get(rid.split(":", 1)[1]) if rid.startswith("discovery:") else None
        hypothesis = (
            (raw_disc or {}).get("hypothesis")
            or f.get("title")
            or rid
        )
        rec = {
            "id": rid,
            "record_kind": f.get("category"),
            "category": f.get("category"),
            "title": f.get("title"),
            "hypothesis": hypothesis,
            "status": f.get("status"),
            "evidence_kind": f.get("evidence_kind"),
            "dataset": ds,
            "lane": lane,
            "family": (raw_lab or {}).get("family") or (raw_disc or {}).get("category") or (f.get("sample") or {}).get("family") or f.get("category"),
            "horizon_sessions": f.get("horizon_sessions"),
            "methodology": _METHODOLOGY_NOTES.get(str(f.get("category")), "Pre-holdout empirical evaluation."),
            "sample": f.get("sample") or {},
            "metrics": f.get("metrics") or {},
            "baseline": (raw_lab or {}).get("baseline") or (f.get("metrics") or {}).get("baseline") or {},
            "vs_baseline": (raw_lab or {}).get("metrics", {}).get("vs_baseline") or (f.get("metrics") or {}).get("vs_baseline") or {},
            "limitations": list(f.get("limitations") or []),
            "source_ref": f.get("source_ref"),
            "created_at": (raw_lab or {}).get("created_at") or disc_data.get("generated_at"),
            "stage": (raw_lab or {}).get("stage") or "published",
            "target": (raw_lab or {}).get("target"),
            "dataset_hash": (raw_lab or {}).get("dataset_hash"),
        }
        _add(rec)

    # 2. Remaining lab_ledger.json experiments (screen & decision runs not in registry's full/holdout/combine filter)
    for exp in lab.get("experiments") or []:
        rid = f"lab:{exp['run_id']}"
        vs = (exp.get("metrics") or {}).get("vs_baseline") or {}
        st = "supported" if vs.get("better") is True else ("unsupported" if vs.get("better") is False else "experimental")
        _add({
            "id": rid,
            "run_id": exp["run_id"],
            "record_kind": "lab_experiment",
            "category": "lab_experiment",
            "title": f"{exp['scenario_id']} ({exp['target']}, {exp['stage']})",
            "hypothesis": f"{exp['scenario_id']} evaluating {exp['target']} in {exp['family']} family ({exp['stage']} stage).",
            "status": st,
            "evidence_kind": "historical_simulation",
            "dataset": "sandbox_v1" if "macro" in str(exp.get("family", "")).lower() else "pit_v4",
            "lane": "macro" if "macro" in str(exp.get("family", "")).lower() else "stock",
            "family": exp.get("family"),
            "horizon_sessions": 63 if "63s" in str(exp.get("target")) else 21 if "21s" in str(exp.get("target")) else 5 if "5s" in str(exp.get("target")) else None,
            "methodology": _METHODOLOGY_NOTES["lab_experiment"],
            "sample": {
                "folds": exp.get("folds"),
                "dates": (exp.get("metrics") or {}).get("dates"),
                "independent_dates": (exp.get("metrics") or {}).get("independent_dates"),
                "rows": (exp.get("metrics") or {}).get("rows"),
            },
            "metrics": exp.get("metrics") or {},
            "baseline": exp.get("baseline") or {},
            "vs_baseline": vs,
            "limitations": [f"Lab {exp['stage']} evaluation on dataset {exp.get('dataset_hash')}; not live forward validation."],
            "source_ref": f"alpha-engine:lab-run:{exp['run_id']}",
            "created_at": exp.get("created_at"),
            "stage": exp.get("stage"),
            "target": exp.get("target"),
            "dataset_hash": exp.get("dataset_hash"),
        })

    # 3. Commissioned experiments from SQLite (all lifecycle statuses: queued, running, published, failed, cancelled)
    if conn is not None and table_present(conn, "commissioned_experiments"):
        req_rows = conn.execute(
            """
            SELECT e.request_id, e.requested_by_agent, e.ledger_question_ref, e.hypothesis,
                   e.family, e.dataset, e.lane, e.target, e.method, e.baseline, e.horizon,
                   e.inputs_json, e.stage, e.status, e.preregistration_hash, e.created_at,
                   e.claimed_at, e.updated_at,
                   r.result_id, r.run_id, r.verdict, r.summary_json, r.published_at
            FROM commissioned_experiments e
            LEFT JOIN commissioned_experiment_results r ON r.request_id = e.request_id
            ORDER BY e.created_at DESC
            LIMIT 100
            """
        ).fetchall()
        for row in req_rows:
            (
                req_id, agent, q_ref, hyp, fam, ds, lane, target, method, baseline_name,
                horizon, inputs_json, stage, status, pre_hash, created_at, claimed_at,
                updated_at, res_id, run_id, verdict, sum_json, pub_at,
            ) = row
            sum_obj = {}
            if sum_json:
                try:
                    sum_obj = json.loads(sum_json)
                except ValueError:
                    sum_obj = {}
            folds = sum_obj.get("folds")
            inputs = []
            try:
                inputs = json.loads(inputs_json or "[]")
            except ValueError:
                inputs = []
            effective_status = (
                "supported" if str(verdict or "").lower() == "supported"
                else ("unsupported" if str(verdict or "").lower() in ("not_supported", "error")
                      else ("experimental" if verdict else str(status)))
            )
            comm_rec = {
                "id": str(req_id),
                "request_id": str(req_id),
                "result_id": str(res_id) if res_id else None,
                "run_id": str(run_id) if run_id else None,
                "record_kind": "commissioned_experiment",
                "category": "commissioned_experiment",
                "title": f"[{agent}] {str(hyp)[:110]}",
                "hypothesis": str(hyp),
                "requested_by_agent": str(agent),
                "ledger_question_ref": q_ref,
                "status": effective_status,
                "lifecycle_status": str(status),
                "verdict": verdict,
                "evidence_kind": "historical_simulation",
                "dataset": str(ds),
                "lane": str(lane),
                "family": str(fam),
                "target": str(target),
                "method": str(method),
                "baseline_name": str(baseline_name),
                "inputs": inputs,
                "horizon_sessions": int(horizon) if horizon is not None else None,
                "stage": str(stage),
                "preregistration_hash": pre_hash,
                "methodology": f"Pre-registered {method} on {ds} ({lane} lane) targeting {target} vs {baseline_name}.",
                "sample": sum_obj.get("sample") or {"folds": folds, "dataset": ds, "stage": stage},
                "metrics": sum_obj.get("metrics") or {},
                "baseline": sum_obj.get("baseline") or {},
                "vs_baseline": sum_obj.get("vs_baseline") or {},
                "family_trials_at_run": sum_obj.get("family_trials_at_run"),
                "limitations": list(sum_obj.get("limitations") or ["Pre-holdout commissioned run; holdout untouched."]),
                "source_ref": f"alpha-engine:commissioned-request:{req_id}",
                "created_at": created_at,
                "claimed_at": claimed_at,
                "updated_at": updated_at,
                "published_at": pub_at,
            }
            # Replace or add under canonical request_id as well as commissioned:<res_id>
            _add(comm_rec)

    graph = KG.build_knowledge_graph(conn)
    nodes_by_id = {n["id"]: n for n in graph.get("nodes") or []}
    for rec in records:
        rec["graph_node_id"] = _graph_node_for_record(rec, nodes_by_id)

    # Index by every natural alias so clicking any link (record_id, run_id, res_id, graph node id) resolves cleanly
    by_alias: dict[str, dict[str, Any]] = {}
    for rec in records:
        rid = str(rec["id"])
        by_alias[rid] = rec
        if rec.get("run_id"):
            by_alias.setdefault(str(rec["run_id"]), rec)
            by_alias.setdefault(f"lab:{rec['run_id']}", rec)
            by_alias.setdefault(f"experiment:lab:{rec['run_id']}", rec)
        if rec.get("result_id"):
            by_alias.setdefault(str(rec["result_id"]), rec)
            by_alias.setdefault(f"commissioned:{rec['result_id']}", rec)
            by_alias.setdefault(f"finding:commissioned:{rec['result_id']}", rec)
        if rec.get("request_id"):
            req_id = str(rec["request_id"])
            by_alias.setdefault(req_id, rec)
            by_alias.setdefault(f"commissioned:{req_id}", rec)
            by_alias.setdefault(f"experiment:commissioned:{req_id}", rec)
            by_alias.setdefault(f"hypothesis:commissioned:{req_id}", rec)
        if rec.get("graph_node_id"):
            by_alias.setdefault(str(rec["graph_node_id"]), rec)
        if rid.startswith("pit:"):
            hid = rid.split(":", 1)[1]
            by_alias.setdefault(f"hypothesis:{hid}", rec)
            by_alias.setdefault(f"finding:{hid}", rec)
        elif rid.startswith("closed:"):
            by_alias.setdefault(f"finding:closed:{rid.split(':', 1)[1]}", rec)
        elif rid.startswith("horizon_study:"):
            by_alias.setdefault(f"finding:horizon:{rid.split(':', 1)[1]}", rec)
        elif rid.startswith("fundamental_study:"):
            by_alias.setdefault(f"finding:fundamental:{rid.split(':', 1)[1]}", rec)
        elif rid.startswith("macro_study:"):
            by_alias.setdefault(f"finding:macro:{rid.split(':', 1)[1]}", rec)
        elif rid == "base_rates:pit_v4_summary":
            by_alias.setdefault("finding:base_rates_dispersion", rec)

    return records, by_alias, graph


def search_research_library(
    conn: sqlite3.Connection | None,
    *,
    q: str | None = None,
    category: str | None = None,
    status: str | None = None,
    dataset: str | None = None,
    lane: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> dict[str, Any]:
    """Search and facet all published, negative, inconclusive, commissioned, and open records."""
    if limit < 1 or limit > 250:
        raise ValueError("limit must be between 1 and 250")
    if offset < 0:
        raise ValueError("offset must be >= 0")

    records, _, _ = _build_unified_records(conn)

    # Facets reflect full library universe before user filter narrowing
    cat_counts = Counter(str(r.get("category") or "unknown") for r in records)
    status_counts = Counter(str(r.get("status") or "unknown") for r in records)
    dataset_counts = Counter(str(r.get("dataset") or "unknown") for r in records)
    negative_count = sum(1 for r in records if str(r.get("status") or "").lower() in NEGATIVE_OR_INCONCLUSIVE_STATUSES)

    q_norm = q.strip().lower() if q and q.strip() else None
    cat_norm = category.strip().lower() if category and category.strip() and category.strip().lower() != "all" else None
    st_norm = status.strip().lower() if status and status.strip() and status.strip().lower() != "all" else None
    ds_norm = dataset.strip().lower() if dataset and dataset.strip() and dataset.strip().lower() != "all" else None
    lane_norm = lane.strip().lower() if lane and lane.strip() and lane.strip().lower() != "all" else None

    filtered: list[dict[str, Any]] = []
    for r in records:
        if cat_norm and str(r.get("category") or "").lower() != cat_norm:
            continue
        if st_norm:
            r_st = str(r.get("status") or "").lower()
            if st_norm == "negative_or_inconclusive":
                if r_st not in NEGATIVE_OR_INCONCLUSIVE_STATUSES:
                    continue
            elif r_st != st_norm:
                continue
        if ds_norm and str(r.get("dataset") or "").lower() != ds_norm:
            continue
        if lane_norm and str(r.get("lane") or "").lower() != lane_norm:
            continue
        if q_norm:
            hay = " ".join([
                str(r.get("id") or ""),
                str(r.get("title") or ""),
                str(r.get("hypothesis") or ""),
                str(r.get("family") or ""),
                str(r.get("category") or ""),
                str(r.get("dataset") or ""),
                str(r.get("source_ref") or ""),
                str(r.get("requested_by_agent") or ""),
            ]).lower()
            if q_norm not in hay:
                continue
        filtered.append(r)

    page = filtered[offset : offset + limit]
    return {
        "contract": LIBRARY_CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "total": len(filtered),
        "universe_total": len(records),
        "limit": limit,
        "offset": offset,
        "filters": {
            "q": q,
            "category": category,
            "status": status,
            "dataset": dataset,
            "lane": lane,
        },
        "facets": {
            "by_category": dict(sorted(cat_counts.items())),
            "by_status": dict(sorted(status_counts.items())),
            "by_dataset": dict(sorted(dataset_counts.items())),
            "negative_or_inconclusive": negative_count,
        },
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
            "includes_negative_and_inconclusive": True,
        },
        "items": page,
    }


def get_research_record(conn: sqlite3.Connection | None, record_id: str) -> dict[str, Any] | None:
    """Resolve any finding, discovery, lab run, commissioned request, or graph node ID with 1-hop graph context."""
    records, by_alias, graph = _build_unified_records(conn)
    rec = by_alias.get(record_id)
    nodes_by_id = {n["id"]: n for n in graph.get("nodes") or []}
    all_edges = graph.get("edges") or []

    if rec is None:
        # Check if record_id is a standalone graph node (e.g., dataset:pit_v4)
        node = nodes_by_id.get(record_id)
        if node is None:
            return None
        rec = {
            "id": node["id"],
            "record_kind": node.get("node_type"),
            "category": node.get("node_type"),
            "title": node.get("label"),
            "hypothesis": node.get("summary") or node.get("label"),
            "status": node.get("status"),
            "dataset": node["id"].split(":", 1)[1] if node.get("node_type") == "dataset" else "pit_v4",
            "lane": node.get("family"),
            "family": node.get("family"),
            "methodology": _METHODOLOGY_NOTES.get(str(node.get("node_type")), "Scientific Knowledge Graph node."),
            "sample": {},
            "metrics": node.get("metrics") or {},
            "baseline": {},
            "vs_baseline": {},
            "limitations": [],
            "source_ref": node.get("source_ref"),
            "graph_node_id": node["id"],
        }

    g_id = rec.get("graph_node_id")
    graph_node = nodes_by_id.get(g_id) if g_id else None
    incoming: list[dict[str, Any]] = []
    outgoing: list[dict[str, Any]] = []
    neighbor_ids: set[str] = set()

    if g_id:
        for e in all_edges:
            if e["target"] == g_id:
                src = nodes_by_id.get(e["source"])
                linked_rec = by_alias.get(e["source"])
                incoming.append({
                    **e,
                    "node_label": (src or {}).get("label"),
                    "node_type": (src or {}).get("node_type"),
                    "node_status": (src or {}).get("status"),
                    "record_id": (linked_rec or {}).get("id") or e["source"],
                })
                neighbor_ids.add(e["source"])
            elif e["source"] == g_id:
                tgt = nodes_by_id.get(e["target"])
                linked_rec = by_alias.get(e["target"])
                outgoing.append({
                    **e,
                    "node_label": (tgt or {}).get("label"),
                    "node_type": (tgt or {}).get("node_type"),
                    "node_status": (tgt or {}).get("status"),
                    "record_id": (linked_rec or {}).get("id") or e["target"],
                })
                neighbor_ids.add(e["target"])

    neighbors = []
    for nid in sorted(neighbor_ids):
        n = nodes_by_id.get(nid)
        if not n:
            continue
        linked = by_alias.get(nid)
        neighbors.append({
            **n,
            "record_id": (linked or {}).get("id") or nid,
        })

    return _sanitize_json({
        "contract": RECORD_CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "record": rec,
        "graph_context": {
            "graph_node": graph_node,
            "incoming_edges": incoming,
            "outgoing_edges": outgoing,
            "neighbors": neighbors,
        },
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
    })


def build_research_evaluation(conn: sqlite3.Connection | None) -> dict[str, Any]:
    """Aggregate independent calibration, benchmark comparison, base rates, and grading rubric."""
    reg = KR.build_knowledge_registry(conn)
    mh = MH.load_multi_horizon(science_path=MH.SCIENCE_FILE)
    pit = FI.load() or {}
    lab = KR.load_lab_ledger() or {}

    summary = dict(reg.get("summary") or {})
    cal = reg.get("calibrated_ranges") or {}
    br = reg.get("base_rates") or {}

    # Benchmark comparisons from lab_ledger.json (only finite values, sanitized)
    benchmarks: list[dict[str, Any]] = []
    for exp in (lab.get("experiments") or []):
        metrics = exp.get("metrics") or {}
        baseline = exp.get("baseline") or {}
        vs = metrics.get("vs_baseline") or {}
        if not baseline and not vs:
            continue
        benchmarks.append({
            "run_id": exp.get("run_id"),
            "scenario_id": exp.get("scenario_id"),
            "family": exp.get("family"),
            "target": exp.get("target"),
            "stage": exp.get("stage"),
            "folds": exp.get("folds"),
            "candidate_interval_score": metrics.get("interval_score"),
            "baseline_name": baseline.get("name"),
            "baseline_interval_score": baseline.get("interval_score"),
            "candidate_coverage80": metrics.get("coverage80"),
            "baseline_coverage80": baseline.get("coverage80"),
            "candidate_width": metrics.get("median_width"),
            "baseline_width": baseline.get("median_width"),
            "diff": vs.get("diff"),
            "t_stat": vs.get("t"),
            "better": vs.get("better"),
        })

    # Regime / volatility-quintile benchmark comparisons from pit_findings (neutral wording)
    oou = pit.get("price_range_out_of_universe") or {}
    move_benchmarks: dict[str, Any] = {}
    for horizon_key, versions in oou.items():
        if not isinstance(versions, dict):
            continue
        rows = []
        for ver, stats in versions.items():
            if not isinstance(stats, dict) or "coverage80" not in stats:
                continue
            rows.append({
                "version": ver,
                "forecasts": stats.get("forecasts"),
                "coverage80": stats.get("coverage80"),
                "coverage_by_vol_quintile": stats.get("coverage_by_vol_quintile"),
                "quintile_spread": stats.get("quintile_spread"),
                "median_width": stats.get("median_width"),
                "interval_score": stats.get("interval_score"),
                "interval_score_vs_v1": stats.get("interval_score_vs_v1"),
            })
        if rows:
            move_benchmarks[horizon_key] = rows

    # Portfolio range versions (rename 'calm' -> 'baseline_sessions' to avoid UI banned-word ambiguity)
    prc = pit.get("portfolio_range_corrections") or {}
    portfolio_versions = []
    for k in ("A_v2", "B_pooled", "C_market", "C_sym"):
        v = prc.get(k)
        if not isinstance(v, dict):
            continue
        portfolio_versions.append({
            "version": k,
            "coverage80": v.get("coverage80"),
            "baseline_sessions": v.get("calm"),
            "big_move": v.get("big_move"),
            "interval_score": v.get("interval_score"),
            "median_width": v.get("median_width"),
            "score_vs_A": v.get("score_vs_A"),
            "t_vs_A": v.get("t_vs_A"),
        })

    rubric = [
        {
            "metric": "close_within_range",
            "category": "Equity price range",
            "baseline": "Vol-scaled nominal 80% interval (z=1.2816) over prior 20-day realized sigma",
            "scoring": "Binary hit within [low, high] + Winkler interval score at alpha=0.20",
            "void_rule": "Suspended/halted/split discontinuity or missing boundary session close -> void",
        },
        {
            "metric": "relative_return_within_range",
            "category": "Relative benchmark spread",
            "baseline": "Equal-vol spread interval vs benchmark symbol (default SPY)",
            "scoring": "Asset return minus benchmark return checked inside [low, high] + interval score",
            "void_rule": "Missing target or benchmark close on start/end session -> void",
        },
        {
            "metric": "vix_within_range",
            "category": "Volatility index range",
            "baseline": "Point-in-time VIX interval vs realized ^VIX close",
            "scoring": "Level coverage within [low, high] + interval score",
            "void_rule": "Missing ^VIX observation -> void",
        },
        {
            "metric": "vix_term_structure_state",
            "category": "Volatility curve regime",
            "baseline": "Unconditional historical base-rate probabilities over contango / flat / inverted",
            "scoring": "Multi-class Brier score evaluated against observed VIX / VIX3M ratio",
            "void_rule": "Missing ^VIX or ^VIX3M -> void",
        },
        {
            "metric": "realized_vol_within_range",
            "category": "Annualized realized volatility",
            "baseline": "Window annualized close-to-close sigma excluding >50% corporate-action discontinuities",
            "scoring": "Annualized realized vol checked inside [low, high] + interval score",
            "void_rule": "Fewer than 2 valid daily returns -> void",
        },
        {
            "metric": "fundamental_metric_within_range",
            "category": "SEC EDGAR GAAP fundamental metric",
            "baseline": "Latest prior discrete filing before anchor session",
            "scoring": "Evaluates revenue, margins, cash-flow quality, leverage, EPS, or YoY growth from filings filed inside [anchor, end]",
            "void_rule": "No discrete SEC filing filed inside the window -> void",
        },
        {
            "metric": "macro_indicator_within_range",
            "category": "ALFRED point-in-time macroeconomic release",
            "baseline": "Latest prior first-known ALFRED release before anchor session",
            "scoring": "Evaluates 13 FRED/ALFRED series indexed strictly by first-known available_at inside (anchor, deadline]",
            "void_rule": "No ALFRED release with available_at inside the window -> void/pending",
        },
    ]

    return _sanitize_json({
        "contract": EVALUATION_CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "summary": {
            "directional_hypotheses_tested": summary.get("directional_hypotheses_tested", 0),
            "directional_hypotheses_supported": summary.get("directional_hypotheses_supported", 0),
            "forward_strategies_evaluated": summary.get("forward_strategies_evaluated", 0),
            "forward_strategies_validated": summary.get("forward_strategies_validated", 0),
            "base_rate_cells": br.get("cells", 0),
            "base_rate_mean_differences": br.get("cells_differ_from_normal", 0),
            "base_rate_std_dispersion_differences": br.get("cells_std_spread_differs", 0),
            "closed_paths_count": len((reg.get("experiments") or {}).get("closed_paths") or []),
            "family_trials": (reg.get("experiments") or {}).get("family_trials") or [],
        },
        "calibrated_ranges": cal,
        "multi_horizon_calibration": mh.get("horizon_summary") or [],
        "pit_stock_panel_summary": mh.get("pit_stock_panel_summary") or [],
        "base_rates": br,
        "version_benchmarks": move_benchmarks,
        "portfolio_range_benchmarks": portfolio_versions,
        "lab_benchmark_comparisons": benchmarks[:25],
        "check_grading_rubric": rubric,
        "grading_contract": {
            "endpoint": "POST /api/research/grade-checks",
            "contract": CG.CONTRACT,
            "calendar_version": CG.CALENDAR_VERSION,
            "max_horizon_sessions": CG.MAX_HORIZON,
            "supported_metrics": sorted(CG.SUPPORTED_METRICS),
            "valid_term_states": sorted(CG.VALID_TERM_STATES),
            "valid_fundamental_metrics": sorted(CG.VALID_FUNDAMENTAL_METRICS),
            "valid_macro_series": sorted(CG.VALID_MACRO_SERIES),
        },
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "limitations": reg.get("limitations") or [],
    })
