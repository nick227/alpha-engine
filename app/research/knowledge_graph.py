"""Scientific Knowledge Graph connecting datasets, hypotheses, experiments, findings, discoveries, and open questions (MR 7).

Builds a deterministic directed property graph (`alpha-engine-scientific-knowledge-graph/v1`) from
all Alpha Engine empirical artifacts + live SQLite commissioned experiments & forward strategies,
guaranteeing strict referential integrity (every edge endpoint exists in `nodes`).
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import table_present
from app.research import base_rates as BR
from app.research import contradictions as CT
from app.research import discovery_engine as DE
from app.research import findings as FI
from app.research import fundamentals as FN
from app.research import industry_research as IR
from app.research import investigations as INV
from app.research import knowledge_registry as KR
from app.research import lab_rules as LR
from app.research import macro_intelligence as MI
from app.research import multi_horizon as MH
from app.research import syntheses as SYN
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-scientific-knowledge-graph/v1"
NODE_TYPES = ("dataset", "hypothesis", "experiment", "finding", "discovery", "open_question", "synthesis")
EDGE_TYPES = ("uses_dataset", "tested_by", "supports", "contradicts", "inconclusive_on", "extends", "motivates", "follows_up", "synthesizes")


def _add_node(nodes: dict[str, dict[str, Any]], node_id: str, **attrs: Any) -> None:
    if node_id not in nodes:
        nodes[node_id] = {"id": node_id, **attrs}


def _add_edge(
    edges: list[dict[str, Any]],
    edge_keys: set[tuple[str, str, str]],
    source: str,
    target: str,
    edge_type: str,
    **attrs: Any,
) -> None:
    if source == target:
        return
    key = (source, target, edge_type)
    if key in edge_keys:
        return
    edge_keys.add(key)
    edges.append({"source": source, "target": target, "edge_type": edge_type, **attrs})


def _verdict_edge(verdict_or_status: str | None) -> str:
    s = str(verdict_or_status or "").lower()
    if s in ("supported", "pass"):
        return "supports"
    if s in ("not_supported", "unsupported", "closed", "contradicted"):
        return "contradicts"
    return "inconclusive_on"


def build_knowledge_graph(
    conn: sqlite3.Connection | None,
    *,
    node_type: str | None = None,
    focus_node: str | None = None,
    family: str | None = None,
    status: str | None = None,
    depth: int = 1,
    discovery_path: Path = DE.FINDINGS_FILE,
    horizon_path: Path = MH.SCIENCE_FILE,
    fundamentals_path: Path = FN.FUNDAMENTALS_FILE,
    macro_path: Path = MI.MACRO_FILE,
    lab_ledger_path: Path = KR.LAB_LEDGER_FILE,
) -> dict[str, Any]:
    if node_type is not None and node_type not in NODE_TYPES:
        raise ValueError(f"invalid node_type {node_type!r}; expected {NODE_TYPES}")
    if depth not in (1, 2):
        raise ValueError("depth must be 1 or 2")

    nodes: dict[str, dict[str, Any]] = {}
    edges: list[dict[str, Any]] = []
    edge_keys: set[tuple[str, str, str]] = set()

    # 1. Core datasets
    datasets_meta = [
        ("dataset:pit_v4", "pit_v4 survivorship-free stock panel", "stock", "1,576 tickers, pre-holdout < 2026-05-28"),
        ("dataset:sandbox_v1", "sandbox_v1 20-year macro & cross-asset panel", "macro", "20 entities 2005-2023, 36m holdout locked"),
        ("dataset:sec_edgar_xbrl", "SEC EDGAR XBRL discrete filings", "fundamental", "Expanded S&P 500 equities indexed strictly by filed date"),
        ("dataset:alfred_macro_vintages", "ALFRED first-known macro vintages", "macro", "12 FRED series with available_at < session"),
        ("dataset:live_session_bars", "Canonical forward session_bars", "forward", "Operational forward evaluation tier"),
    ]
    for ds_id, label, lane, desc in datasets_meta:
        _add_node(nodes, ds_id, node_type="dataset", label=label, family=lane, status="active", summary=desc)

    # 2. Pre-registered PIT hypotheses + baseline dispersion (pit_findings.json & base_rates.json)
    pit = FI.load()
    if pit:
        for hyp in pit.get("hypotheses") or []:
            hid = str(hyp["id"])
            h_node = f"hypothesis:{hid}"
            f_node = f"finding:{hid}"
            fam = str(hyp.get("family") or "directional")
            h_status = "supported" if hyp.get("supported") else "not_supported"
            _add_node(
                nodes,
                h_node,
                node_type="hypothesis",
                label=hyp.get("name") or hid,
                family=fam,
                status=h_status,
                horizon_sessions=hyp.get("horizon_sessions"),
                source_ref=f"alpha-engine:pit-hypothesis:{hid}",
            )
            _add_node(
                nodes,
                f_node,
                node_type="finding",
                label=f"{hid}: {hyp.get('name') or hid} outcome",
                family=fam,
                status=h_status,
                metrics={"p_holm": hyp.get("p_holm"), "ic": hyp.get("rank_ic")},
                source_ref=f"alpha-engine:pit-hypothesis:{hid}",
            )
            _add_edge(edges, edge_keys, h_node, "dataset:pit_v4", "uses_dataset")
            _add_edge(edges, edge_keys, f_node, h_node, _verdict_edge(h_status))

    br_loaded = BR.load()
    if br_loaded:
        br_man, _ = br_loaded
        _add_node(
            nodes,
            "finding:base_rates_dispersion",
            node_type="finding",
            label=f"Historical dispersion differences across {br_man.get('cells')} state cells",
            family="dispersion",
            status="supported",
            metrics={"cells": br_man.get("cells"), "std_spread_differs": br_man.get("cells_std_spread_differs")},
            source_ref=f"alpha-engine:base-rates:{br_man.get('tableAsOf')}",
        )
        _add_edge(edges, edge_keys, "finding:base_rates_dispersion", "dataset:pit_v4", "uses_dataset")

    # 3. Local lab experiments & closed paths (lab_ledger.json)
    lab = None
    if lab_ledger_path.exists():
        try:
            lab = json.loads(lab_ledger_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            lab = None
    if lab:
        for cp in lab.get("closed_paths") or []:
            cp_node = f"finding:closed:{cp['id']}"
            _add_node(
                nodes,
                cp_node,
                node_type="finding",
                label=f"Closed path: {cp['id']}",
                family=str(cp.get("family") or "lab"),
                status="not_supported",
                summary=cp.get("reason"),
                source_ref=cp.get("source_ref") or f"alpha-engine:lab-closed:{cp['id']}",
            )
            ds = "dataset:sandbox_v1" if cp.get("lane") == "macro" else "dataset:pit_v4"
            _add_edge(edges, edge_keys, cp_node, ds, "uses_dataset")

        for exp in (lab.get("experiments") or [])[:40]:
            rid = str(exp["run_id"])
            enode = f"experiment:lab:{rid}"
            vs = (exp.get("metrics") or {}).get("vs_baseline") or {}
            st = "supported" if vs.get("better") is True else ("not_supported" if vs.get("better") is False else "inconclusive")
            _add_node(
                nodes,
                enode,
                node_type="experiment",
                label=f"{exp['scenario_id']} ({exp['target']}, {exp['stage']})",
                family=str(exp.get("family") or "lab"),
                status=st,
                metrics={"diff": vs.get("diff"), "t": vs.get("t")},
                source_ref=f"alpha-engine:lab-run:{rid}",
            )
            _add_edge(edges, edge_keys, enode, "dataset:pit_v4", "uses_dataset")

    # 4. Commissioned experiments & signed results (live SQLite tables, read-only)
    if conn is not None and table_present(conn, "commissioned_experiments"):
        exp_rows = conn.execute(
            "SELECT request_id, requested_by_agent, hypothesis, family, dataset, target, stage, status "
            "FROM commissioned_experiments ORDER BY created_at DESC LIMIT 100"
        ).fetchall()
        res_by_req: dict[str, tuple] = {}
        if table_present(conn, "commissioned_experiment_results"):
            for r in conn.execute(
                "SELECT request_id, result_id, run_id, verdict FROM commissioned_experiment_results"
            ).fetchall():
                res_by_req[str(r[0])] = r

        for req_id, agent, hyp, fam, ds, target, stage, st in exp_rows:
            h_node = f"hypothesis:commissioned:{req_id}"
            e_node = f"experiment:commissioned:{req_id}"
            ds_node = "dataset:sandbox_v1" if ds == "sandbox_v1" else "dataset:pit_v4"
            _add_node(
                nodes,
                h_node,
                node_type="hypothesis",
                label=str(hyp)[:140],
                family=str(fam),
                status=str(st),
                requested_by_agent=str(agent),
                source_ref=f"alpha-engine:commissioned-request:{req_id}",
            )
            _add_node(
                nodes,
                e_node,
                node_type="experiment",
                label=f"Commissioned {ds} {target} ({stage}) by {agent}",
                family=str(fam),
                status=str(st),
                source_ref=f"alpha-engine:commissioned-request:{req_id}",
            )
            _add_edge(edges, edge_keys, h_node, e_node, "tested_by")
            _add_edge(edges, edge_keys, e_node, ds_node, "uses_dataset")
            if req_id in res_by_req:
                _, res_id, run_id, verdict = res_by_req[req_id]
                f_node = f"finding:commissioned:{res_id}"
                _add_node(
                    nodes,
                    f_node,
                    node_type="finding",
                    label=f"Commissioned verdict: {verdict} ({req_id})",
                    family=str(fam),
                    status=str(verdict),
                    source_ref=f"alpha-engine:lab-run:{run_id}",
                )
                _add_edge(edges, edge_keys, f_node, h_node, _verdict_edge(verdict))
                _add_edge(edges, edge_keys, e_node, f_node, "extends")

    # 5. MR 2 Discoveries & follow-up open questions
    disc = DE.load_discoveries(findings_path=discovery_path)
    for d in disc.get("discoveries") or []:
        did = str(d["id"])
        d_node = f"discovery:{did}"
        verdict = str(d.get("verdict") or "not_supported")
        ds_node = "dataset:pit_v4" if d.get("dataset") == "pit_v4" else "dataset:sandbox_v1"
        _add_node(
            nodes,
            d_node,
            node_type="discovery",
            label=str(d.get("hypothesis") or did)[:160],
            family=str(d.get("category") or "discovery"),
            status=verdict,
            metrics={"t_nw": d.get("t_nw"), "p_holm": d.get("p_holm"), "effect": d.get("effect")},
            source_ref=f"alpha-engine:discovery:{did}",
        )
        _add_edge(edges, edge_keys, d_node, ds_node, "uses_dataset")
        if d.get("category") == "volatility_structure" and "finding:base_rates_dispersion" in nodes:
            _add_edge(edges, edge_keys, d_node, "finding:base_rates_dispersion", "extends")
        if verdict == "tentative":
            q_node = f"open_question:follow_up:{did}"
            _add_node(
                nodes,
                q_node,
                node_type="open_question",
                label=f"Investigate tentative pattern {did} (unadjusted p={d.get('p_value')}, p_holm={d.get('p_holm')})",
                family=str(d.get("category") or "discovery"),
                status="open",
                source_ref=f"alpha-engine:open-question:{did}",
            )
            _add_edge(edges, edge_keys, d_node, q_node, "motivates")

    # 6. MR 4 Multi-horizon findings + open question on quarterly stock sample
    mh = MH.load_multi_horizon(science_path=horizon_path)
    for hs in mh.get("horizon_summary") or []:
        h = int(hs["horizon_sessions"])
        m_node = f"finding:horizon:{h}s"
        _add_node(
            nodes,
            m_node,
            node_type="finding",
            label=f"Multi-horizon {h}s ({hs['horizon_label']}): median VR={hs.get('median_variance_ratio')}, cov80={hs.get('mean_wf_coverage80')}",
            family="multi_horizon",
            status="supported" if (hs.get("holm_significant_non_random_walk") or 0) > 0 else "informative",
            metrics=hs,
            source_ref=f"alpha-engine:multi-horizon:{h}s",
        )
        _add_edge(edges, edge_keys, m_node, "dataset:sandbox_v1", "uses_dataset")

    for p_sum in mh.get("pit_stock_panel_summary") or []:
        if p_sum.get("sample_sufficiency") == "insufficient_independent_episodes":
            h = int(p_sum["horizon_sessions"])
            q_node = f"open_question:pit_horizon_{h}s_sample"
            _add_node(
                nodes,
                q_node,
                node_type="open_question",
                label=f"Accumulate additional pre-holdout quarters for {h}s stock-panel inference (currently {p_sum.get('independent_episodes')} quarters)",
                family="multi_horizon",
                status="open",
                source_ref=f"alpha-engine:open-question:pit-horizon-{h}s",
            )
            if f"finding:horizon:{h}s" in nodes:
                _add_edge(edges, edge_keys, f"finding:horizon:{h}s", q_node, "motivates")

    # 7. MR 5 / MR E1 Fundamental & Comparative Industry studies
    fn_data = FN.load_fundamentals(fundamentals_path=fundamentals_path)
    for st in fn_data.get("empirical_studies") or []:
        sid = str(st["id"])
        f_node = f"finding:fundamental:{sid}"
        _add_node(
            nodes,
            f_node,
            node_type="finding",
            label=str(st.get("hypothesis") or sid)[:160],
            family="fundamentals",
            status=str(st.get("verdict") or "not_supported"),
            metrics={"diff": st.get("diff"), "t_stat": st.get("t_stat"), "p_value": st.get("p_value")},
            source_ref=f"alpha-engine:fundamental-study:{sid}",
        )
        _add_edge(edges, edge_keys, f_node, "dataset:sec_edgar_xbrl", "uses_dataset")
        _add_edge(edges, edge_keys, f_node, "dataset:pit_v4", "uses_dataset")

    ir_data = IR.load_industries()
    for cst in ir_data.get("cross_sector_studies") or []:
        sid = str(cst["id"])
        f_node = f"finding:fundamental:{sid}"
        _add_node(
            nodes,
            f_node,
            node_type="finding",
            label=str(cst.get("hypothesis") or sid)[:160],
            family="fundamentals",
            status=str(cst.get("verdict") or "not_supported"),
            metrics={
                "h_statistic": cst.get("h_statistic"),
                "approx_p_value": cst.get("approx_p_value"),
                "observations": cst.get("observations"),
            },
            source_ref=f"alpha-engine:industry-study:{sid}",
        )
        _add_edge(edges, edge_keys, f_node, "dataset:sec_edgar_xbrl", "uses_dataset")

    # 8. MR 6 Macro intelligence regime studies (top contrasts)
    mi_data = MI.load_macro_intelligence(macro_path=macro_path)
    for ctr in (mi_data.get("regime_contrasts") or [])[:15]:
        cid = str(ctr["id"])
        m_node = f"finding:macro:{cid}"
        _add_node(
            nodes,
            m_node,
            node_type="finding",
            label=f"{ctr['asset']} {ctr['horizon_sessions']}s {ctr['regime_type']}: {ctr['high_regime']} vs {ctr['low_regime']}",
            family="macro",
            status=str(ctr.get("verdict") or "not_supported"),
            metrics={"diff": ctr.get("diff"), "t_stat": ctr.get("t_stat"), "p_holm": ctr.get("p_holm")},
            source_ref=f"alpha-engine:macro-study:{cid}",
        )
        _add_edge(edges, edge_keys, m_node, "dataset:alfred_macro_vintages", "uses_dataset")
        _add_edge(edges, edge_keys, m_node, "dataset:sandbox_v1", "uses_dataset")

    def _resolve_graph_ref(rec_id: str) -> str | None:
        cands = [rec_id]
        if rec_id.startswith("pit:"):
            tail = rec_id.split(":", 1)[1]
            cands.extend([f"finding:{tail}", f"hypothesis:{tail}"])
        elif rec_id.startswith("closed:"):
            cands.append(f"finding:closed:{rec_id.split(':', 1)[1]}")
        elif rec_id.startswith("lab:"):
            cands.append(f"experiment:lab:{rec_id.split(':', 1)[1]}")
        elif rec_id.startswith("horizon_study:"):
            cands.append(f"finding:horizon:{rec_id.split(':', 1)[1]}")
        elif rec_id.startswith("fundamental_study:"):
            cands.append(f"finding:fundamental:{rec_id.split(':', 1)[1]}")
        elif rec_id.startswith("macro_study:"):
            cands.append(f"finding:macro:{rec_id.split(':', 1)[1]}")
        elif rec_id == "base_rates:pit_v4_summary":
            cands.append("finding:base_rates_dispersion")
        return next((c for c in cands if c in nodes), None)

    # 9. MR E3 Connected Investigations, Contradictions & Research Syntheses
    inv_data = INV.load_investigations()
    for item in inv_data.get("investigations") or []:
        iid = str(item["investigation_id"])
        i_node = f"investigation:{iid}"
        _add_node(
            nodes,
            i_node,
            node_type="experiment",
            label=str(item.get("title") or iid)[:160],
            family=str(item.get("dataset") or "investigation"),
            status=str(item.get("verdict") or "not_supported"),
            metrics=item.get("metrics") or {},
            source_ref=f"alpha-engine:investigation:{iid}",
        )
        ds_id = "dataset:sandbox_v1" if item.get("dataset") == "sandbox_v1" else (
            "dataset:sec_edgar_xbrl" if item.get("dataset") == "sec_edgar_xbrl" else "dataset:pit_v4"
        )
        _add_edge(edges, edge_keys, i_node, ds_id, "uses_dataset")
        rel = str(item.get("relation_type") or "follows_up")
        etype = "follows_up" if rel == "follows_up" else ("contradicts" if rel == "challenges" else "extends")
        for orig in item.get("origin_record_ids") or []:
            tgt = _resolve_graph_ref(str(orig))
            if tgt:
                _add_edge(edges, edge_keys, i_node, tgt, etype)

    contra_data = CT.load_contradictions()
    for c in contra_data.get("contradictions") or []:
        cid = str(c["contradiction_id"])
        c_node = f"contradiction:{cid}"
        _add_node(
            nodes,
            c_node,
            node_type="finding",
            label=str(c.get("title") or cid)[:160],
            family=str(c.get("kind") or "contradiction"),
            status=str(c.get("status") or "unresolved"),
            source_ref=f"alpha-engine:contradiction:{cid}",
        )
        a_ref = _resolve_graph_ref(str((c.get("side_a") or {}).get("record_id") or ""))
        b_ref = _resolve_graph_ref(str((c.get("side_b") or {}).get("record_id") or ""))
        if a_ref:
            _add_edge(edges, edge_keys, c_node, a_ref, "contradicts")
        if b_ref:
            _add_edge(edges, edge_keys, c_node, b_ref, "contradicts")
        if a_ref and b_ref:
            _add_edge(edges, edge_keys, a_ref, b_ref, "contradicts")

    syn_data = SYN.load_syntheses()
    for s in syn_data.get("syntheses") or []:
        sid = str(s["synthesis_id"])
        s_node = f"synthesis:{sid}"
        _add_node(
            nodes,
            s_node,
            node_type="synthesis",
            label=str(s.get("title") or sid)[:160],
            family=str(s.get("topic") or "synthesis"),
            status="supported" if s.get("confidence_label") == "high_evidence" else "experimental",
            source_ref=f"alpha-engine:synthesis:{sid}",
        )
        for rid in (s.get("supporting_record_ids") or []) + (s.get("negative_result_ids") or []) + (s.get("contradicting_record_ids") or []):
            tgt = _resolve_graph_ref(str(rid))
            if tgt:
                _add_edge(edges, edge_keys, s_node, tgt, "synthesizes")
        for cid in s.get("contradiction_ids") or []:
            c_ref = f"contradiction:{cid}"
            if c_ref in nodes:
                _add_edge(edges, edge_keys, s_node, c_ref, "synthesizes")

    # Referential integrity guard over full graph before slicing/filtering
    valid_edges = [e for e in edges if e["source"] in nodes and e["target"] in nodes]

    # Subgraph filtering
    selected_ids: set[str]
    if focus_node is not None:
        if focus_node not in nodes:
            raise ValueError(f"unknown focus_node {focus_node!r}")
        adj: dict[str, set[str]] = {nid: set() for nid in nodes}
        for e in valid_edges:
            adj[e["source"]].add(e["target"])
            adj[e["target"]].add(e["source"])
        visited = {focus_node}
        q: deque[tuple[str, int]] = deque([(focus_node, 0)])
        while q:
            cur, d = q.popleft()
            if d >= depth:
                continue
            for nxt in adj.get(cur, ()):
                if nxt not in visited:
                    visited.add(nxt)
                    q.append((nxt, d + 1))
        selected_ids = visited
    else:
        selected_ids = set(nodes.keys())

    if node_type is not None:
        selected_ids = {nid for nid in selected_ids if nodes[nid].get("node_type") == node_type}
    if family is not None:
        fam_l = family.strip().lower()
        selected_ids = {nid for nid in selected_ids if str(nodes[nid].get("family", "")).lower() == fam_l}
    if status is not None:
        st_l = status.strip().lower()
        selected_ids = {nid for nid in selected_ids if str(nodes[nid].get("status", "")).lower() == st_l}

    out_nodes = [nodes[nid] for nid in sorted(selected_ids)]
    out_edges = [e for e in valid_edges if e["source"] in selected_ids and e["target"] in selected_ids]

    counts_by_type = {nt: sum(1 for n in out_nodes if n["node_type"] == nt) for nt in NODE_TYPES}
    counts_by_edge = {et: sum(1 for e in out_edges if e["edge_type"] == et) for et in EDGE_TYPES}

    return {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "filters": {"node_type": node_type, "focus_node": focus_node, "family": family, "status": status, "depth": depth},
        "summary": {
            "total_nodes": len(nodes),
            "total_edges": len(valid_edges),
            "returned_nodes": len(out_nodes),
            "returned_edges": len(out_edges),
            "by_node_type": counts_by_type,
            "by_edge_type": counts_by_edge,
        },
        "nodes": out_nodes,
        "edges": out_edges,
        "graph_sha256": sha256_hex(canonical({"nodes": out_nodes, "edges": out_edges})),
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
    }
