"""Research Discovery Publication verification & refresh tool (MR 9).

Verifies that all packaged research artifacts exist, satisfy size & pre-holdout governance bounds,
and synthesize cleanly into `knowledge_registry` and `knowledge_graph` with zero dangling edges.

    python -m app.research.publish_registry verify
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from app.research import analogs as AN
from app.research import contradictions as CT
from app.research import discovery_engine as DE
from app.research import fundamentals as FN
from app.research import industry_research as IR
from app.research import investigations as INV
from app.research import knowledge_graph as KG
from app.research import knowledge_registry as KR
from app.research import macro_intelligence as MI
from app.research import multi_horizon as MH
from app.research import syntheses as SYN

MAX_ARTIFACT_BYTES = 1024 * 1024


def verify_artifacts(*, store_dir: Path | None = None) -> dict[str, Any]:
    root = store_dir or KR.LAB_LEDGER_FILE.parent
    paths = {
        "lab_ledger": root / KR.LAB_LEDGER_FILE.name,
        "discovery_findings": root / DE.FINDINGS_FILE.name,
        "macro_analog_states": root / AN.MACRO_ARCHIVE_FILE.name,
        "multi_horizon_science": root / MH.SCIENCE_FILE.name,
        "fundamental_intelligence": root / FN.FUNDAMENTALS_FILE.name,
        "industry_research": root / IR.INDUSTRIES_FILE.name,
        "macro_intelligence": root / MI.MACRO_FILE.name,
        "macro_grading_series": root / MI.MACRO_GRADING_FILE.name,
        "connected_investigations": root / INV.INVESTIGATIONS_FILE.name,
        "contradictions": root / CT.CONTRADICTIONS_FILE.name,
        "research_syntheses": root / SYN.SYNTHESES_FILE.name,
    }
    report: dict[str, Any] = {}
    for name, p in paths.items():
        if not p.exists():
            raise RuntimeError(f"missing packaged artifact: {p}")
        size = p.stat().st_size
        if size > MAX_ARTIFACT_BYTES:
            raise RuntimeError(f"artifact {p.name} exceeds {MAX_ARTIFACT_BYTES} bytes ({size})")
        doc = json.loads(p.read_text(encoding="utf-8"))
        gov = doc.get("governance") or doc.get("holdout_governance") or {}
        if gov.get("holdout_used") is True:
            raise RuntimeError(f"artifact {p.name} violated holdout_used=false")
        report[name] = {"bytes": size, "holdout_ok": True}

    reg = KR.build_knowledge_registry(None)
    graph = KG.build_knowledge_graph(None)
    contra_ids = {
        c["contradiction_id"]
        for c in (json.loads((root / CT.CONTRADICTIONS_FILE.name).read_text(encoding="utf-8")).get("contradictions") or [])
    }
    syn_doc = json.loads((root / SYN.SYNTHESES_FILE.name).read_text(encoding="utf-8"))
    for syn in syn_doc.get("syntheses") or []:
        for cid in syn.get("contradiction_ids") or []:
            if cid not in contra_ids:
                raise RuntimeError(f"synthesis {syn.get('synthesis_id')} references missing contradiction_id {cid!r}")
        cited = syn.get("cited_studies") or []
        if not cited or any(not str(c.get("title") or "").strip() for c in cited):
            raise RuntimeError(f"synthesis {syn.get('synthesis_id')} must have titled cited_studies")
    node_ids = {n["id"] for n in graph["nodes"]}
    dangling = [e for e in graph["edges"] if e["source"] not in node_ids or e["target"] not in node_ids]
    if dangling:
        raise RuntimeError(f"knowledge graph has {len(dangling)} dangling edges")

    return {
        "status": "verified",
        "artifacts": report,
        "registry_findings": reg["summary"]["total_findings"],
        "graph_nodes": graph["summary"]["total_nodes"],
        "graph_edges": graph["summary"]["total_edges"],
        "dangling_edges": 0,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("cmd", choices=["verify"])
    args = ap.parse_args(argv)
    if args.cmd == "verify":
        print(json.dumps(verify_artifacts(), indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
