"""Build and run catalog-wide Discover studies from eligible datasets."""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any

from app.research import correlation as C
from app.research import warehouse as WH
from app.research.catalog_eligibility import inventory
from app.research.correlation_spec import freeze
from app.research.warehouse import DB

HOLD = {"lock_from": "2023-12-01", "source": "sandbox_v1 last 36 months", "access": "forbidden"}
VALIDATION = {
    "min_n": 40, "alpha": 0.05, "min_abs_r": 0.0, "block": 8, "rolling_window": 24,
    "require_ci_excludes_zero": False, "require_rolling_sign": False,
    "multiple_testing": "bh_across_collection",
}


def build_spec(study_id: str, left: dict[str, Any], inv: dict[str, Any], *,
               start: str, end: str) -> dict[str, Any]:
    collection = []
    for row in inv["eligible"]:
        if row["dataset_id"] == left["dataset_id"] and (row.get("entity") or "") == (left.get("entity") or ""):
            continue
        collection.append({"dataset_id": row["dataset_id"], "transform": row["transform"],
                           "entity": row.get("entity") or ""})
    spec = {
        "id": study_id, "kind": "discover", "mode": "exploratory", "frozen_at": "2026-12-23",
        "left": left, "collection": collection, "excluded": inv["excluded"],
        "research_period": {"start": start, "end": end}, "holdout": HOLD,
        "methods": ["pearson", "spearman"], "lags": [0, 1], "validation": VALIDATION,
        "promotion": {"allowed": False, "reason": "Correlation results never feed predictions, trading recommendations or execution."},
    }
    return freeze(spec)


def run_study(study_id: str, left: dict[str, Any], *, warehouse: Path, start: str, end: str,
              owner_id: str = "", entities: dict[str, str] | None = None,
              out_dir: Path | None = None) -> dict[str, Any]:
    entities = entities or {"wiki_pageviews": "XOM", "apewisdom_mentions": "XOM"}
    conn = WH.connect(warehouse)
    try:
        inv = inventory(conn, start=start, end=end, lock_from=HOLD["lock_from"],
                        owner_id=owner_id, entities=entities)
    finally:
        conn.close()
    spec = build_spec(study_id, left, inv, start=start, end=end)
    t0 = time.perf_counter()
    payload = C.discover(spec, warehouse=warehouse, owner_id=owner_id, out_dir=out_dir)
    dest = out_dir
    if dest is None:
        from app.research.correlation_io import OUT
        dest = OUT / study_id if not owner_id else OUT.parent / "private" / owner_id / "comparisons" / study_id
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "spec.yaml").write_text(__import__("yaml").safe_dump(spec, sort_keys=False))
    payload["wall_seconds"] = time.perf_counter() - t0
    payload["inventory"] = {"n_eligible": inv["n_eligible"], "n_excluded": inv["n_excluded"],
                            "excluded": inv["excluded"]}
    return payload


def main() -> int:
    ap = argparse.ArgumentParser(description="Catalog-wide Discover")
    ap.add_argument("--study", required=True)
    ap.add_argument("--left", required=True)
    ap.add_argument("--transform", default="pct_change")
    ap.add_argument("--entity", default="")
    ap.add_argument("--start", default="2015-07-01")
    ap.add_argument("--end", default="2023-11-30")
    ap.add_argument("--owner", default="")
    ap.add_argument("--warehouse", type=Path, default=DB)
    a = ap.parse_args()
    wiki = a.entity or "XOM"
    entities = {"wiki_pageviews": wiki, "apewisdom_mentions": wiki}
    left = {"dataset_id": a.left, "transform": a.transform, "entity": a.entity}
    payload = run_study(a.study, left, warehouse=a.warehouse, start=a.start, end=a.end,
                        owner_id=a.owner, entities=entities)
    print(json.dumps({
        "id": payload["id"], "finding_sha256": payload["finding_sha256"],
        "n_associations": len(payload.get("associations") or []),
        "excluded": payload.get("excluded"), "execution_seconds": payload.get("execution_seconds"),
        "wall_seconds": payload.get("wall_seconds"), "inventory": payload.get("inventory"),
    }, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
