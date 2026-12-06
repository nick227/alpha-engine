"""Incremental Research Refresh Pipeline & Watermark Tracker (MR E2).

Tracks point-in-time observation watermarks in local `observations.db`, refreshes
pre-holdout packaged research artifacts in deterministic dependency order, verifies
holdout locks and size limits, and publishes compact `refresh_status.json`.

Usage:
    python -m app.research.incremental_refresh run [--skip-network] [--refresh-sec] [--refresh-fred] [--dry-run]
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from functools import lru_cache
import json
import os
from pathlib import Path
import sqlite3
from typing import Any

from app.research import industry_research as IR
from app.research import knowledge_registry as KR
from app.research import lab_rules as LR
from app.research import multi_horizon as MH
from app.research import observations as OBS
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-refresh-status/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
REFRESH_STATUS_FILE = STORE / "refresh_status.json"
MAX_TOTAL_FINDINGS_BYTES = 2_200_000


def _scan_observation_watermarks(obs_db: Path = OBS.DB) -> dict[str, Any]:
    if not obs_db.exists():
        return {"warehouse_present": False, "sec": None, "alfred": None}
    conn = sqlite3.connect(f"file:{obs_db.resolve()}?mode=ro", uri=True, timeout=30)
    try:
        has_obs = bool(conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='observations'").fetchone())
        if not has_obs:
            return {"warehouse_present": True, "sec": None, "alfred": None}
        sec_row = conn.execute(
            "SELECT COUNT(*), COUNT(DISTINCT entity), MAX(available_at), MAX(applies_at) "
            "FROM observations WHERE series LIKE 'sec_%'"
        ).fetchone()
        fred_row = conn.execute(
            "SELECT COUNT(*), COUNT(DISTINCT series), MAX(available_at), MAX(applies_at) "
            "FROM observations WHERE series NOT LIKE 'sec_%'"
        ).fetchone()
        return {
            "warehouse_present": True,
            "sec": {
                "rows": int(sec_row[0] or 0),
                "companies": int(sec_row[1] or 0),
                "latest_filed": sec_row[2],
                "latest_period_end": sec_row[3],
            },
            "alfred": {
                "rows": int(fred_row[0] or 0),
                "series_count": int(fred_row[1] or 0),
                "latest_available_at": fred_row[2],
                "latest_applies_at": fred_row[3],
            },
        }
    finally:
        conn.close()


def _artifact_inventory(store_dir: Path) -> tuple[dict[str, dict[str, Any]], int]:
    inventory: dict[str, dict[str, Any]] = {}
    total = 0
    for p in sorted(store_dir.glob("*")):
        if not p.is_file() or p.name == REFRESH_STATUS_FILE.name:
            continue
        size = p.stat().st_size
        total += size
        digest = sha256_hex(p.read_bytes()) if p.suffix == ".json" else sha256_hex(p.name.encode("utf-8"))
        inventory[p.name] = {"bytes": size, "sha256": digest[:16]}
    return inventory, total


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    tmp.replace(path)


def run_incremental_refresh(
    *,
    skip_network: bool = True,
    refresh_sec: bool = False,
    refresh_fred: bool = False,
    dry_run: bool = False,
    store_dir: Path = STORE,
    obs_db: Path = OBS.DB,
    datasets_root: Path | None = None,
) -> dict[str, Any]:
    """Run idempotent pre-holdout refresh across packaged artifacts and record status."""
    steps: list[dict[str, Any]] = []
    before_wm = _scan_observation_watermarks(obs_db)

    if not dry_run and not skip_network:
        if refresh_sec:
            from app.research import fundamentals as FN

            out = FN.build_fundamental_intelligence(obs_db=obs_db, out_path=store_dir / FN.FUNDAMENTALS_FILE.name)
            steps.append({
                "step": "sec_edgar_fundamentals",
                "status": "updated",
                "companies": out["summary"]["companies_covered"],
            })
        if refresh_fred:
            if os.environ.get("FRED_API_KEY", "").strip():
                steps.append({"step": "alfred_fred_sync", "status": "skipped_use_cli_load_fred"})
            else:
                steps.append({"step": "alfred_fred_sync", "status": "skipped_no_fred_api_key"})

    if not dry_run:
        fund_file = store_dir / "fundamental_intelligence.json"
        if fund_file.exists():
            ind = IR.build_industry_research(
                fundamentals_path=fund_file,
                out_path=store_dir / IR.INDUSTRIES_FILE.name,
            )
            steps.append({
                "step": "industry_research",
                "status": "rebuilt",
                "sectors": ind["summary"]["sectors_covered"],
                "companies": ind["summary"]["companies_covered"],
            })

        ds_dir = Path(datasets_root) if datasets_root is not None else MH.DATASETS
        if (ds_dir / "sandbox_v1" / "manifest.json").exists():
            mh = MH.run_multi_horizon(datasets_root=ds_dir, out_path=store_dir / MH.SCIENCE_FILE.name)
            steps.append({
                "step": "multi_horizon_science",
                "status": "rebuilt",
                "horizons": mh["horizons"],
            })

        from app.research.lab import LEDGER

        if LEDGER.exists() and store_dir == STORE:
            snap = KR.package_lab_ledger(lab_db_path=LEDGER, out_path=store_dir / KR.LAB_LEDGER_FILE.name)
            steps.append({
                "step": "lab_ledger_snapshot",
                "status": "rebuilt",
                "experiments": len(snap.get("experiments") or []),
            })

        if obs_db.exists():
            from app.research import macro_intelligence as MI

            mg = MI.build_macro_grading_series(obs_db=obs_db, out_path=store_dir / MI.MACRO_GRADING_FILE.name)
            steps.append({"step": "macro_grading_series", "status": "rebuilt", "series_count": len(mg.get("series") or {})})

        from app.research import contradictions as CT
        from app.research import investigations as INV
        from app.research import syntheses as SYN

        inv_out = INV.build_connected_investigations(
            fundamentals_path=store_dir / "fundamental_intelligence.json",
            industries_path=store_dir / IR.INDUSTRIES_FILE.name,
            horizon_path=store_dir / MH.SCIENCE_FILE.name,
            lab_ledger_path=store_dir / KR.LAB_LEDGER_FILE.name,
            out_path=store_dir / INV.INVESTIGATIONS_FILE.name,
        )
        steps.append({"step": "connected_investigations", "status": "rebuilt", **inv_out["summary"]})

        contra_out = CT.build_contradictions(
            investigations_path=store_dir / INV.INVESTIGATIONS_FILE.name,
            horizon_path=store_dir / MH.SCIENCE_FILE.name,
            discovery_path=store_dir / "discovery_findings.json",
            macro_path=store_dir / "macro_intelligence.json",
            fundamentals_path=store_dir / "fundamental_intelligence.json",
            industries_path=store_dir / IR.INDUSTRIES_FILE.name,
            out_path=store_dir / CT.CONTRADICTIONS_FILE.name,
        )
        steps.append({"step": "contradictions", "status": "rebuilt", **contra_out["summary"]})

        syn_out = SYN.build_syntheses(
            fundamentals_path=store_dir / "fundamental_intelligence.json",
            industries_path=store_dir / IR.INDUSTRIES_FILE.name,
            horizon_path=store_dir / MH.SCIENCE_FILE.name,
            macro_path=store_dir / "macro_intelligence.json",
            investigations_path=store_dir / INV.INVESTIGATIONS_FILE.name,
            contradictions_path=store_dir / CT.CONTRADICTIONS_FILE.name,
            out_path=store_dir / SYN.SYNTHESES_FILE.name,
        )
        steps.append({"step": "research_syntheses", "status": "rebuilt", **syn_out["summary"]})

    from app.research import publish_registry as PR

    verify_res = PR.verify_artifacts(store_dir=store_dir)
    inventory, total_bytes = _artifact_inventory(store_dir)
    if total_bytes > MAX_TOTAL_FINDINGS_BYTES:
        raise RuntimeError(f"packaged findings_data ({total_bytes} bytes) exceeds budget ({MAX_TOTAL_FINDINGS_BYTES})")

    after_wm = _scan_observation_watermarks(obs_db)
    payload: dict[str, Any] = {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "mode": "dry_run" if dry_run else ("network_enabled" if not skip_network else "local_repackage"),
        "dry_run": bool(dry_run),
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "watermarks": after_wm,
        "watermark_deltas": {
            "sec_rows_added": (
                ((after_wm.get("sec") or {}).get("rows", 0)) - ((before_wm.get("sec") or {}).get("rows", 0))
            ),
            "alfred_rows_added": (
                ((after_wm.get("alfred") or {}).get("rows", 0)) - ((before_wm.get("alfred") or {}).get("rows", 0))
            ),
        },
        "steps": steps,
        "verification": verify_res,
        "total_packaged_bytes": total_bytes,
        "artifacts": inventory,
        "recommended_cron": "0 11 * * 6 python -m app.research.incremental_refresh run --skip-network",
    }
    payload["status_sha256"] = sha256_hex(canonical(payload["artifacts"]))

    if not dry_run:
        _atomic_write_json(store_dir / REFRESH_STATUS_FILE.name, payload)
        _cached_refresh_status.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_refresh_status(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_refresh_status(status_path: Path = REFRESH_STATUS_FILE) -> dict[str, Any]:
    data = _cached_refresh_status(str(status_path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "governance": {
                "holdout_used": False,
                "agent_holdout_access": "forbidden",
                "holdout_lock_from": LR.LOCK_FROM,
            },
        }
    return {**data, "status": "available"}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="Run incremental pre-holdout research refresh")
    r.add_argument("--skip-network", action="store_true", help="Do not call external SEC/FRED APIs")
    r.add_argument("--refresh-sec", action="store_true", help="Pull latest SEC EDGAR XBRL filings")
    r.add_argument("--refresh-fred", action="store_true", help="Pull latest ALFRED macro vintages")
    r.add_argument("--dry-run", action="store_true", help="Check watermarks & verify artifacts without writing")
    r.add_argument("--store-dir", type=Path, default=STORE)
    args = ap.parse_args(argv)
    if args.cmd == "run":
        out = run_incremental_refresh(
            skip_network=bool(args.skip_network or not (args.refresh_sec or args.refresh_fred)),
            refresh_sec=bool(args.refresh_sec),
            refresh_fred=bool(args.refresh_fred),
            dry_run=bool(args.dry_run),
            store_dir=args.store_dir,
        )
        print(json.dumps({
            "contract": out["contract"],
            "mode": out["mode"],
            "total_packaged_bytes": out["total_packaged_bytes"],
            "steps": out["steps"],
        }, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
