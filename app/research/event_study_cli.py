"""CLI for local event-study execution. Writes only under the research warehouse."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from app.research import event_study as ES
from app.research import event_study_io as IO
from app.research import warehouse as WH
from app.research.study_spec import STUDIES, SpecError, load
from app.research.warehouse import DB


def main() -> int:
    ap = argparse.ArgumentParser(description="Local event-study engine")
    sub = ap.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run")
    run.add_argument("--spec", required=True)
    run.add_argument("--warehouse", type=Path, default=DB)
    run.add_argument("--outcomes", type=Path, default=IO.ETF_BARS)
    run.add_argument("--out", type=Path, default=None)
    rer = sub.add_parser("rerun")
    rer.add_argument("--study-dir", type=Path, required=True)
    rer.add_argument("--outcomes", type=Path, default=None)
    a = ap.parse_args()
    if a.cmd == "run":
        spec_path = Path(a.spec)
        if not spec_path.is_absolute():
            spec_path = STUDIES / spec_path
        spec = load(spec_path)
        if spec["outcomes"]["source"] != "etf_bars":
            raise SystemExit("CLI run currently loads etf_bars; frame studies execute in tests")
        sessions, closes = IO.load_etf_closes(a.outcomes)
        out = a.out or (IO.STUDIES_OUT / spec["id"])
        IO.copy_spec(spec_path, out / "spec.yaml")
        payload = ES.execute(spec, warehouse=a.warehouse, sessions=sessions, closes=closes,
                             outcomes_sha256=IO.file_sha256(a.outcomes), out_dir=out, archive=True)
        print(json.dumps({"study_id": payload["study_id"], "finding_sha256": payload["finding_sha256"],
                          "verdict_counts": payload["verdict_counts"], "out": str(out)}, indent=1))
        return 0
    fresh = rerun(a.study_dir, outcomes_path=a.outcomes)
    print(json.dumps({"reproduced": True, "finding_sha256": fresh["finding_sha256"]}, indent=1))
    return 0


def rerun(study_dir: Path, *, outcomes_path: Path | None = None) -> dict:
    recorded = json.loads((study_dir / "finding.json").read_text())
    spec = load(study_dir / "spec.yaml")
    if spec["spec_sha256"] != recorded["spec_sha256"]:
        raise SpecError("recorded specification hash does not match spec.yaml")
    warehouse = study_dir / "observations.snapshot.db"
    if not warehouse.exists():
        warehouse = Path(recorded["inputs"]["warehouse"])
    if WH.logical_sha256(warehouse) != recorded["inputs"]["observations_logical_sha256"]:
        raise SpecError("dataset snapshot hash does not match the recorded Study")
    if recorded["inputs"]["outcomes_source"] != "etf_bars":
        raise SpecError("rerun of frame outcomes needs the original fixture")
    path = outcomes_path or IO.ETF_BARS
    sessions, closes = IO.load_etf_closes(path)
    digest = IO.file_sha256(path)
    if digest != recorded["inputs"]["outcomes_sha256"]:
        raise SpecError("outcome snapshot hash does not match the recorded Study")
    fresh = ES.execute(spec, warehouse=warehouse, sessions=sessions, closes=closes,
                       outcomes_sha256=digest, out_dir=None, archive=False)
    if fresh["finding_sha256"] != recorded["finding_sha256"]:
        raise SpecError("rerun Finding hash diverged from the recorded Study")
    return fresh


if __name__ == "__main__":
    raise SystemExit(main())
