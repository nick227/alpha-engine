"""CLI for local Compare and Discover. No UI and no trading writes."""
from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

from app.research import correlation as C
from app.research import correlation_io as IO
from app.research.correlation_spec import SPECS, load
from app.research.warehouse import DB


def main() -> int:
    ap = argparse.ArgumentParser(description="Local correlation engine")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("compare", "discover"):
        p = sub.add_parser(name)
        p.add_argument("--spec", required=True)
        p.add_argument("--warehouse", type=Path, default=DB)
        p.add_argument("--owner", default="")
        p.add_argument("--out", type=Path, default=None)
    rer = sub.add_parser("rerun")
    rer.add_argument("--dir", type=Path, required=True)
    rer.add_argument("--warehouse", type=Path, default=None)
    a = ap.parse_args()
    if a.cmd == "rerun":
        print(json.dumps(rerun(a.dir, warehouse=a.warehouse), indent=1))
        return 0
    spec_path = Path(a.spec)
    if not spec_path.is_absolute():
        spec_path = SPECS / spec_path
    spec = load(spec_path)
    fn = C.compare if a.cmd == "compare" else C.discover
    payload = fn(spec, warehouse=a.warehouse, owner_id=a.owner, out_dir=a.out)
    dest = a.out or _default_dir(spec, a.owner)
    dest.mkdir(parents=True, exist_ok=True)
    shutil.copy2(spec_path, dest / "spec.yaml")
    print(json.dumps({"id": payload["id"], "finding_sha256": payload["finding_sha256"],
                      "verdict_counts": payload.get("verdict_counts"),
                      "n_associations": len(payload.get("associations") or []),
                      "out": str(dest)}, indent=1))
    return 0


def _default_dir(spec: dict, owner_id: str) -> Path:
    return IO.OUT / spec["id"] if not owner_id else IO.WH / "private" / owner_id / "comparisons" / spec["id"]


def rerun(study_dir: Path, *, warehouse: Path | None = None) -> dict:
    finding = study_dir / "finding.json"
    recorded = json.loads((finding if finding.exists() else study_dir / "discovery.json").read_text())
    spec = load(study_dir / "spec.yaml")
    if spec["spec_sha256"] != recorded["spec_sha256"]:
        raise SystemExit("spec hash mismatch")
    wh = warehouse or DB
    recs = [r for r in (recorded.get("left"), recorded.get("right")) if r]
    hashes = IO.input_hashes(wh, "etf_bars_sha256" in recorded["inputs"],
                             owner_id=recorded.get("owner_id") or "", datasets=recs)
    versions = (recorded.get("inputs") or {}).get("dataset_versions")
    if versions:
        hashes["dataset_version_hashes"] = IO._version_hashes(recorded.get("owner_id") or "", versions)
        hashes.pop("private_logical_sha256", None)
    for key, digest in hashes.items():
        if key == "private_logical_sha256":
            continue
        if recorded["inputs"].get(key) != digest:
            raise SystemExit("snapshot hash mismatch")
    fn = C.compare if spec["kind"] == "compare" else C.discover
    fresh = fn(spec, warehouse=wh, owner_id=recorded.get("owner_id") or "", persist=False,
               **({"versions": versions} if spec["kind"] == "compare" else {}))
    if fresh["finding_sha256"] != recorded["finding_sha256"]:
        raise SystemExit("rerun hash diverged")
    return {"reproduced": True, "finding_sha256": fresh["finding_sha256"]}


if __name__ == "__main__":
    raise SystemExit(main())
