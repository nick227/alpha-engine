"""Compare and Discover: the only caller-facing correlation operations.

    python -m app.research.correlation compare --spec wti_xle_v1.yaml
    python -m app.research.correlation discover --spec synthetic_discover_v1.yaml
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.research import correlation_io as IO
from app.research import correlation_stats as ST
from app.research import evaluation as EV
from app.research.correlation_spec import SpecError, freeze
from app.research.pit_features import _commit
from app.research.owner_store import close_all, resolve_dataset
from app.research.series_align import METHODOLOGY, align_pair
from app.research.series_panel import PanelError


def compare(spec: dict[str, Any], *, warehouse: Path, owner_id: str = "",
            out_dir: Path | None = None, exposure_path: Path | None = None,
            persist: bool = True, versions: dict[str, int] | None = None) -> dict[str, Any]:
    spec = freeze(spec) if "spec_sha256" not in spec else spec
    if spec["kind"] != "compare":
        raise SpecError("compare() requires kind=compare")
    _guard_confirmation(spec, exposure_path)
    left_conn, left = resolve_dataset(spec["left"]["dataset_id"], owner_id=owner_id, warehouse=warehouse)
    right_conn, right = resolve_dataset(spec["right"]["dataset_id"], owner_id=owner_id, warehouse=warehouse)
    try:
        _guard_descriptive(spec, left, right)
        panel = align_pair(left_conn, spec["left"]["dataset_id"], spec["right"]["dataset_id"], spec,
                           owner_id=owner_id, left_entity=spec["left"].get("entity", ""),
                           right_entity=spec["right"].get("entity", ""),
                           left_conn=left_conn, right_conn=right_conn, versions=versions)
    finally:
        close_all(left_conn, right_conn)
    rows = _family(panel, spec)
    _adjust(rows, method="holm")
    findings = [_finding(spec, row) for row in rows]
    payload = _payload(spec, warehouse, panel, findings, owner_id, kind="compare", recs=[left, right],
                       versions=versions)
    if persist:
        dest = out_dir or IO.out_dir_for(spec["id"], [left, right], owner_id)
        IO.write_json(dest / "finding.json", payload)
    return payload


def discover(spec: dict[str, Any], *, warehouse: Path, owner_id: str = "",
             out_dir: Path | None = None, exposure_path: Path | None = None,
             persist: bool = True) -> dict[str, Any]:
    spec = freeze(spec) if "spec_sha256" not in spec else spec
    if spec["kind"] != "discover":
        raise SpecError("discover() requires kind=discover")
    if spec["mode"] != "exploratory":
        raise SpecError("discover is exploratory; confirmation needs untouched data")
    left_conn, left_rec = resolve_dataset(spec["left"]["dataset_id"], owner_id=owner_id, warehouse=warehouse)
    recs = [left_rec]
    associations = []
    opened = [left_conn]
    try:
        for item in spec["collection"]:
            right_conn, right_rec = resolve_dataset(item["dataset_id"], owner_id=owner_id, warehouse=warehouse)
            opened.append(right_conn)
            recs.append(right_rec)
            pair_spec = dict(spec)
            pair_spec["kind"] = "compare"
            pair_spec["mode"] = "exploratory"
            pair_spec["right"] = item
            panel = align_pair(left_conn, spec["left"]["dataset_id"], item["dataset_id"], pair_spec,
                               owner_id=owner_id, left_entity=spec["left"].get("entity", ""),
                               right_entity=item.get("entity", ""),
                               left_conn=left_conn, right_conn=right_conn)
            for row in _family(panel, spec):
                row["right_dataset_id"] = item["dataset_id"]
                associations.append(row)
            _record_pair(spec, item["dataset_id"], exposure_path)
    finally:
        close_all(*opened)
    _adjust(associations, method="bh")
    payload = _payload(spec, warehouse, {"coverage": {}, "left_meta": {}, "right_meta": {},
                                         "publication": {}, "frequency": None},
                       associations, owner_id, kind="discover", recs=recs)
    payload["associations"] = [_assoc(spec, row) for row in associations]
    payload["finding_sha256"] = IO.finding_sha256(payload)
    if persist:
        dest = out_dir or IO.out_dir_for(spec["id"], recs, owner_id)
        IO.write_json(dest / "discovery.json", payload)
    return payload


def _guard_descriptive(spec: dict[str, Any], left: dict[str, Any], right: dict[str, Any]) -> None:
    if spec.get("mode") != "confirmatory":
        return
    bad = [r["dataset_id"] for r in (left, right)
           if (r.get("knowable") or "") in {"unknown_availability", "descriptive_only"}]
    if bad:
        raise PanelError("confirmatory Compare requires point-in-time availability: " + ",".join(bad))


def _guard_confirmation(spec: dict[str, Any], exposure_path: Path | None) -> None:
    if spec["mode"] != "confirmatory":
        return
    req = (spec.get("confirmation") or {}).get("require_untouched", True)
    if not req:
        return
    path = exposure_path or IO.EXPOSURE
    period = spec["research_period"]
    if IO.overlaps_exposure(spec["left"]["dataset_id"], spec["right"]["dataset_id"],
                            period["start"], period["end"], path):
        raise SpecError("confirmatory Compare cannot reuse a sample already exposed by Discover")


def _family(panel: dict[str, Any], spec: dict[str, Any]) -> list[dict[str, Any]]:
    rules = spec["validation"]
    rows = []
    for method in spec["methods"]:
        for lag in spec["lags"]:
            est = ST.estimate(panel["left"], panel["right"], method=method, lag=int(lag),
                              min_n=int(rules["min_n"]), block=int(rules.get("block", 8)))
            est["rolling"] = ST.rolling_stability(panel["left"], panel["right"], method=method,
                                                  window=int(rules.get("rolling_window", 24)), lag=int(lag))
            lag0 = ST.estimate(panel["left"], panel["right"], method="pearson", lag=0,
                               min_n=int(rules["min_n"]), block=int(rules.get("block", 8)))
            change_r = lag0["r"] if spec["left"]["transform"] != "level" else None
            est["trend"] = ST.trend_diagnostic(panel["level_left"], panel["level_right"], change_r,
                                               min_n=int(rules["min_n"]))
            est["coverage"] = panel["coverage"]
            est["publication"] = panel["publication"]
            rows.append(est)
    return rows


def _adjust(rows: list[dict[str, Any]], *, method: str) -> None:
    pvals = {str(i): row["p"] for i, row in enumerate(rows) if row.get("p") is not None}
    adj = EV.holm(pvals) if method == "holm" else EV.benjamini_hochberg(pvals)
    for i, row in enumerate(rows):
        row["p_adj"] = adj.get(str(i))
        row["adjust"] = method


def _finding(spec: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
    expected = spec.get("expected_sign", "either")
    v = ST.verdict(row, spec["validation"], expected)
    return {**row, "verdict": v, "market_pattern": v == "supported" and spec["mode"] == "confirmatory",
            "expected_sign": expected, "mode": spec["mode"]}


def _assoc(spec: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
    return {**row, "verdict": "insufficient_sample" if row.get("insufficient") else "exploratory",
            "market_pattern": False, "mode": "exploratory"}


def _payload(spec, warehouse, panel, findings, owner_id, *, kind: str,
             recs: list[dict[str, Any]] | None = None,
             versions: dict[str, int] | None = None) -> dict[str, Any]:
    uses_etf = any(str(s.get("dataset_id", "")).startswith("etf:")
                   for s in (spec.get("left"), spec.get("right"), *(spec.get("collection") or [])) if s)
    payload = {
        "id": spec["id"], "kind": kind, "mode": spec["mode"], "spec_sha256": spec["spec_sha256"],
        "executed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "code_commit": _commit(), "promotion": spec["promotion"],
        "research_period": spec["research_period"], "holdout": spec.get("holdout") or {},
        "owner_id": owner_id, "inputs": IO.input_hashes(
            warehouse, uses_etf, owner_id=owner_id, datasets=recs, versions=versions),
        "left": panel.get("left_meta"), "right": panel.get("right_meta"),
        "frequency": panel.get("frequency"), "coverage": panel.get("coverage"),
        "publication": panel.get("publication"),
        "methodology": panel.get("methodology") or METHODOLOGY,
        "pit_status": panel.get("pit_status") or "pit_validated",
        "sample": (panel.get("coverage") or {}).get("sample"),
        "findings": findings if kind == "compare" else [],
        "verdict_counts": _counts(findings) if kind == "compare" else {},
    }
    if payload.get("pit_status") == "descriptive_only":
        payload["research_claim"] = "descriptive_only"
    else:
        payload["research_claim"] = "pit_validated"
    payload["finding_sha256"] = IO.finding_sha256(payload)
    return payload


def _counts(findings: list[dict[str, Any]]) -> dict[str, int]:
    out = {"supported": 0, "not_supported": 0, "insufficient_sample": 0, "exploratory": 0}
    for f in findings:
        out[f["verdict"]] = out.get(f["verdict"], 0) + 1
    return out


def _record_pair(spec: dict[str, Any], right_id: str, exposure_path: Path | None) -> None:
    period = spec["research_period"]
    IO.record_exposure({
        "discover_id": spec["id"], "left": spec["left"]["dataset_id"], "right": right_id,
        "start": period["start"], "end": period["end"], "spec_sha256": spec["spec_sha256"],
    }, exposure_path or IO.EXPOSURE)

if __name__ == "__main__":
    from app.research.correlation_cli import main
    raise SystemExit(main())
