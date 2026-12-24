"""Reusable event-study engine. Domain parameters live in frozen Study specs.

    python -m app.research.event_study run --spec wti_shock_v1.yaml
    python -m app.research.event_study rerun --study-dir ~/alpha-research/warehouse/studies/wti_shock_v1
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.research import evaluation as EV
from app.research import event_study_io as IO
from app.research import event_study_stats as ST
from app.research import warehouse as WH
from app.research.occurrences import match
from app.research.pit_features import _commit
from app.research.study_spec import SpecError, freeze


def execute(spec: dict[str, Any], *, warehouse: Path, sessions: list[str],
            closes: dict[str, dict[str, float]], outcomes_sha256: str,
            out_dir: Path | None = None, archive: bool = False) -> dict[str, Any]:
    spec = freeze(spec) if "spec_sha256" not in spec else spec
    if spec["promotion"].get("allowed") is not False:
        raise SpecError("refusing to execute a spec that allows promotion")
    usable, study = _windows(sessions, spec)
    conn = WH.connect(warehouse)
    try:
        occ_by_hyp = {h["id"]: _occurrences(conn, h, usable, study, spec) for h in spec["hypotheses"]}
    finally:
        conn.close()
    tests = [_evaluate_test(spec, hyp, asset, hz, occ_by_hyp[hyp["id"]], usable, study, closes)
             for hyp in spec["hypotheses"] for asset in spec["outcomes"]["assets"]
             for hz in spec["outcomes"]["horizons"]]
    _apply_holm(tests)
    findings = [_finding_row(spec, row) for row in tests]
    payload = _payload(spec, warehouse, outcomes_sha256, occ_by_hyp, findings)
    if out_dir is not None:
        _persist(payload, spec, warehouse, out_dir, archive=archive)
        from app.research.result_io import write_event_result
        write_event_result(out_dir, payload)
    return payload


def _windows(sessions: list[str], spec: dict[str, Any]) -> tuple[list[str], list[str]]:
    lock = spec["holdout"]["lock_from"]
    start, end = spec["study_period"]["start"], spec["study_period"]["end"]
    usable = [d for d in sessions if d < lock]
    study = [d for d in usable if start <= d <= end]
    if not study:
        raise SpecError("study period has no sessions on the outcome calendar")
    return usable, study


def _occurrences(conn, hyp: dict[str, Any], usable: list[str], study: list[str],
                 spec: dict[str, Any]) -> list[dict[str, Any]]:
    hits = match(conn, hyp["condition"], usable)
    start_av = (spec.get("availability") or {}).get("contemporaneous_from")
    study_set = set(study)
    out = []
    for h in hits:
        if h["session"] not in study_set:
            continue
        if start_av and h["available_at"] < start_av:
            continue
        out.append(h)
    return out


def _evaluate_test(spec, hyp, asset, horizon, occ, usable, study, closes) -> dict[str, Any]:
    bench = spec["outcomes"].get("benchmark")
    excess = bool(spec["outcomes"].get("excess"))
    lock_i = len(usable)
    pos = {d: i for i, d in enumerate(usable)}
    raw = []
    rets: dict[str, float] = {}
    for hit in occ:
        i = pos[hit["session"]]
        if i + horizon >= lock_i:
            continue
        r = _outcome(closes, usable, hit["session"], horizon, asset, bench, excess)
        if r is None:
            continue
        raw.append(hit)
        rets[hit["session"]] = r
    independent = ST.thin_dates([h["session"] for h in raw], usable, horizon)
    occ_set = {h["session"] for h in raw}
    base_dates = [d for d in study if d not in occ_set and pos[d] + horizon < lock_i]
    base_thin = ST.thin_dates(base_dates, usable, horizon)
    base_rets = [r for d in base_thin
                 if (r := _outcome(closes, usable, d, horizon, asset, bench, excess)) is not None]
    event_rets = [rets[d] for d in independent]
    stats = ST.contrast(event_rets, base_rets)
    expected = hyp["expected_excess"][asset]
    contradictions = _contradictions(independent, rets, expected, raw)
    return {
        "hypothesis_id": hyp["id"], "asset": asset, "horizon": horizon, "expected": expected,
        "n_raw": len(raw), "n_independent": len(independent),
        "independent_sessions": independent, "stats": stats,
        "split_half_same_sign": ST.split_half_same_sign(independent, rets, stats["baseline_mean"]),
        "contradictions": contradictions,
        "publication": ST.publication_delays(raw),
    }


def _outcome(closes, calendar, session, horizon, asset, bench, excess) -> float | None:
    r = ST.forward_return(closes[asset], calendar, session, horizon)
    if r is None:
        return None
    if not excess or not bench:
        return r
    b = ST.forward_return(closes[bench], calendar, session, horizon)
    return None if b is None else r - b


def _contradictions(independent, rets, expected, raw) -> list[dict[str, Any]]:
    by_session = {h["session"]: h for h in raw}
    out = []
    for d in independent:
        r = rets[d]
        bad = (expected == "positive" and r < 0) or (expected == "negative" and r > 0)
        if not bad:
            continue
        hit = by_session[d]
        out.append({"session": d, "applies_at": hit["applies_at"], "available_at": hit["available_at"],
                    "outcome": r})
    return out


def _apply_holm(tests: list[dict[str, Any]]) -> None:
    pvals = {f"{t['hypothesis_id']}|{t['asset']}|{t['horizon']}": t["stats"]["p"]
             for t in tests if t["stats"]["p"] is not None}
    adj = EV.holm(pvals)
    for t in tests:
        key = f"{t['hypothesis_id']}|{t['asset']}|{t['horizon']}"
        t["stats"]["p_holm"] = adj.get(key)


def _finding_row(spec, row) -> dict[str, Any]:
    v = ST.verdict(row, spec["validation"], row["expected"])
    return {
        "hypothesis_id": row["hypothesis_id"], "asset": row["asset"], "horizon": row["horizon"],
        "expected": row["expected"], "verdict": v,
        "market_pattern": v == "supported",
        "n_raw": row["n_raw"], "n_independent": row["n_independent"],
        "effect": row["stats"]["effect"], "ci95": row["stats"]["ci95"],
        "event_mean": row["stats"]["event_mean"], "baseline_mean": row["stats"]["baseline_mean"],
        "n_baseline": row["stats"]["n_baseline"],
        "p": row["stats"]["p"], "p_holm": row["stats"]["p_holm"],
        "t": row["stats"]["t"], "t_nw": row["stats"]["t_nw"],
        "split_half_same_sign": row["split_half_same_sign"],
        "contradiction_count": len(row["contradictions"]),
        "contradictions": row["contradictions"],
        "publication": row["publication"],
        "independent_sessions": row["independent_sessions"],
    }


def _payload(spec, warehouse, outcomes_sha256, occ_by_hyp, findings) -> dict[str, Any]:
    payload = {
        "study_id": spec["id"], "family": spec["family"], "spec_sha256": spec["spec_sha256"],
        "executed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "code_commit": _commit(),
        "promotion": spec["promotion"],
        "holdout": spec["holdout"],
        "inputs": {
            "warehouse": str(warehouse),
            "observations_logical_sha256": WH.logical_sha256(warehouse),
            "outcomes_source": spec["outcomes"]["source"],
            "outcomes_sha256": outcomes_sha256,
        },
        "occurrence_counts": {k: len(v) for k, v in occ_by_hyp.items()},
        "findings": findings,
        "verdict_counts": _counts(findings),
    }
    payload["finding_sha256"] = IO.finding_sha256(payload)
    return payload


def _counts(findings: list[dict[str, Any]]) -> dict[str, int]:
    out = {"supported": 0, "not_supported": 0, "insufficient_sample": 0}
    for f in findings:
        out[f["verdict"]] = out.get(f["verdict"], 0) + 1
    return out


def _persist(payload, spec, warehouse, out_dir: Path, *, archive: bool) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if archive:
        IO.archive_snapshot(warehouse, out_dir / "observations.snapshot.db")
        payload["inputs"]["snapshot"] = str(out_dir / "observations.snapshot.db")
    IO.write_json(out_dir / "finding.json", payload)


if __name__ == "__main__":
    from app.research.event_study_cli import main
    raise SystemExit(main())
