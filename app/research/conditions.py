"""Domain-independent condition language for hypotheses.

A Condition is a frozen spec. The matcher reads warehouse records; it never fetches.
Future kinds already parse: compound (`all`/`any`), temporal (`sequence`/`within`),
geographic (`geo`), and heterogeneous children mixing Observation and Event datasets.

Kinds
  observation  series transform vs threshold (level | change | zscore)
  event        discrete event_type on a dataset
  all / any    compound children
  sequence     first then second within N sessions
  within       child true inside a lookback window
  geo          child restricted to a geography code
"""
from __future__ import annotations

from typing import Any

KINDS = frozenset({"observation", "event", "all", "any", "sequence", "within", "geo"})
TRANSFORMS = frozenset({"level", "change", "zscore"})
COMPARATORS = frozenset({"gte", "lte", "abs_gte", "gt", "lt"})
THRESHOLD_KINDS = frozenset({"absolute", "sigma"})


class ConditionError(ValueError):
    pass


class UnsupportedCondition(ConditionError):
    """The kind parses, but matching is not implemented. Callers must not treat this as a successful evaluation."""


IMPLEMENTED_KINDS = frozenset({"observation", "event", "all", "any", "sequence", "geo"})
UNSUPPORTED_KINDS = frozenset({"within"})


def parse(spec: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(spec, dict) or "kind" not in spec:
        raise ConditionError("condition needs a kind")
    kind = spec["kind"]
    if kind not in KINDS:
        raise ConditionError(f"unknown condition kind {kind!r}")
    out = dict(spec)
    if kind == "observation":
        _need(out, "series")
        out.setdefault("entity", "")
        out.setdefault("transform", "level")
        out.setdefault("lookback", 1)
        out.setdefault("comparator", "gte")
        out.setdefault("threshold_kind", "absolute")
        out.setdefault("vol_lookback", 63)
        out.setdefault("strict", True)
        if out["transform"] not in TRANSFORMS:
            raise ConditionError(f"unknown transform {out['transform']!r}")
        if out["comparator"] not in COMPARATORS:
            raise ConditionError(f"unknown comparator {out['comparator']!r}")
        if out["threshold_kind"] not in THRESHOLD_KINDS:
            raise ConditionError(f"unknown threshold_kind {out['threshold_kind']!r}")
        if out["threshold_kind"] == "absolute":
            _need(out, "threshold")
        else:
            out.setdefault("threshold", 2.0)
            if out["transform"] == "level":
                raise ConditionError("sigma thresholds need transform change or zscore")
        if int(out["lookback"]) < 1:
            raise ConditionError("lookback must be >= 1")
    elif kind == "event":
        _need(out, "dataset_id")
        _need(out, "event_type")
        out.setdefault("entity", "")
        out.setdefault("geography", "")
    elif kind in {"all", "any"}:
        children = out.get("children")
        if not isinstance(children, list) or len(children) < 2:
            raise ConditionError(f"{kind} needs at least two children")
        out["children"] = [parse(c) for c in children]
    elif kind == "sequence":
        out["first"] = parse(_need(out, "first"))
        out["then"] = parse(_need(out, "then"))
        if int(out.get("within_sessions", 0)) < 1:
            raise ConditionError("sequence needs within_sessions >= 1")
    elif kind == "within":
        out["child"] = parse(_need(out, "child"))
        if int(out.get("lookback_sessions", 0)) < 1:
            raise ConditionError("within needs lookback_sessions >= 1")
    elif kind == "geo":
        _need(out, "geography")
        out["child"] = parse(_need(out, "child"))
    return out


def _need(spec: dict[str, Any], key: str) -> Any:
    if key not in spec or spec[key] in (None, ""):
        raise ConditionError(f"condition missing {key}")
    return spec[key]
