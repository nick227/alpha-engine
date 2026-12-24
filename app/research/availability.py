"""How much of a dataset's history is truly point-in-time: two separate facts per dataset.

availability_basis (when each value became knowable):
  verified   the source records it: ALFRED vintage day, SEC filing date, session close, fetch time,
             an owner-declared available_at column
  estimated  derived from the source's usual release schedule (publication_lag rules)
  unknown    not recorded; descriptive use only

value_basis (which value is stored for a past period):
  vintaged       each published vintage is kept (ALFRED, SEC filings)
  as_published   values are not revised after publication (prices, pageviews, uploads)
  latest_revised only today's revised value exists; earlier published values are lost

A Compare is `pit_validated` only when both inputs are verified and none is latest_revised. Otherwise it is
`pit_estimated` (still exploratory or confirmatory, never a Market Pattern) or `descriptive_only`.
Adapters may set `availability_basis` / `value_basis` in provenance; defaults follow `knowable`.
"""
from __future__ import annotations

from typing import Any

from app.research.owner_store import parse_provenance

VERIFIED = frozenset({"realtime_start", "sec_filed", "session_close", "next_session", "available_at"})
UNKNOWN = frozenset({"unknown_availability", "descriptive_only", ""})
VINTAGED = frozenset({"realtime_start", "sec_filed"})

LIMITATION = {
    "estimated": "{name}: release dates are estimated from the source's usual schedule, not recorded.",
    "unknown": "{name}: release dates are unknown, so results are descriptive only.",
    "latest_revised": "{name}: past values are today's revised figures, not what was first published.",
}


def availability_basis(rec: dict[str, Any]) -> str:
    declared = parse_provenance(rec).get("availability_basis")
    if declared in {"verified", "estimated", "unknown"}:
        return declared
    knowable = (rec.get("knowable") or "").strip()
    if knowable in VERIFIED or knowable.startswith("available_at = fetch"):
        return "verified"
    if knowable in UNKNOWN:
        return "unknown"
    return "estimated"


def value_basis(rec: dict[str, Any]) -> str:
    declared = parse_provenance(rec).get("value_basis")
    if declared in {"vintaged", "as_published", "latest_revised"}:
        return declared
    knowable = (rec.get("knowable") or "").strip()
    if knowable in VINTAGED:
        return "vintaged"
    if knowable == "publication_lag":
        return "latest_revised"
    return "as_published"


def basis(rec: dict[str, Any]) -> dict[str, str]:
    return {"availability_basis": availability_basis(rec), "value_basis": value_basis(rec)}


def limitations(rec: dict[str, Any], name: str) -> list[str]:
    b = basis(rec)
    out = []
    if b["availability_basis"] in LIMITATION:
        out.append(LIMITATION[b["availability_basis"]].format(name=name))
    if b["value_basis"] == "latest_revised":
        out.append(LIMITATION["latest_revised"].format(name=name))
    return out


def pit_status(*recs: dict[str, Any]) -> str:
    bases = [basis(r) for r in recs]
    if any(b["availability_basis"] == "unknown" for b in bases):
        return "descriptive_only"
    if all(b["availability_basis"] == "verified" and b["value_basis"] != "latest_revised" for b in bases):
        return "pit_validated"
    return "pit_estimated"
