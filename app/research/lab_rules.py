"""Lab rules: the rolling holdout and the two lanes.

Rolling holdout (stock-lane datasets). Everything from LOCK_FROM onward is locked in periods: the initial block
2026-05-28..2026-11-30 (spent once, by the pre-declared band-calibration test), then one period per calendar month.
A period can be used by at most ONE confirmatory test (`lab run --holdout --period YYYY-MM`). Only a completed month
(the dataset has a session after it) can be used, and the access is recorded in the ledger. Walk-forward screening
uses every date before the earliest unspent period; spent periods join that pool. Datasets whose manifest sets
`holdout_months` (the long-history sandbox) keep their fixed holdout: the sandbox is the free screening ground.

Lanes. A dataset declares its lane in its manifest: `stock` (the survivorship-free stock panel, the default) or `macro`
(index ETFs, FX, commodities, rates: the sandbox). A scenario declares `lane: stock | macro | any` (default stock; not
part of the scenario hash). A scenario runs only on a dataset of its lane (or any). Stock-lane scenarios may not use
market-wide inputs (mac_*, mkt_*, xa_*): cross-asset and market-state ideas are tested in the macro lane, where they
have repeatedly worked, and not on single stocks, where they repeatedly haven't.
"""
from __future__ import annotations

import sqlite3
from datetime import date, datetime, timezone

import pandas as pd

LOCK_FROM = "2026-05-28"
INITIAL = ("2026-05-28..2026-11-30", "2026-05-28", "2026-11-30")
LANES = ("stock", "macro", "any")
MARKET_PREFIXES = ("mac_", "mkt_", "xa_")
NEVER = "9999-12-31"

DDL = """
CREATE TABLE IF NOT EXISTS holdout_periods (
    period TEXT PRIMARY KEY, first_day TEXT NOT NULL, last_day TEXT NOT NULL,
    run_id TEXT NOT NULL, scenario_id TEXT NOT NULL, spent_at TEXT NOT NULL);
"""


class RuleError(ValueError):
    pass


def periods(dates: list[str]) -> list[tuple[str, str, str]]:
    """(name, first_day, last_day) for every locked period that has at least one session in `dates`."""
    out = []
    if any(INITIAL[1] <= d <= INITIAL[2] for d in dates):
        out.append(INITIAL)
    months = sorted({d[:7] for d in dates if d > INITIAL[2]})
    for m in months:
        first = f"{m}-01"
        last = (pd.Timestamp(first) + pd.offsets.MonthEnd(0)).date().isoformat()
        out.append((m, first, last))
    return out


def ensure(conn: sqlite3.Connection) -> None:
    conn.executescript(DDL)
    if conn.execute("SELECT 1 FROM holdout_periods WHERE period = ?", (INITIAL[0],)).fetchone():
        return
    row = conn.execute("SELECT run_id, created_at FROM runs WHERE scenario_id = 'state_cluster_range5' "
                       "AND stage = 'holdout' ORDER BY created_at LIMIT 1").fetchone()
    if row:                                      # the initial block was spent by the band-calibration test
        conn.execute("INSERT INTO holdout_periods VALUES (?,?,?,?,?,?)", (*INITIAL, row[0], "state_cluster_range5",
                                                                           row[1]))
        conn.commit()


def spent(conn: sqlite3.Connection | None) -> set[str]:
    if conn is None:
        return set()
    ensure(conn)
    return {r[0] for r in conn.execute("SELECT period FROM holdout_periods")}


def boundary(dates: list[str], spent_names: set[str]) -> str:
    """First day of the earliest unspent locked period present in the data (walk-forward stops before it)."""
    for name, first, _ in periods(dates):
        if name not in spent_names:
            return max(first, LOCK_FROM)
    return NEVER


def confirmatory_period(dates: list[str], name: str, spent_names: set[str]) -> tuple[str, str]:
    found = {p[0]: p for p in periods(dates)}
    if name not in found:
        raise RuleError(f"no locked period {name!r} in this dataset ({sorted(found)})")
    if name in spent_names:
        raise RuleError(f"locked period {name} was already used by a confirmatory test (one test per period)")
    _, first, last = found[name]
    if not any(d > last for d in dates):
        raise RuleError(f"period {name} is not complete in this dataset; it can be used once a later session exists")
    earlier = [p[0] for p in periods(dates) if p[2] < first and p[0] not in spent_names]
    if earlier:
        raise RuleError(f"use the earliest unspent period first ({earlier[0]}); later ones depend on it for training")
    return first, last


def spend(conn: sqlite3.Connection, name: str, first: str, last: str, run_id: str, scenario_id: str) -> None:
    ensure(conn)
    conn.execute("INSERT INTO holdout_periods VALUES (?,?,?,?,?,?)",
                 (name, first, last, run_id, scenario_id, datetime.now(timezone.utc).isoformat(timespec="seconds")))
    conn.commit()


def check_lane(scenario_lane: str, scenario_id: str, data_lane: str, columns: set[str]) -> None:
    if scenario_lane not in LANES:
        raise RuleError(f"{scenario_id}: lane must be one of {LANES}")
    if scenario_lane != "any" and scenario_lane != data_lane:
        raise RuleError(f"{scenario_id} is a {scenario_lane}-lane scenario; this dataset is the {data_lane} lane")
    if data_lane == "stock" and scenario_lane != "any":
        market = sorted(c for c in columns if c.startswith(MARKET_PREFIXES))
        if market:
            raise RuleError(f"{scenario_id}: market-wide inputs {market} belong to the macro lane, not single stocks")
