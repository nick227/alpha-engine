"""Where intraday research lives. Bulk data stays on the research machine; specs and results are committed."""
from __future__ import annotations

import os
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
SPECS = REPO / "research" / "studies" / "intraday"
RESULTS = REPO / "app" / "research" / "findings_data" / "intraday"

# Intraday studies follow the lab's holdout governance: sessions from this date on are locked for new experiments.
HOLDOUT_FROM = "2026-05-28"


def root() -> Path:
    return Path(os.environ.get("ALPHA_INTRADAY_RESEARCH_DIR", "~/alpha-research/warehouse/intraday")).expanduser()


def bars_db() -> Path:
    return root() / "bars.db"


def snapshots() -> Path:
    return root() / "snapshots"


def ledger_db() -> Path:
    return root() / "ledger.db"


def run_rows() -> Path:
    return root() / "runs"
