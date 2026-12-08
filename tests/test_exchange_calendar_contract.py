"""Exchange calendar contract is immutable and matches Trading Platform's rule-based calendar (P7).

Trading Platform pins the same digest (server/test/unit/exchangeCalendarParity.test.js). Changing the calendar
means a new version file and a matching change on both sides, never a silent edit of xnys_2020_2028_v1.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

CONTRACT = Path(__file__).resolve().parents[1] / "app/market_data/contracts/xnys_2020_2028_v1.json"
# Same constant as trading-platform server/test/unit/exchangeCalendarParity.test.js.
XNYS_2020_2028_V1_SHA256 = "943b44e9069d14c74942456840e58fd03ee6036b8bb55b7540e08497d9f63d05"


def test_calendar_contract_matches_the_pinned_digest():
    doc = json.loads(CONTRACT.read_text(encoding="utf-8"))
    assert doc["version"] == "xnys_2020_2028_v1"
    lines = [",".join(r) for r in doc["sessions"]]
    assert len(lines) == 2261
    assert "2026-11-27,2026-11-27T14:30:00.000Z,2026-11-27T18:00:00.000Z" in lines  # early close
    assert hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest() == XNYS_2020_2028_V1_SHA256
