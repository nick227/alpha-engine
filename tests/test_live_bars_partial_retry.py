"""Partial live-bars refreshes must remain eligible to retry the same UTC day."""

from datetime import datetime, timezone
from pathlib import Path

from app.jobs import live_bars


def test_partial_refresh_is_still_due_same_utc_day(tmp_path: Path) -> None:
    db = tmp_path / "alpha.db"
    db.write_text("")
    finished = "2026-12-07T22:15:00+00:00"
    live_bars._write_status(
        str(db),
        {
            "state": "partial",
            "missing": ["ZZZ"],
            "finished_at": finished,
            "market_date": "2026-12-05",
        },
    )
    now = datetime(2026, 12, 7, 23, 0, tzinfo=timezone.utc)
    assert live_bars.LiveBarsScheduler(str(db))._due(now) is True


def test_succeeded_refresh_is_not_due_same_utc_day(tmp_path: Path) -> None:
    db = tmp_path / "alpha.db"
    db.write_text("")
    live_bars._write_status(
        str(db),
        {
            "state": "succeeded",
            "missing": [],
            "finished_at": "2026-12-07T22:15:00+00:00",
            "market_date": "2026-12-05",
        },
    )
    now = datetime(2026, 12, 7, 23, 0, tzinfo=timezone.utc)
    assert live_bars.LiveBarsScheduler(str(db))._due(now) is False
