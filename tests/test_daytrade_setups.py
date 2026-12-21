from datetime import datetime, timedelta, timezone

from app.daytrade import setups as S

OPEN = datetime(2026, 12, 18, 14, 30, tzinfo=timezone.utc)  # 9:30 ET
CLOCK = S.SessionClock("2026-12-18", OPEN, OPEN + timedelta(hours=6, minutes=30))
PRIOR = S.Prior(high=101.0, low=98.0, close=100.0, typical_range=4.0, typical_sessions=20)


def bars(*rows, start=OPEN):
    """rows: (open, high, low, close[, volume]) one per minute from start."""
    out = []
    for i, r in enumerate(rows):
        o, h, l, c, *v = r
        out.append({"ts": (start + timedelta(minutes=i)).isoformat(), "open": o, "high": h, "low": l, "close": c,
                    "volume": v[0] if v else 1000})
    return out


def flat(n, price, start):
    return bars(*[(price, price + 0.05, price - 0.05, price)] * n, start=start)


def orb_day(after):
    opening = bars((100, 100.5, 99.8, 100.2), (100.2, 100.6, 100.0, 100.4), (100.4, 100.5, 100.1, 100.3),
                   (100.3, 100.4, 100.0, 100.1), (100.1, 100.3, 99.9, 100.0))
    return opening + bars(*after, start=OPEN + timedelta(minutes=5))


def test_orb_levels_and_goal():
    o = S.replay("orb", orb_day([(100.0, 100.2, 99.95, 100.1), (100.1, 100.7, 100.1, 100.65), (100.65, 102.3, 100.6, 102.2)]), None, CLOCK)
    assert (o.entry, o.stop, o.goal) == (100.61, 99.79, 102.25)
    assert o.result == "goal" and o.exit == 102.25
    assert o.r == round((102.25 - 100.61 - 0.02) / 0.82, 4)


def test_trigger_bar_checks_stop_only_and_both_touch_is_stopped():
    o = S.replay("orb", orb_day([(100.0, 100.7, 99.7, 99.9)]), None, CLOCK)
    assert o.result == "stopped" and o.exit == 99.79
    o = S.replay("orb", orb_day([(100.0, 100.7, 100.0, 100.6), (100.6, 102.5, 99.5, 100.0)]), None, CLOCK)
    assert o.result == "stopped"


def test_gap_through_fills_at_open_and_keeps_risk():
    o = S.replay("orb", orb_day([(100.2, 100.4, 100.1, 100.3), (101.0, 101.2, 100.9, 101.1)]), None, CLOCK)
    assert o.entry == 100.61 and o.goal == 102.25 and o.levels["fill"] == 101.0
    assert o.result == "closed_out" and o.r == round((o.exit - 101.0 - 0.02) / 0.82, 4)


def test_window_closes_without_trigger_and_close_out():
    o = S.replay("orb", orb_day([(100.0, 100.3, 99.9, 100.1)] * 60), None, CLOCK)
    assert o.result == "not_triggered"
    day = orb_day([(100.0, 100.7, 100.0, 100.65)] + [(100.65, 100.8, 100.5, 100.7)] * 400)
    o = S.replay("orb", day, None, CLOCK)
    assert o.result == "closed_out" and o.exited_at == CLOCK.close_out


def test_pd_reclaim_needs_a_dip_below_first():
    pre = flat(30, 102.0, OPEN)  # above yesterday's high all morning
    in_window = flat(10, 102.0, OPEN + timedelta(minutes=30))
    o = S.replay("pd_reclaim", pre + in_window, PRIOR, CLOCK)
    assert o.result == "not_triggered" and (o.entry, o.stop, o.goal) == (101.01, 100.01, 103.01)
    dip = bars((100.5, 100.6, 100.4, 100.5), (100.5, 101.2, 100.5, 101.1), start=OPEN + timedelta(minutes=30))
    o = S.replay("pd_reclaim", flat(30, 100.5, OPEN) + dip, PRIOR, CLOCK)
    assert o.result != "not_triggered" and o.triggered_at == OPEN + timedelta(minutes=31)


def test_vwap_reclaim_decides_at_candle_close():
    morning = bars(*[(100, 100.1, 99.9, 100.0)] * 30) + bars(*[(99.0, 99.1, 98.9, 99.0)] * 2, start=OPEN + timedelta(minutes=30))
    cross = bars((99.5, 100.5, 99.5, 100.4), start=OPEN + timedelta(minutes=32))
    o = S.replay("vwap_reclaim", morning + cross + flat(5, 100.4, OPEN + timedelta(minutes=33)), PRIOR, CLOCK)
    assert o.entry == 100.4 and o.stop == 99.4 and o.triggered_at == OPEN + timedelta(minutes=33)


def test_no_history_is_invalid_not_a_guess():
    assert S.replay("pd_reclaim", flat(60, 100, OPEN), None, CLOCK).result == "invalid"
    assert S.prior_from_history([{"high": 2, "low": 1, "close": 1.5}] * 5).typical_range is None


def test_static_rules_name_unknown_levels():
    assert S.static_rules("orb", PRIOR)["entry"] == {"rule": "opening_range_high", "minutes": 5, "plus": 0.01}
    pd = S.static_rules("pd_reclaim", PRIOR)
    assert (pd["entry"]["price"], pd["stop"]["price"], pd["goal"]["price"]) == (101.01, 100.01, 103.01)
