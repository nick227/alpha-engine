"""app.research.evaluation: noise does not pass, a planted signal does, corrections and intervals behave."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from app.research import evaluation as E


def _panel(signal: float, *, dates: int = 300, names: int = 200, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = []
    for d in range(dates):
        s = rng.normal(size=names)
        ret = signal * s + rng.normal(size=names)
        rows.append(pd.DataFrame({"d": d, "ticker": np.arange(names), "score": s, "ret": ret, "pred": signal * s}))
    return pd.concat(rows, ignore_index=True)


def test_noise_is_not_significant_and_hit_rate_is_half() -> None:
    ev = E.evaluate(_panel(0.0), "noise", 5)
    assert abs(ev.ic["mean"]) < 0.02 and abs(ev.ic["t_nw"]) < 2.5
    assert abs(ev.hit_vs_median["hit"] - 0.5) < 0.02
    assert ev.ic["n_nonoverlapping"] == 60  # 300 dates thinned to every 5th


def test_planted_signal_is_found_with_positive_spread_and_r2() -> None:
    ev = E.evaluate(_panel(0.15), "signal", 5)
    assert ev.ic["mean"] > 0.1 and ev.ic["t_nw"] > 5 and ev.p_value < 1e-6
    assert ev.spread["ci95_block"][0] > 0 and ev.hit_vs_median["hit"] > 0.53
    assert ev.oos_r2 is not None and ev.oos_r2 > 0


def test_newey_west_is_wider_than_naive_for_autocorrelated_series() -> None:
    rng = np.random.default_rng(1)
    x = np.convolve(rng.normal(size=600), np.ones(10) / 10, mode="valid") + 0.02
    _, t_nw, _ = E.newey_west_t(x, lags=20)
    t_naive = x.mean() / (x.std(ddof=1) / np.sqrt(len(x)))
    assert abs(t_nw) < abs(t_naive)


def test_multiple_testing_adjustments() -> None:
    p = {"a": 0.01, "b": 0.02, "c": 0.04, "d": 0.5}
    h = E.holm(p)
    assert h["a"] == pytest.approx(0.04) and h["b"] == pytest.approx(0.06) and h["c"] == pytest.approx(0.08)
    bh = E.benjamini_hochberg(p)
    assert bh["a"] == pytest.approx(0.04) and bh["c"] == pytest.approx(0.16 / 3) and bh["d"] == pytest.approx(0.5)


def test_block_bootstrap_contains_the_mean() -> None:
    x = np.random.default_rng(2).normal(0.1, 1, 400)
    lo, hi = E.block_bootstrap_ci(x, block=5)
    assert lo < x.mean() < hi and hi - lo < 0.3
