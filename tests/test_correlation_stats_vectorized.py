"""The vectorized bootstrap and rolling stability must match the original per-replicate loops."""
import numpy as np
import pandas as pd
import pytest

from app.research import correlation_stats as ST
from app.research import evaluation as EV


def _loop_block_corr(x, y, *, method, block, seed, reps=400):
    n = len(x)
    block = max(2, min(block, n))
    rng = np.random.default_rng(seed)
    nb = int(np.ceil(n / block))
    stats = []
    for _ in range(reps):
        starts = rng.integers(0, max(1, n - block + 1), nb)
        idx = np.concatenate([np.arange(s, min(n, s + block)) for s in starts])[:n]
        stats.append(ST._corr(x[idx], y[idx], method))
    arr = np.asarray(stats, float)
    arr = arr[np.isfinite(arr)]
    if arr.size < 20:
        return float("nan"), float("nan"), float("nan")
    lo, hi = float(np.percentile(arr, 2.5)), float(np.percentile(arr, 97.5))
    se = float(arr.std(ddof=1))
    r = ST._corr(x, y, method)
    return lo, hi, (EV.normal_p(r / se) if se > 0 and np.isfinite(r) else float("nan"))


def _loop_rolling(x, y, *, method, window):
    vals = [ST._corr(x[i - window:i], y[i - window:i], method) for i in range(window, len(x) + 1)]
    arr = np.asarray(vals, float)
    return arr[np.isfinite(arr)]


def _data(n, seed, ties=False, flat=0):
    rng = np.random.default_rng(seed)
    x = rng.standard_normal(n)
    y = 0.3 * x + rng.standard_normal(n)
    if ties:
        x, y = np.round(x), np.round(y * 2) / 2
    if flat:
        x[: flat] = 1.0  # constant stretch: windows inside it have no variance
    return x, y


@pytest.mark.parametrize("method", ["pearson", "spearman"])
@pytest.mark.parametrize("n,block,ties", [(41, 8, False), (97, 8, True), (440, 8, False), (1200, 5, True), (9, 20, False)])
def test_block_corr_matches_loop(method, n, block, ties):
    x, y = _data(n, n, ties)
    new = ST._block_corr(x, y, method=method, block=block, seed=0)
    old = _loop_block_corr(x, y, method=method, block=block, seed=0)
    np.testing.assert_allclose(new, old, rtol=0, atol=1e-12, equal_nan=True)


@pytest.mark.parametrize("method", ["pearson", "spearman"])
@pytest.mark.parametrize("n,window,ties,flat", [(60, 24, False, 0), (300, 24, True, 0), (120, 12, False, 30)])
def test_rolling_matches_loop(method, n, window, ties, flat):
    x, y = _data(n, n + 1, ties, flat)
    left, right = pd.Series(x), pd.Series(y)
    got = ST.rolling_stability(left, right, method=method, window=window, lag=0)
    arr = _loop_rolling(x, y, method=method, window=window)
    assert got["n_windows"] == arr.size
    assert got["median"] == pytest.approx(float(np.median(arr)), abs=1e-12)


def test_exact_zero_window_has_no_sign():
    # Ranks 1..4 against 2,4,1,3 have rank correlation exactly zero; it must not count as agreeing in sign.
    x = np.array([1.0, 2.0, 3.0, 4.0])
    y = np.array([2.0, 4.0, 1.0, 3.0])
    assert ST._corr_rows(x[None, :], y[None, :], "spearman")[0] == 0.0


@pytest.mark.parametrize("kind,unit", [("pct_change", ""), ("diff", ""), ("rate_bp", "percent"), ("rate_bp", ""),
                                       ("rate_pp", ""), ("count_change", ""), ("level", "")])
def test_interval_changes_matches_loop(kind, unit):
    from app.research import series_change as SC
    rng = np.random.default_rng(3)
    sessions = [f"2020-01-{d:02d}" for d in range(1, 29)]
    vals = np.round(rng.standard_normal(28) * 3, 1)
    vals[[4, 5, 11]] = np.nan          # missing levels break the chain
    vals[[7, 15]] = 0.0                # zero base: pct_change is undefined
    vals[20] = np.inf
    states = pd.DataFrame({"value": vals}, index=sessions)
    anchors = [s for i, s in enumerate(sessions) if i % 3 != 1] + ["2020-02-01"]   # one anchor outside the index
    got = SC.interval_changes(states, anchors, kind, unit=unit)
    want = SC._interval_changes_loop(states["value"], anchors, kind, unit=unit)
    assert list(got.index) == list(want.index)
    np.testing.assert_array_equal(got.to_numpy(), want.to_numpy())
