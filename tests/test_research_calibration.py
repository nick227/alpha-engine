from __future__ import annotations

import numpy as np
import pytest

from app.research import lab as L
from app.research.calibration import CALIBRATIONS, _quintile, calibrate

N_SESS, PER, H, ALPHA = 260, 60, 5, 0.2


def _panel(shift_from: int | None = None, factor: float = 1.6, seed: int = 0):
    rng = np.random.default_rng(seed)
    di = np.repeat(np.arange(N_SESS), PER)
    scale = rng.uniform(0.02, 0.08, size=di.size)
    z = rng.standard_t(5, size=di.size)
    if shift_from is not None:                                   # realised moves get bigger than the scale says
        z[di >= shift_from] *= factor
    ret = z * scale
    tr = np.flatnonzero(di < 150)
    te = np.flatnonzero((di >= 150 + H) & (di < N_SESS))         # the purge gap sits between train and test
    return ret, scale, di, tr, te


@pytest.mark.parametrize("method", CALIBRATIONS)
def test_no_method_uses_an_outcome_before_it_is_known(method: str) -> None:
    ret, scale, di, tr, te = _panel(shift_from=170)
    params = {"calibration": method, "window": 20, "gamma": 0.05, "halflife": 5}
    base = calibrate(ret, scale, di, tr, te, H, ALPHA, params)
    for i in (150 + H, 180, 230):
        future = ret.copy()
        late = di > i - H                                            # outcomes not yet known at session i
        future[late] = future[late] * 7.0 + 0.3
        res = calibrate(future, scale, di, tr, te, H, ALPHA, params)
        at = di[te] == i
        assert np.allclose(res["lo"][at], base["lo"][at]) and np.allclose(res["hi"][at], base["hi"][at]), method


def test_static_calibration_reproduces_the_v2_procedure() -> None:
    ret, scale, di, tr, te = _panel()
    a = calibrate(ret, scale, di, tr, te, H, ALPHA, {"calibration": "static"})
    b = L._calibrated_interval(ret, scale, tr, te)
    assert np.allclose(a["lo"], b["lo"]) and np.allclose(a["hi"], b["hi"])


def _coverage(ret, res, te, di, since):
    keep = di[te] >= since
    r = ret[te][keep]
    return float(np.mean((r >= res["lo"][keep]) & (r <= res["hi"][keep])))


def test_adaptive_methods_recover_coverage_after_volatility_rises() -> None:
    ret, scale, di, tr, te = _panel(shift_from=150)
    static = calibrate(ret, scale, di, tr, te, H, ALPHA, {"calibration": "static"})
    aci = calibrate(ret, scale, di, tr, te, H, ALPHA, {"calibration": "aci", "gamma": 0.05})
    rolling = calibrate(ret, scale, di, tr, te, H, ALPHA, {"calibration": "rolling", "window": 20})
    running = calibrate(ret, scale, di, tr, te, H, ALPHA, {"calibration": "running", "halflife": 5})
    late = 200                                                        # after the adaptive methods have caught up
    assert _coverage(ret, static, te, di, late) < 0.70
    for res in (aci, rolling, running):
        assert abs(_coverage(ret, res, te, di, late) - 0.8) < 0.04


def test_by_vol_calibrates_each_volatility_quintile() -> None:
    rng = np.random.default_rng(1)
    di = np.repeat(np.arange(200), 50)
    scale = rng.uniform(0.02, 0.08, size=di.size)
    calm = _quintile(scale, di) == 0                             # the calmest fifth of each session
    ret = rng.standard_normal(di.size) * scale * np.where(calm, 1.5, 1.0)   # calm stocks under-scaled
    tr, te = np.flatnonzero(di < 120), np.flatnonzero(di >= 125)
    res = calibrate(ret, scale, di, tr, te, H, ALPHA, {"calibration": "by_vol"})
    static = calibrate(ret, scale, di, tr, te, H, ALPHA, {"calibration": "static"})
    c = calm[te]
    cov = lambda x: float(np.mean((ret[te][c] >= x["lo"][c]) & (ret[te][c] <= x["hi"][c])))
    assert cov(static) < 0.72 and abs(cov(res) - 0.8) < 0.03


def test_calibration_is_rejected_for_non_range_targets() -> None:
    with pytest.raises(L.LabError):
        L.Scenario.from_dict({"id": "x", "hypothesis": "h", "family": "f", "inputs": ["r5"], "target": "rank_5s",
                              "method": "ridge", "baseline": "zero", "horizon": 5,
                              "params": {"calibration": "aci"}})
