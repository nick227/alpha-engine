"""Sequential calibration of 80% price-range intervals: given a per-stock scale, choose the interval's
standardized-move quantiles date by date, using only outcomes already known on that date.

The label of a forecast made at the close of session j matures at the close of session j + h, so a forecast at
session i may use outcomes of sessions j <= i - h. Every method below runs over a "stream" of sessions:
from the first session after the training rows up to the last test session (the purge gap included, since
those forecasts would also have been made and their outcomes become known). Only test rows are scored.

Methods (``params.calibration``):
  static     training rows' pooled 10%/90% quantiles, fixed for the block (the price_range/v2 procedure)
  rolling    quantiles of the matured outcomes of the last ``window`` sessions (params.window, default 63)
  running    static quantiles x a multiplier: an EWMA (params.halflife sessions, default 10) of, per matured
             session, the multiplier that would have given that session exactly 80% coverage
  aci        adaptive conformal inference (Gibbs & Candes 2021): the miscoverage level a_t moves by
             gamma x (alpha - err) after each matured session (err = that session's miss rate), and the
             interval uses the training scores' a_t/2 and 1 - a_t/2 quantiles (params.gamma, default 0.005)
  by_vol     static quantiles per volatility quintile (quintile of the scale within each session)
"""
from __future__ import annotations

from typing import Any

import numpy as np

CALIBRATIONS = ("static", "rolling", "running", "aci", "by_vol")
GROUPS = 5


def _quintile(scale: np.ndarray, di: np.ndarray) -> np.ndarray:
    """Quintile 0..4 of each row's scale among the rows of its session (same-day information only)."""
    out = np.full(len(scale), -1, dtype=int)
    order = np.lexsort((scale, di))
    sd = di[order]
    starts = np.flatnonzero(np.r_[True, sd[1:] != sd[:-1]])
    ends = np.r_[starts[1:], len(sd)]
    for s, e in zip(starts, ends):
        rows = order[s:e]
        ok = rows[np.isfinite(scale[rows])]
        if ok.size:
            out[ok] = np.minimum((np.arange(ok.size) * GROUPS) // ok.size, GROUPS - 1)
    return out


def _needed_multiplier(z: np.ndarray, q_lo: float, q_hi: float, alpha: float) -> float:
    """Smallest m such that the interval [m*q_lo, m*q_hi] covers 1 - alpha of z."""
    need = np.where(z >= 0, z / q_hi, z / q_lo)                  # q_lo < 0 < q_hi
    return float(np.quantile(need, 1 - alpha))


def calibrate(ret: np.ndarray, scale: np.ndarray, di: np.ndarray, tr: np.ndarray, te: np.ndarray, h: int,
              alpha: float, params: dict[str, Any]) -> dict[str, np.ndarray]:
    """lo/hi (in return units) for the test rows `te`. `di` is each row's session index; `tr` the training rows,
    whose outcomes are all known before the stream starts (the folds purge one horizon)."""
    method = str(params.get("calibration", "static"))
    if method not in CALIBRATIONS:
        raise ValueError(f"unknown calibration {method!r} ({CALIBRATIONS})")
    z = ret / scale
    ztr = z[tr][np.isfinite(z[tr])]
    if ztr.size < 100:
        raise ValueError("too few training outcomes to calibrate an interval")
    q_lo, q_hi = np.quantile(ztr, [alpha / 2, 1 - alpha / 2])
    lo = np.full(len(ret), np.nan)
    hi = np.full(len(ret), np.nan)

    if method == "static":
        lo[te], hi[te] = q_lo * scale[te], q_hi * scale[te]
        return {"lo": lo[te], "hi": hi[te]}
    if method == "by_vol":
        g = _quintile(scale, di)
        for k in range(GROUPS):
            zk = z[tr][(g[tr] == k) & np.isfinite(z[tr])]
            a, b = np.quantile(zk, [alpha / 2, 1 - alpha / 2]) if zk.size >= 100 else (q_lo, q_hi)
            rows = te[g[te] == k]
            lo[rows], hi[rows] = a * scale[rows], b * scale[rows]
        rest = te[g[te] < 0]
        lo[rest], hi[rest] = q_lo * scale[rest], q_hi * scale[rest]
        return {"lo": lo[te], "hi": hi[te]}

    first, last = int(di[tr].max()) + 1, int(di[te].max())
    rows_by = {}
    order = np.argsort(di, kind="stable")
    sd = di[order]
    for s in range(first - h - int(params.get("window", 63)) - 1, last + 1):
        a, b = np.searchsorted(sd, [s, s + 1])
        rows_by[s] = order[a:b]
    known_z = {s: z[r][np.isfinite(z[r])] for s, r in rows_by.items()}

    window = int(params.get("window", 63))
    halflife = float(params.get("halflife", 10))
    gamma = float(params.get("gamma", 0.005))
    a_t, mult = alpha, 1.0                                          # running starts at the static interval
    decay = 0.5 ** (1.0 / halflife)
    for i in range(first, last + 1):
        j = i - h                                                    # the session whose outcomes matured today
        if method == "rolling":
            zs = [known_z[s] for s in range(j - window + 1, j + 1) if s in known_z and known_z[s].size]
            pool = np.concatenate(zs) if zs else np.empty(0)
            if pool.size >= 100:
                a, b = np.quantile(pool, [alpha / 2, 1 - alpha / 2])
            else:
                a, b = q_lo, q_hi
        elif method == "running":
            if j >= first and known_z.get(j, np.empty(0)).size:      # a stream session matured
                mult = decay * mult + (1 - decay) * _needed_multiplier(known_z[j], q_lo, q_hi, alpha)
            a, b = mult * q_lo, mult * q_hi
        else:                                                         # aci
            r = rows_by.get(j, np.empty(0, dtype=int))
            r = r[np.isfinite(ret[r]) & np.isfinite(lo[r])] if j >= first else r[:0]
            if r.size:
                err = float(np.mean((ret[r] < lo[r]) | (ret[r] > hi[r])))
                a_t = a_t + gamma * (alpha - err)
            lev = float(np.clip(a_t, 1e-3, 1.0))
            a, b = np.quantile(ztr, [lev / 2, 1 - lev / 2])
        r = rows_by.get(i, np.empty(0, dtype=int))
        lo[r], hi[r] = a * scale[r], b * scale[r]
    return {"lo": lo[te], "hi": hi[te]}
