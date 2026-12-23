"""Event-study statistics: thinning, baseline contrast, split-half, verdict. Domain-independent."""
from __future__ import annotations

from typing import Any

import numpy as np

from app.research import evaluation as EV


def thin_dates(dates: list[str], calendar: list[str], horizon: int) -> list[str]:
    kept: list[str] = []
    last = -10**9
    pos = {d: i for i, d in enumerate(calendar)}
    for d in dates:
        i = pos[d]
        if i - last >= horizon:
            kept.append(d)
            last = i
    return kept


def forward_return(closes: dict[str, float], calendar: list[str], session: str, horizon: int) -> float | None:
    pos = {d: i for i, d in enumerate(calendar)}
    i = pos.get(session)
    if i is None or i + horizon >= len(calendar):
        return None
    a, b = closes.get(calendar[i]), closes.get(calendar[i + horizon])
    if a is None or b is None or a == 0 or not np.isfinite(a) or not np.isfinite(b):
        return None
    return float(b / a - 1.0)


def contrast(event_rets: list[float], baseline_rets: list[float]) -> dict[str, Any]:
    ev = np.asarray(event_rets, float)
    base = np.asarray(baseline_rets, float)
    ev, base = ev[np.isfinite(ev)], base[np.isfinite(base)]
    n, nb = int(len(ev)), int(len(base))
    empty = {"n": n, "n_baseline": nb, "effect": None, "t": None, "t_nw": None, "p": None,
             "ci95": [None, None], "event_mean": float(ev.mean()) if n else None,
             "baseline_mean": float(base.mean()) if nb else None}
    if n < 5 or nb < 5:
        return empty
    effect = float(ev.mean() - base.mean())
    se = float(np.sqrt(ev.var(ddof=1) / n + base.var(ddof=1) / nb))
    t = float(effect / se) if se > 0 else float("nan")
    centered = ev - base.mean()
    _, t_nw, _ = EV.newey_west_t(centered)
    lo, hi = _two_sample_ci(ev, base)
    return {
        "n": n, "n_baseline": nb, "effect": effect, "t": t, "t_nw": float(t_nw),
        "p": EV.normal_p(t),
        "ci95": [lo, hi],
        "event_mean": float(ev.mean()), "baseline_mean": float(base.mean()),
    }


def _two_sample_ci(ev: np.ndarray, base: np.ndarray, *, reps: int = 2000, seed: int = 0) -> tuple[float, float]:
    rng = np.random.default_rng(seed)
    diffs = np.empty(reps)
    for i in range(reps):
        diffs[i] = rng.choice(ev, size=len(ev), replace=True).mean() - rng.choice(base, size=len(base), replace=True).mean()
    return float(np.percentile(diffs, 2.5)), float(np.percentile(diffs, 97.5))


def split_half_same_sign(dates: list[str], rets: dict[str, float], baseline_mean: float) -> bool | None:
    if len(dates) < 6 or baseline_mean is None:
        return None
    mid = len(dates) // 2
    signs = []
    for half in (dates[:mid], dates[mid:]):
        vals = [rets[d] for d in half if d in rets]
        if len(vals) < 3:
            return None
        signs.append(np.sign(float(np.mean(vals)) - baseline_mean))
    return bool(signs[0] != 0 and signs[0] == signs[1])


def publication_delays(occ: list[dict[str, Any]]) -> dict[str, Any]:
    from datetime import date

    if not occ:
        return {"n": 0}

    def days(later: str, earlier: str) -> int:
        return (date.fromisoformat(later[:10]) - date.fromisoformat(earlier[:10])).days

    def pct(xs: list[int], p: float) -> int:
        return xs[min(len(xs) - 1, int(p * (len(xs) - 1)))]

    lag = sorted(days(h["available_at"], h["applies_at"]) for h in occ)
    wait = sorted(days(h["session"], h["available_at"]) for h in occ)
    return {
        "n": len(occ),
        "applies_to_available_days": {"median": pct(lag, 0.5), "p10": pct(lag, 0.1), "p90": pct(lag, 0.9)},
        "available_to_session_days": {"median": pct(wait, 0.5), "p10": pct(wait, 0.1), "p90": pct(wait, 0.9)},
        "note": "Occurrence session is the first outcome session after available_at.",
    }


def verdict(row: dict[str, Any], rules: dict[str, Any], expected: str) -> str:
    if row["n_independent"] < int(rules["min_independent"]):
        return "insufficient_sample"
    stats = row["stats"]
    if stats["effect"] is None or stats.get("p_holm") is None:
        return "insufficient_sample"
    direction_ok = (expected == "positive" and stats["effect"] > 0) or (
        expected == "negative" and stats["effect"] < 0)
    ci = stats["ci95"]
    ci_ok = True
    if rules.get("require_ci_excludes_zero"):
        ci_ok = ci[0] is not None and (
            (expected == "positive" and ci[0] > 0) or (expected == "negative" and ci[1] < 0))
    split_ok = (not rules.get("require_split_half_same_sign")) or row.get("split_half_same_sign") is True
    holm_ok = stats["p_holm"] < float(rules["holm_alpha"])
    if rules.get("require_direction_match") and not direction_ok:
        return "not_supported"
    if holm_ok and ci_ok and split_ok and direction_ok:
        return "supported"
    return "not_supported"
