"""Point-in-time Historical Analog Intelligence (MR 3, contract alpha-engine-historical-analogs/v1).

Provides descriptive historical comparisons — never directional forecasts or advice — across two modes:
  - mode='ticker': searches a stock's canonical pre-holdout `session_bars` (< min(as_of, LOCK_FROM))
  - mode='macro':  matches current market/volatility state (SPY, ^VIX, ^VIX3M) against an 18-year
                   pre-holdout macro-state archive built from `sandbox_v1` (< 2023-12-01).

Matched episodes are thinned to be at least `max(21, horizon)` sessions apart so volatility
clusters never masquerade as independent evidence.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from functools import lru_cache
import json
import math
from pathlib import Path
import sqlite3
from typing import Any

import numpy as np
import pandas as pd

from app.forecast.price_range import MAX_DAILY_MOVE
from app.internal_read_v1.research_console.common import table_present
from app.market_data.bars_store import session_bars
from app.research import lab as LAB
from app.research import lab_rules as LR
from app.research.pit_features import DATASETS, load_dataset
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-historical-analogs/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
MACRO_ARCHIVE_FILE = STORE / "macro_analog_states.json"
VALID_HORIZONS = frozenset({5, 21, 63})
VALID_MODES = frozenset({"ticker", "macro"})
DEFAULT_TOP_K = 20
MIN_TOP_K = 5
MAX_TOP_K = 30
MIN_THIN_SESSIONS = 21


def _feature_rows_from_bars(
    bars: list[tuple],
    vix_map: dict[str, float],
    *,
    horizon: int,
    cutoff_exclusively_before: str,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Compute query-session features (last row) and candidate historical rows (< cutoff_exclusively_before)."""
    if len(bars) < 140:
        return None, []
    dates = [str(r[0]) for r in bars]
    closes = [float(r[1]) for r in bars]
    n = len(dates)

    # Compute trailing backward-looking indicators on bar index i
    rows: list[dict[str, Any]] = []
    for i in range(126, n):
        c = closes[i]
        if c <= 0 or closes[i - 5] <= 0 or closes[i - 21] <= 0:
            continue
        r5 = c / closes[i - 5] - 1.0
        r21 = c / closes[i - 21] - 1.0
        # 21-session volatility excluding corporate-action discontinuities
        daily_rets = [
            closes[k] / closes[k - 1] - 1.0
            for k in range(i - 20, i + 1)
            if closes[k - 1] > 0 and abs(closes[k] / closes[k - 1] - 1.0) <= MAX_DAILY_MOVE
        ]
        if len(daily_rets) < 15:
            continue
        mean_r = sum(daily_rets) / len(daily_rets)
        vol21 = math.sqrt(sum((x - mean_r) ** 2 for x in daily_rets) / (len(daily_rets) - 1))
        hi126 = max(closes[i - 125 : i + 1])
        dist_high126 = c / hi126 - 1.0 if hi126 > 0 else 0.0

        fwd_ret = None
        obs_date = None
        if i + horizon < n:
            # Reject forward outcomes contaminated by >40% daily discontinuities
            win = closes[i : i + horizon + 1]
            discont = any(abs(b / a - 1.0) > MAX_DAILY_MOVE for a, b in zip(win, win[1:]) if a > 0)
            if not discont and closes[i + horizon] > 0:
                fwd_ret = closes[i + horizon] / c - 1.0
                obs_date = dates[i + horizon]

        rows.append({
            "idx": i,
            "date": dates[i],
            "close": round(c, 4),
            "r5": r5,
            "r21": r21,
            "vol21": vol21,
            "dist_high126": dist_high126,
            "vix": vix_map.get(dates[i]),
            "fwd_ret": fwd_ret,
            "obs_date": obs_date,
        })

    if not rows:
        return None, []
    query = rows[-1]
    candidates = [
        r for r in rows[:-1]
        if r["fwd_ret"] is not None and r["obs_date"] is not None and r["obs_date"] < cutoff_exclusively_before
    ]
    return query, candidates


def _compute_distance_matches(
    query: dict[str, Any],
    candidates: list[dict[str, Any]],
    feature_keys: list[str],
    *,
    top_k: int,
    thin_gap: int,
) -> list[dict[str, Any]]:
    """Standardize over historical candidates, select top_k nearest analogs separated by >= thin_gap."""
    usable_keys = [
        k for k in feature_keys
        if query.get(k) is not None and math.isfinite(float(query[k]))
    ]
    if not usable_keys:
        return []

    filtered = [
        c for c in candidates
        if all(c.get(k) is not None and math.isfinite(float(c[k])) for k in usable_keys)
    ]
    if len(filtered) < 5:
        return []

    mat = np.array([[float(c[k]) for k in usable_keys] for c in filtered], dtype=float)
    qvec = np.array([float(query[k]) for k in usable_keys], dtype=float)
    mu = mat.mean(axis=0)
    sd = mat.std(axis=0, ddof=1)
    sd = np.where(sd > 1e-12, sd, 1.0)
    zmat = (mat - mu) / sd
    zq = (qvec - mu) / sd
    dists = np.sqrt(((zmat - zq) ** 2).mean(axis=1))

    order = np.argsort(dists)
    chosen: list[dict[str, Any]] = []
    chosen_indices: list[int] = []
    for pos in order:
        cand = filtered[int(pos)]
        cand_idx = int(cand["idx"])
        if any(abs(cand_idx - prev_idx) < thin_gap for prev_idx in chosen_indices):
            continue
        chosen_indices.append(cand_idx)
        chosen.append({
            "session": cand["date"],
            "observed_session": cand["obs_date"],
            "distance": round(float(dists[int(pos)]), 4),
            "forward_return": round(float(cand["fwd_ret"]), 6),
            "state": {
                k: round(float(cand[k]), 6) for k in usable_keys
            },
            **({"macro_context": cand["macro_context"]} if "macro_context" in cand else {}),
        })
        if len(chosen) >= top_k:
            break
    return chosen


def _outcome_distribution(analogs: list[dict[str, Any]], all_candidates: list[dict[str, Any]]) -> dict[str, Any]:
    rets = np.array([float(a["forward_return"]) for a in analogs], dtype=float)
    uncond = np.array([float(c["fwd_ret"]) for c in all_candidates], dtype=float)
    q10, q25, q50, q75, q90 = [float(x) for x in np.quantile(rets, [0.10, 0.25, 0.50, 0.75, 0.90])]
    uq10, uq50, uq90 = [float(x) for x in np.quantile(uncond, [0.10, 0.50, 0.90])]
    spread = q90 - q10
    u_spread = uq90 - uq10
    return {
        "n_analogs": int(len(rets)),
        "unconditional_sample_size": int(len(uncond)),
        "pct_positive": round(float((rets > 0).mean()), 6),
        "mean": round(float(rets.mean()), 6),
        "median": round(q50, 6),
        "p10": round(q10, 6),
        "p25": round(q25, 6),
        "p75": round(q75, 6),
        "p90": round(q90, 6),
        "iqr": round(q75 - q25, 6),
        "p90_p10_spread": round(spread, 6),
        "unconditional_median": round(uq50, 6),
        "unconditional_p90_p10_spread": round(u_spread, 6),
        "spread_ratio_vs_unconditional": round(spread / u_spread, 4) if u_spread > 1e-9 else None,
        "sample_quality": "sufficient" if len(rets) >= 15 else "small_sample",
    }


def _query_macro_from_bars(
    conn: sqlite3.Connection,
    *,
    as_of: str | None,
) -> tuple[str, dict[str, Any]]:
    spy_rows = session_bars(conn, "SPY", columns="close", through=as_of, last=180)
    if len(spy_rows) < 30:
        raise ValueError("insufficient_spy_history_for_macro_analogs")
    resolved_as_of = str(spy_rows[-1][0])
    closes = [float(r[1]) for r in spy_rows]
    c = closes[-1]
    r5 = c / closes[-6] - 1.0
    r21 = c / closes[-22] - 1.0
    rets21 = [b / a - 1.0 for a, b in zip(closes[-22:], closes[-21:]) if a > 0]
    mean_r = sum(rets21) / len(rets21)
    vol21 = math.sqrt(sum((x - mean_r) ** 2 for x in rets21) / max(1, len(rets21) - 1))

    vix_rows = session_bars(conn, "^VIX", columns="close", through=resolved_as_of, last=1)
    vix3m_rows = session_bars(conn, "^VIX3M", columns="close", through=resolved_as_of, last=1)
    vix = float(vix_rows[-1][1]) if vix_rows and vix_rows[-1][0] == resolved_as_of else None
    vix3m = float(vix3m_rows[-1][1]) if vix3m_rows and vix3m_rows[-1][0] == resolved_as_of else None
    vix_ratio = (vix / vix3m) if (vix is not None and vix3m is not None and vix3m > 0) else None

    return resolved_as_of, {
        "r5": r5,
        "r21": r21,
        "vol21": vol21,
        "vix": vix,
        "vix_to_vix3m": vix_ratio,
    }


def build_macro_analog_archive(
    *,
    datasets_root: Path | None = None,
    out_path: Path = MACRO_ARCHIVE_FILE,
    stride_sessions: int = 5,
) -> dict[str, Any]:
    """Build compact pre-holdout SPY + macro analog archive from local sandbox_v1 (< holdout_start)."""
    root = datasets_root or DATASETS
    df, man = load_dataset("sandbox_v1", out_dir=root)
    data = LAB.Data.from_frame(
        df,
        man["content_sha256"],
        holdout_months=int(man.get("holdout_months", 36)),
        lane=man.get("lane", "macro"),
    )
    holdout_start = data.holdout_start
    spy = df[(df["ticker"] == "SPY") & (df["d"] < holdout_start)].sort_values("d").reset_index(drop=True)
    dates = spy["d"].tolist()

    # Reconstruct split/dividend-adjusted pseudo-close index from r1 strictly inside pre-holdout
    closes = [100.0]
    for r in spy["r1"].iloc[1:].tolist():
        step = float(r) if pd.notna(r) and abs(float(r)) <= MAX_DAILY_MOVE else 0.0
        closes.append(closes[-1] * (1.0 + step))

    states: list[dict[str, Any]] = []
    for i in range(63, len(dates)):
        if i % max(1, int(stride_sessions)) != 0:
            continue
        row = spy.iloc[i]
        vix = float(row["mac_VIXCLS"]) if pd.notna(row.get("mac_VIXCLS")) else None
        vxv = float(row["mac_VXVCLS"]) if pd.notna(row.get("mac_VXVCLS")) and float(row["mac_VXVCLS"]) > 0 else None
        horizons: dict[str, dict[str, Any]] = {}
        for h in (5, 21, 63):
            if i + h < len(dates):
                horizons[str(h)] = {
                    "obs": str(dates[i + h]),
                    "ret": round(closes[i + h] / closes[i] - 1.0, 6),
                }
        if not horizons:
            continue
        states.append({
            "idx": int(i),
            "date": str(row["d"]),
            "r5": round(float(row["r5"]), 6) if pd.notna(row.get("r5")) else None,
            "r21": round(float(row["r21"]), 6) if pd.notna(row.get("r21")) else None,
            "vol21": round(float(row["vol21"]), 6) if pd.notna(row.get("vol21")) else None,
            "vix": round(vix, 3) if vix is not None else None,
            "vix_to_vix3m": round(vix / vxv, 4) if (vix is not None and vxv is not None) else None,
            "t10y2y": round(float(row["mac_T10Y2Y"]), 3) if pd.notna(row.get("mac_T10Y2Y")) else None,
            "baa10y": round(float(row["mac_BAA10Y"]), 3) if pd.notna(row.get("mac_BAA10Y")) else None,
            "dgs10_chg21": round(float(row["mac_DGS10_chg21"]), 3) if pd.notna(row.get("mac_DGS10_chg21")) else None,
            "horizons": horizons,
        })

    archive = {
        "schema": "alpha-engine-macro-analog-archive/v1",
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "dataset": "sandbox_v1",
        "dataset_hash": man["content_sha256"],
        "holdout_start": holdout_start,
        "pre_holdout_first": states[0]["date"] if states else None,
        "pre_holdout_last": states[-1]["date"] if states else None,
        "state_count": len(states),
        "stride_sessions": int(stride_sessions),
        "states": states,
    }
    archive["archive_sha256"] = sha256_hex(canonical(states))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(archive, separators=(",", ":")), encoding="utf-8")
    _cached_macro_archive.cache_clear()
    return archive


@lru_cache(maxsize=1)
def _cached_macro_archive(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def find_historical_analogs(
    conn: sqlite3.Connection,
    *,
    ticker: str = "SPY",
    as_of: str | None = None,
    horizon: int = 21,
    top_k: int = DEFAULT_TOP_K,
    mode: str = "ticker",
    macro_archive_path: Path = MACRO_ARCHIVE_FILE,
) -> dict[str, Any]:
    """Find closest historical analogs strictly before locked holdout periods."""
    if horizon not in VALID_HORIZONS:
        raise ValueError(f"horizon must be one of {sorted(VALID_HORIZONS)}")
    if not (MIN_TOP_K <= int(top_k) <= MAX_TOP_K):
        raise ValueError(f"top_k must be between {MIN_TOP_K} and {MAX_TOP_K}")
    if mode not in VALID_MODES:
        raise ValueError(f"mode must be one of {sorted(VALID_MODES)}")
    if not table_present(conn, "price_bars"):
        raise ValueError("price_bars_unavailable")

    sym = ticker.strip().upper()
    if not sym:
        raise ValueError("ticker is required")

    thin_gap = max(MIN_THIN_SESSIONS, int(horizon))

    if mode == "macro":
        archive = _cached_macro_archive(str(macro_archive_path))
        if not archive or not archive.get("states"):
            raise ValueError("macro_analog_archive_unavailable")
        resolved_as_of, query_vec = _query_macro_from_bars(conn, as_of=as_of)
        cutoff = min(resolved_as_of, str(archive["holdout_start"]), LR.LOCK_FROM)

        h_key = str(horizon)
        candidates: list[dict[str, Any]] = []
        for s in archive["states"]:
            h_info = (s.get("horizons") or {}).get(h_key)
            if not h_info or str(h_info["obs"]) >= cutoff:
                continue
            candidates.append({
                "idx": int(s["idx"]),
                "date": s["date"],
                "obs_date": h_info["obs"],
                "fwd_ret": float(h_info["ret"]),
                "r5": s.get("r5"),
                "r21": s.get("r21"),
                "vol21": s.get("vol21"),
                "vix": s.get("vix"),
                "vix_to_vix3m": s.get("vix_to_vix3m"),
                "macro_context": {
                    "t10y2y": s.get("t10y2y"),
                    "baa10y": s.get("baa10y"),
                    "dgs10_chg21": s.get("dgs10_chg21"),
                },
            })
        if len(candidates) < 10:
            raise ValueError("insufficient_pre_holdout_macro_analogs")

        feat_keys = ["r5", "r21", "vol21", "vix", "vix_to_vix3m"]
        matched = _compute_distance_matches(query_vec, candidates, feat_keys, top_k=int(top_k), thin_gap=thin_gap)
        dist_stats = _outcome_distribution(matched, candidates)
        return {
            "contract": CONTRACT,
            "mode": "macro",
            "symbol": "SPY",
            "as_of_session": resolved_as_of,
            "horizon_sessions": int(horizon),
            "features_used": [k for k in feat_keys if query_vec.get(k) is not None],
            "query_state": {k: (round(float(v), 6) if v is not None else None) for k, v in query_vec.items()},
            "outcome_distribution": dist_stats,
            "analogs": matched,
            "governance": {
                "holdout_excluded": True,
                "agent_holdout_access": "forbidden",
                "lock_from": str(archive["holdout_start"]),
                "max_analog_observed_session": max((a["observed_session"] for a in matched), default=None),
                "episode_thinning_sessions": thin_gap,
                "descriptive_not_forecast": True,
            },
            "limitations": [
                "Descriptive historical comparison only; does not adjust for structural macro regime shifts.",
                "Outcome windows and states are strictly restricted before the dataset holdout boundary.",
                f"Matched episodes are thinned to >= {thin_gap} trading sessions apart.",
            ],
        }

    # mode == "ticker"
    bars = session_bars(conn, sym, columns="close", through=as_of)
    if not bars or len(bars) < 150:
        raise ValueError(f"insufficient_history_for_ticker_analogs:{sym}")
    resolved_as_of = str(bars[-1][0])
    cutoff = min(resolved_as_of, LR.LOCK_FROM)

    vix_rows = session_bars(conn, "^VIX", columns="close", through=resolved_as_of)
    vix_map = {str(r[0]): float(r[1]) for r in vix_rows}

    query_row, candidates = _feature_rows_from_bars(
        bars,
        vix_map,
        horizon=int(horizon),
        cutoff_exclusively_before=cutoff,
    )
    if query_row is None or len(candidates) < 10:
        raise ValueError(f"insufficient_pre_holdout_analogs:{sym}")

    feat_keys = ["r5", "r21", "vol21", "dist_high126", "vix"]
    matched = _compute_distance_matches(query_row, candidates, feat_keys, top_k=int(top_k), thin_gap=thin_gap)
    if not matched:
        raise ValueError(f"no_comparable_analogs:{sym}")

    dist_stats = _outcome_distribution(matched, candidates)
    return {
        "contract": CONTRACT,
        "mode": "ticker",
        "symbol": sym,
        "as_of_session": resolved_as_of,
        "horizon_sessions": int(horizon),
        "features_used": [k for k in feat_keys if query_row.get(k) is not None],
        "query_state": {
            k: (round(float(query_row[k]), 6) if query_row.get(k) is not None else None)
            for k in feat_keys
        },
        "outcome_distribution": dist_stats,
        "analogs": matched,
        "governance": {
            "holdout_excluded": True,
            "agent_holdout_access": "forbidden",
            "lock_from": LR.LOCK_FROM,
            "max_analog_observed_session": max((a["observed_session"] for a in matched), default=None),
            "episode_thinning_sessions": thin_gap,
            "descriptive_not_forecast": True,
        },
        "limitations": [
            "Single-stock analogs use currently stored split-adjusted session_bars (>40% daily discontinuities masked).",
            "Does not control for idiosyncratic company-specific catalysts or earnings dates.",
            f"All matched analog outcome windows complete strictly before {cutoff}.",
        ],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build-macro-archive", help="Build compact pre-holdout macro analog archive from sandbox_v1")
    b.add_argument("--out", type=Path, default=MACRO_ARCHIVE_FILE)
    b.add_argument("--stride", type=int, default=5)
    args = ap.parse_args(argv)
    if args.cmd == "build-macro-archive":
        arch = build_macro_analog_archive(out_path=args.out, stride_sessions=args.stride)
        print(json.dumps({
            "schema": arch["schema"],
            "state_count": arch["state_count"],
            "pre_holdout_first": arch["pre_holdout_first"],
            "pre_holdout_last": arch["pre_holdout_last"],
            "holdout_start": arch["holdout_start"],
            "out": str(args.out),
        }, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
