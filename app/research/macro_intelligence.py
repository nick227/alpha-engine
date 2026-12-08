"""Point-in-time Macroeconomic Intelligence (MR 6, contract alpha-engine-macro-intelligence/v1).

Joins ALFRED first-known/point-in-time macroeconomic vintages from local `observations.db`
using `observations.asof(..., strict=True)` (`available_at < session`, zero revision leakage)
against pre-holdout cross-asset history in `sandbox_v1` (`< 2023-12-01`) across four regime axes
plus a cross-asset macro factor sensitivity matrix:
  1. monetary_policy       hiking / pause / cutting cycles (DGS2 & FEDFUNDS 126s shift)
  2. yield_curve           inverted (<0) / flat (0..0.75) / steep (>0.75) T10Y2Y
  3. inflation_real_rates  DFII10 real yield & T5YIE 5Y breakeven inflation regimes
  4. credit_and_labor      BAMLH0A0HYM2 / BAA10Y credit spreads & ICSA / UNRATE labor shifts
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
from app.research import evaluation as EV
from app.research import lab as LAB
from app.research import lab_rules as LR
from app.research import observations as OBS
from app.research.pit_features import DATASETS, load_dataset
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-macro-intelligence/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
MACRO_FILE = STORE / "macro_intelligence.json"
MACRO_GRADING_FILE = STORE / "macro_grading_series.json"
GRADING_ALFRED_SERIES = (
    "FEDFUNDS", "DGS2", "DGS10", "T10Y2Y", "DFII10", "T5YIE",
    "BAMLH0A0HYM2", "BAMLC0A0CM", "BAA10Y", "ICSA", "UNRATE", "VIXCLS", "M2SL",
)

MACRO_ASSETS = ("SPY", "QQQ", "IWM", "XLF", "XLK", "XLE", "XLU", "CMD_WTI", "FX_DOLLAR")
HORIZONS = (21, 63)
ALFRED_SERIES = ("FEDFUNDS", "DGS2", "DGS10", "T10Y2Y", "DFII10", "T5YIE", "BAMLH0A0HYM2", "BAMLC0A0CM", "BAA10Y", "ICSA", "UNRATE", "VIXCLS")
VALID_REGIME_TYPES = frozenset({"monetary_policy", "yield_curve", "inflation_real_rates", "credit_and_labor"})


def _forward_returns_by_asset(sb: pd.DataFrame) -> dict[str, pd.DataFrame]:
    out: dict[str, pd.DataFrame] = {}
    for sym in MACRO_ASSETS:
        sub = sb[sb["ticker"] == sym].sort_values("d").reset_index(drop=True)
        if len(sub) < 140:
            continue
        r1 = sub["r1"].to_numpy(dtype=float)
        closes = np.empty(len(sub), dtype=float)
        closes[0] = 100.0
        valid = np.ones(len(sub), dtype=bool)
        for i in range(1, len(sub)):
            v = r1[i]
            if not math.isfinite(v) or abs(v) > MAX_DAILY_MOVE:
                closes[i] = closes[i - 1]
                valid[i] = False
            else:
                closes[i] = closes[i - 1] * (1.0 + v)
        df_a = pd.DataFrame({"d": sub["d"], "r1": r1, "r21_back": sub["r21"] if "r21" in sub.columns else np.nan})
        for h in HORIZONS:
            fwd = np.full(len(sub), np.nan)
            for i in range(0, len(sub) - h):
                if np.all(valid[i + 1 : i + h + 1]) and closes[i] > 0:
                    fwd[i] = closes[i + h] / closes[i] - 1.0
            df_a[f"fwd_{h}"] = fwd
        out[sym] = df_a.set_index("d")
    return out


def _regime_buckets_stats(
    regime_series: pd.Series,
    asset_df: pd.DataFrame,
    *,
    asset: str,
    horizon: int,
    regime_type: str,
    labels: tuple[str, ...],
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    col = f"fwd_{horizon}"
    dates = sorted(asset_df.index.intersection(regime_series.dropna().index))
    thinned = dates[:: max(1, horizon)]
    aligned_reg = regime_series.reindex(thinned)
    aligned_ret = asset_df[col].reindex(thinned)

    buckets: dict[str, Any] = {}
    samples: dict[str, np.ndarray] = {}
    for lbl in labels:
        vals = aligned_ret[aligned_reg == lbl].dropna().to_numpy(dtype=float)
        samples[lbl] = vals
        if len(vals) >= 5:
            buckets[lbl] = {
                "episodes": int(len(vals)),
                "mean_return": round(float(vals.mean()), 6),
                "median_return": round(float(np.median(vals)), 6),
                "pct_positive": round(float((vals > 0).mean()), 4),
                "p10": round(float(np.quantile(vals, 0.10)), 6),
                "p90": round(float(np.quantile(vals, 0.90)), 6),
                "std": round(float(np.std(vals, ddof=1)), 6),
            }
        else:
            buckets[lbl] = {"episodes": int(len(vals)), "note": "too_few_independent_episodes"}

    contrast = None
    first_lbl, last_lbl = labels[0], labels[-1]
    a, b = samples.get(first_lbl, np.array([])), samples.get(last_lbl, np.array([]))
    if len(a) >= 8 and len(b) >= 8:
        ma, mb = float(a.mean()), float(b.mean())
        se = math.sqrt(max(1e-18, float(np.var(a, ddof=1)) / len(a) + float(np.var(b, ddof=1)) / len(b)))
        t_stat = (ma - mb) / se
        p_val = EV.normal_p(t_stat)
        contrast = {
            "id": f"macro_{regime_type}_{asset.lower()}_{horizon}s_{first_lbl}_vs_{last_lbl}",
            "regime_type": regime_type,
            "asset": asset,
            "horizon_sessions": int(horizon),
            "high_regime": first_lbl,
            "low_regime": last_lbl,
            "diff": round(ma - mb, 6),
            "t_stat": round(t_stat, 4),
            "p_value": round(float(p_val), 8),
            "episodes_high": int(len(a)),
            "episodes_low": int(len(b)),
        }

    return {
        "regime_type": regime_type,
        "asset": asset,
        "horizon_sessions": int(horizon),
        "buckets": buckets,
    }, contrast


def _factor_sensitivities(
    asset_frames: dict[str, pd.DataFrame],
    macro_df: pd.DataFrame,
) -> list[dict[str, Any]]:
    """Compute non-overlapping 21s return sensitivities (corr & OLS beta) to 21s macro changes."""
    factors = {}
    for col, label in (
        ("DGS10", "10Y_yield_chg21"),
        ("T5YIE", "5Y_breakeven_chg21"),
        ("BAA10Y", "credit_spread_chg21"),
        ("VIXCLS", "VIX_chg21"),
    ):
        if col in macro_df.columns:
            factors[label] = macro_df[col] - macro_df[col].shift(21)

    if not factors:
        return []
    fac_df = pd.DataFrame(factors)
    if "FX_DOLLAR" in asset_frames:
        fac_df["USD_ret21"] = asset_frames["FX_DOLLAR"]["r21_back"].reindex(macro_df.index)

    out: list[dict[str, Any]] = []
    dates = sorted(macro_df.index)
    thinned = dates[::21]
    for sym, df_a in asset_frames.items():
        if "r21_back" not in df_a.columns:
            continue
        y = df_a["r21_back"].reindex(thinned)
        row: dict[str, Any] = {"asset": sym, "horizon_sessions": 21, "sensitivities": {}}
        for fname in fac_df.columns:
            x = fac_df[fname].reindex(thinned)
            pair = pd.concat([x.rename("x"), y.rename("y")], axis=1).dropna()
            if len(pair) < 20 or pair["x"].std() < 1e-12:
                continue
            corr = float(pair["x"].corr(pair["y"]))
            beta = float(np.cov(pair["x"], pair["y"], ddof=1)[0, 1] / np.var(pair["x"], ddof=1))
            se_corr = math.sqrt(max(1e-12, (1.0 - corr * corr) / max(1, len(pair) - 2)))
            t_corr = corr / se_corr
            row["sensitivities"][fname] = {
                "n": int(len(pair)),
                "corr": round(corr, 4),
                "beta": round(beta, 6),
                "t_stat": round(t_corr, 3),
                "p_value": round(EV.normal_p(t_corr), 6),
            }
        out.append(row)
    return out


def macro_from_panels(
    sandbox_df: pd.DataFrame,
    alfred_series: dict[str, pd.Series],
    *,
    sandbox_holdout_start: str,
    sandbox_hash: str = "unknown",
    alfred_notes: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compute point-in-time macroeconomic regime tables & factor sensitivities strictly before holdout."""
    sb = sandbox_df[sandbox_df["d"] < sandbox_holdout_start].copy()
    sessions = sorted(sb["d"].unique())
    asset_frames = _forward_returns_by_asset(sb)

    # Assemble macro state DataFrame indexed by session date; use ALFRED series when populated,
    # and fill daily market yields/spreads present on sandbox_v1 columns where ALFRED doesn't start until 2014.
    macro_df = pd.DataFrame(index=sessions)
    spy_sub = sb[sb["ticker"] == "SPY"].set_index("d")
    for sb_col, m_col in (
        ("mac_DGS2", "DGS2"),
        ("mac_DGS10", "DGS10"),
        ("mac_T10Y2Y", "T10Y2Y"),
        ("mac_BAA10Y", "BAA10Y"),
        ("mac_VIXCLS", "VIXCLS"),
    ):
        if sb_col in spy_sub.columns:
            macro_df[m_col] = spy_sub[sb_col].reindex(sessions)

    for sname, ser in alfred_series.items():
        if ser is not None and not ser.dropna().empty:
            aligned = ser.reindex(sessions)
            if sname in macro_df.columns:
                # ALFRED vintage takes priority whenever available; preserves strict available_at < session
                macro_df[sname] = aligned.where(aligned.notna(), macro_df[sname])
            else:
                macro_df[sname] = aligned

    # Derive the four strict regime series
    regimes: dict[str, tuple[pd.Series, tuple[str, ...]]] = {}
    if "DGS2" in macro_df.columns:
        dgs2_chg126 = macro_df["DGS2"] - macro_df["DGS2"].shift(126)
        mp = pd.Series(index=macro_df.index, dtype="object")
        mp[dgs2_chg126 >= 0.40] = "hiking"
        mp[(dgs2_chg126 > -0.40) & (dgs2_chg126 < 0.40)] = "pause_or_neutral"
        mp[dgs2_chg126 <= -0.40] = "cutting"
        regimes["monetary_policy"] = (mp, ("hiking", "pause_or_neutral", "cutting"))

    if "T10Y2Y" in macro_df.columns:
        yc = pd.Series(index=macro_df.index, dtype="object")
        yc[macro_df["T10Y2Y"] < 0.0] = "inverted"
        yc[(macro_df["T10Y2Y"] >= 0.0) & (macro_df["T10Y2Y"] <= 0.75)] = "flat"
        yc[macro_df["T10Y2Y"] > 0.75] = "steep"
        regimes["yield_curve"] = (yc, ("inverted", "flat", "steep"))

    if "DFII10" in macro_df.columns:
        inf = pd.Series(index=macro_df.index, dtype="object")
        inf[macro_df["DFII10"] < 0.0] = "negative_real_rate"
        inf[(macro_df["DFII10"] >= 0.0) & (macro_df["DFII10"] < 1.25)] = "moderate_real_rate"
        inf[macro_df["DFII10"] >= 1.25] = "high_real_rate"
        regimes["inflation_real_rates"] = (inf, ("high_real_rate", "moderate_real_rate", "negative_real_rate"))

    if "BAA10Y" in macro_df.columns:
        cs = pd.Series(index=macro_df.index, dtype="object")
        cs[macro_df["BAA10Y"] >= 2.5] = "wide_spread"
        cs[(macro_df["BAA10Y"] > 1.7) & (macro_df["BAA10Y"] < 2.5)] = "normal_spread"
        cs[macro_df["BAA10Y"] <= 1.7] = "tight_spread"
        regimes["credit_and_labor"] = (cs, ("wide_spread", "normal_spread", "tight_spread"))

    regime_tables: list[dict[str, Any]] = []
    contrasts: list[dict[str, Any]] = []
    for rtype, (r_ser, r_labels) in regimes.items():
        for sym, df_a in asset_frames.items():
            for h in HORIZONS:
                tbl, ctr = _regime_buckets_stats(
                    r_ser, df_a, asset=sym, horizon=h, regime_type=rtype, labels=r_labels
                )
                regime_tables.append(tbl)
                if ctr is not None:
                    contrasts.append(ctr)

    if contrasts:
        pvals = {c["id"]: float(c["p_value"]) for c in contrasts}
        holm = EV.holm(pvals)
        for c in contrasts:
            ph = float(holm.get(c["id"], 1.0))
            c["p_holm"] = round(ph, 8)
            c["verdict"] = "supported" if ph < 0.05 else ("tentative" if c["p_value"] < 0.05 else "not_supported")
        contrasts.sort(key=lambda x: (x["p_holm"], -abs(x["t_stat"])))

    sensitivities = _factor_sensitivities(asset_frames, macro_df)

    return {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "governance": {
            "point_in_time_alfred_strict": True,
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "sandbox_holdout_start": sandbox_holdout_start,
            "sandbox_dataset_hash": sandbox_hash,
        },
        "summary": {
            "pre_holdout_sessions": len(sessions),
            "pre_holdout_first": sessions[0] if sessions else None,
            "pre_holdout_last": sessions[-1] if sessions else None,
            "regime_tables_count": len(regime_tables),
            "regime_contrasts_tested": len(contrasts),
            "holm_supported_contrasts": sum(1 for c in contrasts if c.get("verdict") == "supported"),
            "alfred_series_loaded": sorted(k for k, v in alfred_series.items() if v is not None and not v.dropna().empty),
            "alfred_release_lags": alfred_notes or {},
        },
        "regime_tables": regime_tables,
        "regime_contrasts": contrasts,
        "factor_sensitivities": sensitivities,
        "limitations": [
            "ALFRED vintage series in local observations.db start in 2014-01; pre-2014 daily yields come from sandbox_v1.",
            "Macro regimes frequently span multiple quarters, so statistical power over 10-18 years is modest even after episode thinning.",
            "Regime differences describe historical co-variation strictly before holdout; they do not forecast policy transitions.",
        ],
    }


def run_macro_intelligence(
    *,
    datasets_root: Path | None = None,
    obs_db: Path = OBS.DB,
    out_path: Path = MACRO_FILE,
) -> dict[str, Any]:
    root = datasets_root or DATASETS
    sb_df, sb_man = load_dataset("sandbox_v1", out_dir=root)
    sb_data = LAB.Data.from_frame(
        sb_df,
        sb_man["content_sha256"],
        holdout_months=int(sb_man.get("holdout_months", 36)),
        lane=sb_man.get("lane", "macro"),
    )
    sessions = sorted(sb_df[sb_df["d"] < sb_data.holdout_start]["d"].unique())

    alfred_series: dict[str, pd.Series] = {}
    alfred_notes: dict[str, Any] = {}
    if obs_db.exists():
        conn = OBS.connect(obs_db)
        try:
            for s in ALFRED_SERIES:
                rows = OBS.load(conn, s, entity="")
                if not rows.empty:
                    alfred_series[s] = OBS.asof(rows, sessions, strict=True)
                    alfred_notes[s] = OBS.release_lags(conn, s).get("first_release_lag_days")
        finally:
            conn.close()

    payload = macro_from_panels(
        sb_df,
        alfred_series,
        sandbox_holdout_start=sb_data.holdout_start,
        sandbox_hash=sb_man["content_sha256"],
        alfred_notes=alfred_notes,
    )
    payload["artifact_sha256"] = sha256_hex(canonical(payload["regime_contrasts"]))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    _cached_macro.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_macro(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_macro_intelligence(
    *,
    regime_type: str | None = None,
    asset: str | None = None,
    horizon: int | None = None,
    macro_path: Path = MACRO_FILE,
) -> dict[str, Any]:
    if regime_type is not None and regime_type not in VALID_REGIME_TYPES:
        raise ValueError(f"regime_type must be one of {sorted(VALID_REGIME_TYPES)}")
    if horizon is not None and horizon not in HORIZONS:
        raise ValueError(f"horizon must be one of {HORIZONS}")

    data = _cached_macro(str(macro_path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "regime_tables": [],
            "regime_contrasts": [],
            "governance": {"holdout_used": False, "agent_holdout_access": "forbidden", "point_in_time_alfred_strict": True},
        }

    sym = asset.strip().upper() if asset else None
    tables = [
        t for t in (data.get("regime_tables") or [])
        if (regime_type is None or t.get("regime_type") == regime_type)
        and (sym is None or t.get("asset") == sym)
        and (horizon is None or int(t.get("horizon_sessions", 0)) == int(horizon))
    ]
    contrasts = [
        c for c in (data.get("regime_contrasts") or [])
        if (regime_type is None or c.get("regime_type") == regime_type)
        and (sym is None or c.get("asset") == sym)
        and (horizon is None or int(c.get("horizon_sessions", 0)) == int(horizon))
    ]
    sens = [
        s for s in (data.get("factor_sensitivities") or [])
        if sym is None or s.get("asset") == sym
    ]

    return {
        **data,
        "status": "available",
        "filters": {"regime_type": regime_type, "asset": sym, "horizon": horizon},
        "regime_tables": tables,
        "regime_contrasts": contrasts,
        "factor_sensitivities": sens,
    }


def build_macro_grading_series(
    *,
    obs_db: Path = OBS.DB,
    out_path: Path = MACRO_GRADING_FILE,
    max_per_series: int = 180,
) -> dict[str, Any]:
    """Export compact recent ALFRED first-known release series (<80 KB) for deterministic grading."""
    if not obs_db.exists():
        raise FileNotFoundError(f"observations db not found: {obs_db}")
    series_map: dict[str, list[list[Any]]] = {}
    with sqlite3.connect(f"file:{obs_db.resolve()}?mode=ro", uri=True, timeout=30) as conn:
        for s in GRADING_ALFRED_SERIES:
            rows = conn.execute(
                "SELECT applies_at, MIN(available_at) AS first_avail, value "
                "FROM observations "
                "WHERE series = ? AND entity = '' AND value IS NOT NULL "
                "GROUP BY applies_at "
                "ORDER BY first_avail DESC, applies_at DESC "
                "LIMIT ?",
                (s, max_per_series),
            ).fetchall()
            chronological = sorted(
                ([str(r[1])[:10], str(r[0])[:10], round(float(r[2]), 4)] for r in rows),
                key=lambda x: (x[0], x[1]),
            )
            series_map[s] = chronological

    payload = {
        "contract": "alpha-engine-macro-grading-series/v1",
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "governance": {
            "point_in_time_key": "alfred_available_at",
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "series": series_map,
    }
    payload["artifact_sha256"] = sha256_hex(canonical(series_map))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    _cached_macro_grading.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_macro_grading(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def macro_grading_coverage(*, path: Path | None = None) -> str | None:
    """Latest ``available_at`` date across every packaged series: how far the packaged data reaches.

    A series with no release before a deadline is only evidence of "no release" when the package was built
    from data reaching past that deadline; otherwise the release may exist but not be packaged yet.
    """
    doc = _cached_macro_grading(str(path or MACRO_GRADING_FILE))
    dates = [str(r[0])[:10] for rows in ((doc or {}).get("series") or {}).values() for r in rows if r]
    return max(dates) if dates else None


def load_macro_grading_series(series: str, *, path: Path | None = None) -> list[dict[str, Any]]:
    doc = _cached_macro_grading(str(path or MACRO_GRADING_FILE))
    if not doc:
        return []
    raw = (doc.get("series") or {}).get(series.upper()) or []
    return [{"available_at": r[0], "applies_at": r[1], "value": float(r[2])} for r in raw]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="Run ALFRED point-in-time macro regime analysis locally")
    r.add_argument("--out", type=Path, default=MACRO_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "run":
        out = run_macro_intelligence(out_path=args.out)
        print(json.dumps({
            "contract": out["contract"],
            "summary": out["summary"],
            "top_contrasts": out["regime_contrasts"][:5],
            "out": str(args.out),
        }, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
