"""Public JSON routes under /api for chart and market reads."""

from __future__ import annotations

import math
import os
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Request

from app.core.pipeline_gates import (
    compute_pipeline_signals,
    product_labels_for_tier,
    recommendation_quality,
)
from app.internal_read_v1.bars_chart import (
    build_candles_payload,
    build_company_payload,
    build_history_payload,
    build_quote_payload,
    build_stats_payload,
    normalize_ticker,
)
from app.internal_read_v1.chart_query_dep import ChartQueryParams, chart_range_interval
from app.internal_read_v1.recommendations import (
    get_recommendation_best,
    get_recommendation_for_ticker,
    get_recommendations_latest,
    get_recommendations_under_price,
    parse_best_preference,
    parse_mode,
)
from app.internal_read_v1.regime_read import build_regime_payload
from app.internal_read_v1.data_health_read import build_data_health_compact
from app.internal_read_v1.intelligence_read import (
    get_consensus_signals,
    get_engine_calendar,
    get_prediction_context,
    get_prediction_run_latest,
    get_regime_performance,
    get_strategy_performance,
    get_strategy_stability,
    get_system_heartbeat,
    get_ticker_accuracy,
    get_ticker_attribution,
    list_strategies_catalog,
)
from app.internal_read_v1.prediction_transparency import prediction_scoreboard, prediction_evidence
from app.internal_read_v1.pairwise_benchmark import compare_prediction_strategies
from app.internal_read_v1.research_trace import build_prediction_trace
from app.services.dashboard_service import DashboardService

router = APIRouter(prefix="/api", tags=["api"])


def _svc(request: Request) -> DashboardService:
    return request.app.state.service


@router.get("/tickers")
def api_tickers(
    request: Request,
    tenant_id: str = "default",
    q: str | None = None,
) -> dict[str, Any]:
    tickers = _svc(request).list_tickers(tenant_id=tenant_id)
    if q is not None and str(q).strip():
        needle = str(q).strip().lower()
        tickers = [t for t in tickers if needle in str(t).lower()]
    return {"tenant_id": tenant_id, "tickers": tickers}


@router.get("/quote/{ticker}")
def api_quote(request: Request, ticker: str, tenant_id: str = "default") -> dict[str, Any]:
    sym = normalize_ticker(ticker)
    q = build_quote_payload(_svc(request).store.conn, tenant_id=tenant_id, ticker=sym)
    if q is None:
        raise HTTPException(status_code=404, detail="no price data for ticker")
    return q


@router.get("/history/{ticker}")
def api_history(
    request: Request,
    ticker: str,
    chart: Annotated[ChartQueryParams, Depends(chart_range_interval)],
    tenant_id: str = "default",
) -> dict[str, Any]:
    sym = normalize_ticker(ticker)
    return build_history_payload(
        _svc(request).store.conn,
        tenant_id=tenant_id,
        ticker=sym,
        range_key=chart.range_key,
        interval_key=chart.interval_key,
        now=datetime.now(),
    )


@router.get("/company/{ticker}")
def api_company(request: Request, ticker: str, tenant_id: str = "default") -> dict[str, Any]:
    sym = normalize_ticker(ticker)
    return build_company_payload(_svc(request).store.conn, tenant_id=tenant_id, ticker=sym)


@router.get("/stats/{ticker}")
def api_stats(request: Request, ticker: str, tenant_id: str = "default") -> dict[str, Any]:
    sym = normalize_ticker(ticker)
    out = build_stats_payload(_svc(request).store.conn, tenant_id=tenant_id, ticker=sym)
    if out is None:
        raise HTTPException(status_code=404, detail="no price data for ticker")
    return out


@router.get("/candles/{ticker}")
def api_candles(
    request: Request,
    ticker: str,
    chart: Annotated[ChartQueryParams, Depends(chart_range_interval)],
    tenant_id: str = "default",
) -> dict[str, Any]:
    sym = normalize_ticker(ticker)
    return build_candles_payload(
        _svc(request).store.conn,
        tenant_id=tenant_id,
        ticker=sym,
        range_key=chart.range_key,
        interval_key=chart.interval_key,
        now=datetime.now(),
    )


@router.get("/regime/{ticker}")
def api_regime(request: Request, ticker: str, tenant_id: str = "default") -> dict[str, Any]:
    sym = normalize_ticker(ticker)
    out = build_regime_payload(_svc(request).store.conn, tenant_id=tenant_id, ticker=sym)
    if out is None:
        raise HTTPException(status_code=422, detail="insufficient_history")
    return out


@router.get("/regime/{ticker}/history")
def api_regime_history(request: Request, ticker: str, start: str, end: str) -> dict[str, Any]:
    """Point-in-time regime for each session in [start, end] from clean session bars (backtests).

    Same classification as /api/regime/{ticker}; each entry uses only bars up to its session.
    """
    from datetime import date as _date

    from app.internal_read_v1.regime_read import MIN_DAILY_BARS, regime_series
    from app.research_publication.live_universe import live_universe
    from app.research_publication.service import load_bars

    t = normalize_ticker(ticker)
    if t not in live_universe():
        raise HTTPException(status_code=404, detail="ticker not in live universe")
    try:
        s, e = _date.fromisoformat(start), _date.fromisoformat(end)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="start/end must be YYYY-MM-DD") from exc
    if s > e or (e - s).days > 366 * 6:
        raise HTTPException(status_code=422, detail="range must be ascending and at most 6 years")
    bars = load_bars(_svc(request).store.conn, [t], 1600 + MIN_DAILY_BARS, until=e.isoformat())[t]
    series = regime_series([b[0] for b in bars], [b[4] for b in bars])
    return {"ticker": t, "source": "alpha-engine price_bars (session bars)", "points": [p for p in series if p["asOf"] >= s.isoformat()]}


@router.get("/strategies/catalog")
def api_strategies_catalog(
    request: Request,
    tenant_id: str = "default",
    status: str | None = None,
    track: str | None = None,
    active_only: bool = True,
    limit: int = 100,
) -> dict[str, Any]:
    n = max(1, min(500, limit))
    return list_strategies_catalog(
        _svc(request).store.conn,
        tenant_id=tenant_id,
        status=status,
        track=track,
        active_only=active_only,
        limit=n,
    )


@router.get("/strategies/{strategy_id}/stability")
def api_strategy_stability(request: Request, strategy_id: str, tenant_id: str = "default") -> dict[str, Any]:
    out = get_strategy_stability(_svc(request).store.conn, tenant_id=tenant_id, strategy_id=strategy_id)
    if out is None:
        raise HTTPException(status_code=404, detail="strategy stability not found")
    return out


@router.get("/strategies/{strategy_id}/performance")
def api_strategy_performance(request: Request, strategy_id: str, tenant_id: str = "default") -> dict[str, Any]:
    out = get_strategy_performance(_svc(request).store.conn, tenant_id=tenant_id, strategy_id=strategy_id)
    if out is None:
        raise HTTPException(status_code=404, detail="strategy not found")
    return out


@router.get("/performance/regime")
def api_performance_regime(request: Request, tenant_id: str = "default") -> dict[str, Any]:
    return get_regime_performance(_svc(request).store.conn, tenant_id=tenant_id)


@router.get("/experiments/leaderboard")
def api_experiments_leaderboard(
    request: Request,
    tenant_id: str = "default",
    horizon: str = "5d",
    limit: int = 50,
) -> dict[str, Any]:
    n = max(1, min(500, limit))
    hz = str(horizon).strip().lower()
    if hz not in {"5d", "20d"}:
        raise HTTPException(status_code=400, detail="invalid horizon; use 5d or 20d")
    rows = _svc(request).get_experiment_leaderboard(
        tenant_id=tenant_id,
        horizon=hz,
        limit=n,
    )
    return {
        "tenant_id": tenant_id,
        "horizon": hz,
        "rows": rows,
    }


@router.get("/experiments/trends")
def api_experiments_trends(
    request: Request,
    tenant_id: str = "default",
    horizon: str = "5d",
    class_key: str | None = None,
    experiment_key: str | None = None,
    limit: int = 200,
) -> dict[str, Any]:
    n = max(1, min(1000, limit))
    hz = str(horizon).strip().lower()
    if hz not in {"5d", "20d"}:
        raise HTTPException(status_code=400, detail="invalid horizon; use 5d or 20d")
    rows = _svc(request).get_experiment_trends(
        tenant_id=tenant_id,
        horizon=hz,
        class_key=class_key,
        experiment_key=experiment_key,
        limit=n,
    )
    return {
        "tenant_id": tenant_id,
        "horizon": hz,
        "class_key": class_key,
        "experiment_key": experiment_key,
        "rows": rows,
    }


@router.get("/experiments/summary")
def api_experiments_summary(
    request: Request,
    tenant_id: str = "default",
    horizon: str = "5d",
    lookback_days: int = 14,
    limit: int = 200,
) -> dict[str, Any]:
    hz = str(horizon).strip().lower()
    if hz not in {"5d", "20d"}:
        raise HTTPException(status_code=400, detail="invalid horizon; use 5d or 20d")
    if lookback_days <= 0:
        raise HTTPException(status_code=400, detail="lookback_days must be > 0")
    n = max(1, min(1000, limit))
    lb = max(1, min(365, int(lookback_days)))
    return _svc(request).get_experiment_summary(
        tenant_id=tenant_id,
        horizon=hz,
        lookback_days=lb,
        limit=n,
    )


@router.get("/experiments/meta-ranker/latest")
def api_experiments_meta_ranker_latest(
    request: Request,
    tenant_id: str = "default",
    as_of_date: str | None = None,
    limit: int = 200,
) -> dict[str, Any]:
    n = max(1, min(2000, int(limit)))
    return _svc(request).get_meta_ranker_latest(
        tenant_id=tenant_id,
        as_of_date=as_of_date,
        limit=n,
    )


@router.get("/experiments/meta-ranker/intents/latest")
def api_experiments_meta_ranker_intents_latest(
    request: Request,
    tenant_id: str = "default",
    as_of_date: str | None = None,
    limit: int = 200,
) -> dict[str, Any]:
    n = max(1, min(2000, int(limit)))
    return _svc(request).get_meta_ranker_intents_latest(
        tenant_id=tenant_id,
        as_of_date=as_of_date,
        limit=n,
    )


@router.get("/experiments/meta-ranker/intents/replay")
def api_experiments_meta_ranker_intents_replay(
    request: Request,
    tenant_id: str = "default",
    as_of_date: str | None = None,
    limit: int = 200,
) -> dict[str, Any]:
    n = max(1, min(2000, int(limit)))
    return _svc(request).get_meta_ranker_intent_replay(
        tenant_id=tenant_id,
        as_of_date=as_of_date,
        limit=n,
    )


@router.get("/experiments/meta-ranker/promotion-readiness")
def api_experiments_meta_ranker_promotion_readiness(
    request: Request,
    tenant_id: str = "default",
    experiment_key: str = "ml_meta_ranker_v1",
) -> dict[str, Any]:
    return _svc(request).get_meta_ranker_promotion_readiness(
        tenant_id=tenant_id,
        experiment_key=experiment_key,
    )


@router.get("/experiments/meta-ranker/alt-data/coverage")
def api_experiments_meta_ranker_alt_data_coverage(
    request: Request,
    tenant_id: str = "default",
    as_of_date: str | None = None,
    source: str | None = None,
    limit: int = 30,
) -> dict[str, Any]:
    n = max(1, min(365, int(limit)))
    return _svc(request).get_meta_ranker_alt_data_coverage(
        tenant_id=tenant_id,
        as_of_date=as_of_date,
        source=source,
        limit=n,
    )


@router.get("/experiments/meta-ranker/strategy-queue-share")
def api_experiments_meta_ranker_strategy_queue_share(
    request: Request,
    tenant_id: str = "default",
    as_of_date: str | None = None,
    status: str = "pending",
    limit: int = 50,
) -> dict[str, Any]:
    n = max(1, min(500, int(limit)))
    return _svc(request).get_meta_ranker_strategy_queue_share(
        tenant_id=tenant_id,
        as_of_date=as_of_date,
        status=status,
        limit=n,
    )


@router.get("/consensus/signals")
def api_consensus_signals(
    request: Request,
    tenant_id: str = "default",
    limit: int = 50,
    min_p_final: float | None = None,
    ticker: str | None = None,
) -> dict[str, Any]:
    n = max(1, min(500, limit))
    return get_consensus_signals(
        _svc(request).store.conn,
        tenant_id=tenant_id,
        limit=n,
        min_p_final=min_p_final,
        ticker=ticker,
    )


@router.get("/ticker/{symbol}/attribution")
def api_ticker_attribution(
    request: Request, symbol: str, tenant_id: str = "default", limit: int = 20
) -> dict[str, Any]:
    n = max(1, min(200, limit))
    return get_ticker_attribution(_svc(request).store.conn, tenant_id=tenant_id, symbol=symbol, limit=n)


@router.get("/ticker/{symbol}/accuracy")
def api_ticker_accuracy(request: Request, symbol: str, tenant_id: str = "default") -> dict[str, Any]:
    return get_ticker_accuracy(_svc(request).store.conn, tenant_id=tenant_id, symbol=symbol)


@router.get("/system/heartbeat")
def api_system_heartbeat(request: Request, tenant_id: str = "default", limit: int = 200) -> dict[str, Any]:
    n = max(1, min(1000, limit))
    return get_system_heartbeat(_svc(request).store.conn, tenant_id=tenant_id, limit=n)


# The legacy health endpoints score the retired daily pipeline (rankings, consensus, profiles, ML features),
# so they report FAIL while every lifecycle stage succeeds. Their values are unchanged (legacy rankings
# still read them); the response now says what they measure and where engine health is reported.
LEGACY_HEALTH_NOTE: dict[str, Any] = {
    "deprecated": True,
    "scope": "legacy_pipeline",
    "superseded_by": "/api/sessions/latest",
    "note": "Measures the retired daily pipeline, not the research lifecycle. Use /api/sessions/latest for engine health.",
}


@router.get("/system/data-health")
def api_system_data_health(request: Request, tenant_id: str = "default") -> dict[str, Any]:
    """Legacy pipeline data health. Superseded by the session record (/api/sessions/latest)."""
    return {**build_data_health_compact(_svc(request).store.conn, tenant_id=tenant_id), **LEGACY_HEALTH_NOTE}


@router.get("/predictions/runs/latest")
def api_prediction_runs_latest(
    request: Request, tenant_id: str = "default", timeframe: str | None = None
) -> dict[str, Any]:
    out = get_prediction_run_latest(_svc(request).store.conn, tenant_id=tenant_id, timeframe=timeframe)
    if out is None:
        raise HTTPException(status_code=404, detail="no prediction runs")
    return {**out, **LEGACY_HEALTH_NOTE}


@router.get("/predictions/benchmarks/matched")
def api_matched_prediction_benchmark(
    request: Request, ml_strategy_id: str, rules_strategy_id: str,
    tenant_id: str = "default", horizon: str | None = None, limit: int = 10000
) -> dict[str, Any]:
    if not ml_strategy_id or not rules_strategy_id or ml_strategy_id == rules_strategy_id:
        raise HTTPException(status_code=422, detail="two different strategy IDs are required")
    return compare_prediction_strategies(
        _svc(request).store.conn, tenant_id=tenant_id,
        ml_strategy_id=ml_strategy_id, rules_strategy_id=rules_strategy_id,
        horizon=horizon, max_recent_rows=limit,
    )


@router.get("/predictions/scoreboard")
def api_prediction_scoreboard(request: Request, tenant_id: str = "default", ticker: str | None = None, horizon: str | None = None, limit: int = 5000) -> dict[str, Any]:
    return prediction_scoreboard(_svc(request).store.conn, tenant_id=tenant_id, ticker=ticker, horizon=horizon, limit=limit)


@router.get("/predictions/{prediction_id}/trace")
def api_prediction_trace(
    request: Request, prediction_id: str, tenant_id: str = "default"
) -> dict[str, Any]:
    """Versioned stored prediction evidence, for capture by a bot decision writer."""
    out = build_prediction_trace(
        _svc(request).store.conn, tenant_id=tenant_id, prediction_id=prediction_id
    )
    if out is None:
        raise HTTPException(status_code=404, detail="prediction not found")
    return out


@router.get("/predictions/{prediction_id}/evidence")
def api_prediction_evidence(request: Request, prediction_id: str, tenant_id: str = "default") -> dict[str, Any]:
    out = prediction_evidence(_svc(request).store.conn, tenant_id=tenant_id, prediction_id=prediction_id)
    if out is None:
        raise HTTPException(status_code=404, detail="prediction not found")
    return out


@router.get("/predictions/{prediction_id}/context")
def api_prediction_context(request: Request, prediction_id: str, tenant_id: str = "default") -> dict[str, Any]:
    out = get_prediction_context(_svc(request).store.conn, tenant_id=tenant_id, prediction_id=prediction_id)
    if out is None:
        raise HTTPException(status_code=404, detail="prediction not found")
    return out


@router.get("/engine/calendar")
def api_engine_calendar(
    request: Request,
    tenant_id: str = "default",
    month: str | None = None,
    limit: int = 50,
    distribution: str = "actual",
    min_days: int = 12,
) -> dict[str, Any]:
    dist = str(distribution).strip().lower()
    if dist not in {"actual", "uniform"}:
        raise HTTPException(status_code=400, detail="invalid distribution; use actual or uniform")
    current_month = datetime.utcnow().strftime("%Y-%m")
    requested_month = str(month).strip() if month is not None else current_month
    adjusted = requested_month != current_month
    out = get_engine_calendar(
        _svc(request).store.conn,
        tenant_id=tenant_id,
        month=current_month,
        limit=limit,
        distribution=dist,
        min_days=min_days,
    )
    out["requestedMonth"] = requested_month
    out["servedMonth"] = current_month
    out["requestAdjustedToCurrentMonth"] = adjusted
    return out


def _recommendation_metadata(conn: Any, tenant_id: str) -> dict[str, Any]:
    quality = recommendation_quality(conn, tenant_id=tenant_id)
    tier = "full" if quality["actionable"] else "suppressed"
    return {
        "contractVersion": "2.0",
        "qualityStatus": quality,
        "suppressionReasons": quality["suppressionReasons"],
        "intelligenceConfidenceTier": tier,
        "pipelineSignals": quality["pipelineSignals"],
        "consumerExperience": {
            **product_labels_for_tier(tier),
            "message": "" if quality["actionable"] else "Research only; actionable recommendations unavailable.",
        },
    }


@router.get("/recommendations/latest")
def api_recommendations_latest(
    request: Request,
    limit: int = 10,
    mode: str = "balanced",
    preference: str = "absolute",
    tenant_id: str = "default",
) -> dict[str, Any]:
    try:
        mode_key = parse_mode(mode)
        pref_key = parse_best_preference(preference)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    n = max(1, min(100, limit))
    conn = _svc(request).store.conn
    rows = get_recommendations_latest(
        conn,
        tenant_id=tenant_id,
        mode=mode_key,
        preference=pref_key,
        limit=n,
    )
    return {
        "tenant_id": tenant_id, "mode": mode_key, "selectionPreference": pref_key,
        **_recommendation_metadata(conn, tenant_id), "recommendations": rows,
        "actionableCount": sum(r["actionable"] for r in rows),
    }


@router.get("/recommendations/best")
def api_recommendations_best(
    request: Request,
    mode: str = "balanced",
    preference: str = "absolute",
    tenant_id: str = "default",
) -> dict[str, Any]:
    try:
        mode_key = parse_mode(mode)
        pref_key = parse_best_preference(preference)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    conn = _svc(request).store.conn
    metadata = _recommendation_metadata(conn, tenant_id)
    if not metadata["qualityStatus"]["actionable"]:
        raise HTTPException(status_code=503, detail={
            "status": "limited_mode", "reason": "recommendations_suppressed",
            "retryHint": "Run pipeline", **metadata,
        })
    row = get_recommendation_best(
        conn,
        tenant_id=tenant_id,
        mode=mode_key,
        preference=pref_key,
    )
    if row is None:
        raise HTTPException(status_code=503, detail={
            **metadata, "status": "limited_mode", "reason": "no_eligible_recommendation",
            "suppressionReasons": ["NO_ELIGIBLE_RECOMMENDATION"],
            "qualityStatus": {**metadata["qualityStatus"], "status": "suppressed",
                              "actionable": False, "suppressionReasons": ["NO_ELIGIBLE_RECOMMENDATION"]},
            "intelligenceConfidenceTier": "suppressed",
            "consumerExperience": {**product_labels_for_tier("suppressed"),
                                   "message": "No eligible actionable recommendation."},
        })
    return {**metadata, **row}


@router.get("/recommendations/{ticker}")
def api_recommendations_ticker(
    request: Request,
    ticker: str,
    mode: str = "balanced",
    tenant_id: str = "default",
) -> dict[str, Any]:
    try:
        mode_key = parse_mode(mode)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    sym = normalize_ticker(ticker)
    row = get_recommendation_for_ticker(
        _svc(request).store.conn, tenant_id=tenant_id, mode=mode_key, ticker=sym
    )
    if row is None:
        return {
            **_recommendation_metadata(_svc(request).store.conn, tenant_id),
            "found": False,
            "actionable": False,
            "ticker": sym,
            "tenant_id": tenant_id,
            "mode": mode_key,
            "message": "no recommendation for ticker",
        }
    return {
        **_recommendation_metadata(_svc(request).store.conn, tenant_id), "found": True, **row,
        "intelligenceConfidenceTier": "full" if row["actionable"] else "suppressed",
        "consumerExperience": {
            **product_labels_for_tier("full" if row["actionable"] else "suppressed"),
            "message": "" if row["actionable"] else "Research only; actionable recommendations unavailable.",
        },
    }


@router.get("/recommendations/under/{price_cap}")
def api_recommendations_under_price(
    request: Request,
    price_cap: float,
    limit: int = 10,
    mode: str = "balanced",
    preference: str = "long_only",
    tenant_id: str = "default",
) -> dict[str, Any]:
    if not math.isfinite(price_cap) or price_cap <= 0:
        raise HTTPException(status_code=400, detail="price_cap must be > 0")
    try:
        mode_key = parse_mode(mode)
        pref_key = parse_best_preference(preference)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    n = max(1, min(100, limit))
    rows = get_recommendations_under_price(
        _svc(request).store.conn,
        tenant_id=tenant_id,
        mode=mode_key,
        price_cap=float(price_cap),
        preference=pref_key,
        limit=n,
    )
    return {
        "tenant_id": tenant_id,
        "mode": mode_key,
        "selectionPreference": pref_key,
        "priceCap": float(price_cap),
        **_recommendation_metadata(_svc(request).store.conn, tenant_id),
        "recommendations": rows,
        "actionableCount": sum(r["actionable"] for r in rows),
    }


@router.post("/pipeline/run")
def api_pipeline_run(request: Request, background: bool = True, trigger: str = "api") -> dict[str, Any]:
    """Trigger the daily pipeline: fail-closed preflight + single-writer flock on the data volume.

    Skips (and records why) when disabled, short on storage, or already running.
    """
    import os

    from app.jobs import pipeline_control

    db_file = os.environ.get("ALPHA_DB_PATH", "data/alpha.db")
    return pipeline_control.start_guarded(db_file, trigger=trigger[:40], background=background)


@router.get("/pipeline/status")
def api_pipeline_status(request: Request) -> dict[str, Any]:
    """Persistent last-run status, lock state, and whether a run would be allowed now."""
    import os

    from app.jobs import pipeline_control

    return pipeline_control.summary(os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))


@router.get("/pipeline/scheduler")
def api_pipeline_scheduler(request: Request) -> dict[str, Any]:
    """Scheduler configuration and status."""
    import os

    from app.jobs.scheduler import get_scheduler

    db_file = os.environ.get("ALPHA_DB_PATH", "data/alpha.db")
    return get_scheduler(db_path=db_file).status()


# ── Research publication (P0: local-first research, Railway-published evidence) ──

def _db_file() -> str:
    import os

    return os.environ.get("ALPHA_DB_PATH", "data/alpha.db")


def _write_conn():
    import sqlite3

    return sqlite3.connect(_db_file(), timeout=30, isolation_level=None)


_MAX_WORKER_BODY_BYTES = 1024 * 1024  # 1 MiB


async def _verify_worker(request: Request) -> tuple[str, bytes]:
    from app.research_publication.contract import verify_request

    cl_raw = request.headers.get("content-length")
    if cl_raw is not None:
        try:
            if int(cl_raw) > _MAX_WORKER_BODY_BYTES:
                raise HTTPException(status_code=413, detail={"error": "payload_too_large"})
        except ValueError:
            raise HTTPException(status_code=400, detail={"error": "invalid_content_length"})

    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > _MAX_WORKER_BODY_BYTES:
            raise HTTPException(status_code=413, detail={"error": "payload_too_large"})
        chunks.append(chunk)
    body = b"".join(chunks)

    path_qs = request.url.path + (f"?{request.url.query}" if request.url.query else "")
    is_mutating = request.method.upper() in ("POST", "PUT", "DELETE", "PATCH")
    ok, reason, key_id = verify_request(
        request.method,
        path_qs,
        {k.lower(): v for k, v in request.headers.items()},
        body,
        reject_replay=is_mutating,
    )
    if not ok:
        raise HTTPException(status_code=401, detail={"error": "unauthorized", "reason": reason})
    return str(key_id), body


@router.get("/sync/bars")
async def api_sync_bars(request: Request, tickers: str | None = None, sessions: int = 604) -> dict[str, Any]:
    """Full-window daily bars for the live universe (bar-sync/v1). Ed25519-signed workers only."""
    from app.research_publication.service import sync_payload

    await _verify_worker(request)
    if not 1 <= sessions <= 800:
        raise HTTPException(status_code=422, detail="sessions must be 1..800")
    wanted = [t.strip().upper() for t in tickers.split(",")] if tickers else None
    conn = _write_conn()
    try:
        return sync_payload(conn, wanted, sessions)
    finally:
        conn.close()


@router.post("/research/publications")
async def api_publish_research(request: Request):
    """Signed, immutable research publication. Railway re-derives every claim before storing."""
    from fastapi.responses import JSONResponse

    from app.research_publication.service import publish

    key_id, body = await _verify_worker(request)
    conn = _write_conn()
    try:
        status, out = publish(conn, body, key_id=key_id)
    finally:
        conn.close()
    return JSONResponse(status_code=status, content=out)


@router.get("/research/publications/{publication_id}")
def api_research_publication(request: Request, publication_id: str) -> dict[str, Any]:
    from app.research_publication.service import publication_record

    out = publication_record(_svc(request).store.conn, publication_id)
    if out is None:
        raise HTTPException(status_code=404, detail="publication not found")
    return out


@router.get("/research/latest")
def api_research_latest(
    request: Request, ticker: str, tenant_id: str = "default", mode: str = "live", session: str | None = None
) -> dict[str, Any]:
    """Bot locator: this ticker's prediction in the latest accepted publication, with run gates.
    mode=historical_replay (optionally &session=YYYY-MM-DD) selects labelled replay publications."""
    from app.research_publication.service import MODES, latest_for_ticker

    if tenant_id != "default" or mode not in MODES:
        raise HTTPException(status_code=422, detail="unsupported tenant or mode")
    return latest_for_ticker(_svc(request).store.conn, ticker, mode=mode, session=session)


@router.get("/research/knowledge")
def api_research_knowledge(
    request: Request,
    as_of: str | None = None,
    category: str | None = None,
    status: str | None = None,
    tenant_id: str = "default",
) -> dict[str, Any]:
    """Canonical Research Knowledge Registry (alpha-engine-research-knowledge/v1). Read-only."""
    from app.research.knowledge_registry import build_knowledge_registry

    if tenant_id != "default":
        raise HTTPException(status_code=422, detail="unsupported tenant")
    try:
        return build_knowledge_registry(
            _svc(request).store.conn,
            tenant_id=tenant_id,
            as_of_session=as_of,
            category=category,
            status=status,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/discoveries")
def api_research_discoveries(
    category: str | None = None,
    verdict: str | None = None,
    lane: str | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    """Empirical pre-holdout discovery scan across volatility, sector, economic,
    cross-asset, and stock-panel hypotheses (contract alpha-engine-research-discoveries/v1)."""
    from app.research.discovery_engine import load_discoveries

    try:
        return load_discoveries(category=category, verdict=verdict, lane=lane, limit=limit)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/horizons")
def api_research_horizons(
    horizon: int | None = None,
    asset_class: str | None = None,
    entity: str | None = None,
) -> dict[str, Any]:
    """Multi-Horizon empirical scaling, range calibration, and distributional analysis
    across daily (1s), weekly (5s), monthly (21s), quarterly (63s), semi-annual (126s),
    and annual (252s) horizons."""
    from app.research.multi_horizon import load_multi_horizon

    try:
        return load_multi_horizon(horizon=horizon, asset_class=asset_class, entity=entity)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/refresh-status")
def api_research_refresh_status() -> dict[str, Any]:
    """Read-only status, watermarks, and SHA-256 inventory from incremental research refresh
    (contract alpha-engine-refresh-status/v1)."""
    from app.research.incremental_refresh import load_refresh_status

    return load_refresh_status()


@router.get("/research/contradictions")
def api_research_contradictions(
    kind: str | None = None,
    status: str | None = None,
    q: str | None = None,
) -> dict[str, Any]:
    """Empirical contradictions, methodological disagreements, and regime divergences
    (contract alpha-engine-contradictions/v1)."""
    from app.research.contradictions import load_contradictions

    return load_contradictions(kind=kind, status=status, q=q)


@router.get("/research/syntheses")
def api_research_syntheses() -> dict[str, Any]:
    """Plain-language scientific synthesis publications connecting multiple experiments
    (contract alpha-engine-research-syntheses/v1)."""
    from app.research.syntheses import load_syntheses

    return load_syntheses()


@router.get("/research/syntheses/{synthesis_id}")
def api_research_synthesis_detail(synthesis_id: str) -> dict[str, Any]:
    """Single Research Synthesis Publication with linked records and limitations
    (contract alpha-engine-research-syntheses/v1)."""
    from app.research.syntheses import get_synthesis

    out = get_synthesis(synthesis_id)
    if out is None:
        raise HTTPException(status_code=404, detail="synthesis not found")
    return out


@router.get("/securities")
def api_securities(
    request: Request, scope: str = "registry", kind: str | None = None, listed: bool | None = None,
    monitored: bool | None = None, q: str | None = None, limit: int = 200, offset: int = 0,
) -> dict[str, Any]:
    """alpha-engine-securities/v1: canonical identity and per-security coverage. ``scope=observed`` adds every
    symbol with stored bars. Directory listing, monitoring and (Trading Platform) tradability are independent."""
    from app.securities.registry import KINDS, list_securities

    if scope not in ("registry", "observed"):
        raise HTTPException(status_code=422, detail="scope must be registry or observed")
    if kind is not None and kind not in KINDS:
        raise HTTPException(status_code=422, detail=f"kind must be one of {list(KINDS)}")
    return list_securities(_svc(request).store.conn, scope=scope, kind=kind, listed=listed, monitored=monitored,
                           q=q, limit=max(1, min(int(limit), 1000)), offset=max(0, int(offset)))


@router.get("/securities/{symbol}")
def api_security(request: Request, symbol: str) -> dict[str, Any]:
    """One security by any spelling (aliases such as BRK.B or BRKB resolve to BRK-B)."""
    from app.securities.registry import get_security

    rec = get_security(_svc(request).store.conn, symbol)
    if rec is None:
        raise HTTPException(status_code=404, detail=f"unknown security {symbol}")
    return rec


@router.get("/research/stocks")
def api_research_stocks(request: Request) -> dict[str, Any]:
    """Directory of covered companies combining SEC fundamentals, sector peers, and live price ranges
    (contract alpha-engine-stock-directory/v1)."""
    from app.research.stock_dossier import list_stock_directory

    return list_stock_directory(_svc(request).store.conn)


@router.get("/research/stocks/{ticker}/dossier")
def api_research_stock_dossier(request: Request, ticker: str, as_of: str | None = None) -> dict[str, Any]:
    """Comprehensive single-stock evidence dossier combining SEC financials, sector percentiles,
    price uncertainty, historical analogs, and connected research (alpha-engine-stock-dossier/v1)."""
    from app.research.stock_dossier import build_stock_dossier

    try:
        out = build_stock_dossier(_svc(request).store.conn, ticker, as_of=as_of)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if out is None:
        raise HTTPException(status_code=404, detail="stock dossier not found")
    return out


@router.get("/research/fundamentals")
def api_research_fundamentals(
    ticker: str | None = None,
    sector: str | None = None,
    as_of: str | None = None,
    include_history: bool = False,
) -> dict[str, Any]:
    """Point-in-time SEC EDGAR GAAP fundamentals and pre-holdout post-filing studies
    indexed strictly by SEC `filed` date (contract alpha-engine-fundamental-intelligence/v1)."""
    from app.research.fundamentals import load_fundamentals

    try:
        return load_fundamentals(ticker=ticker, sector=sector, as_of=as_of, include_history=include_history)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/industries")
def api_research_industries(
    sector: str | None = None,
    tickers: str | None = None,
    limit: int = 200,
) -> dict[str, Any]:
    """Comparative company & sector research built from point-in-time SEC EDGAR filings
    and pre-holdout post-filing behavior (contract alpha-engine-industry-research/v1)."""
    from app.research.industry_research import load_industries

    try:
        return load_industries(sector=sector, tickers=tickers, limit=limit)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/macro")
def api_research_macro(
    regime_type: str | None = None,
    asset: str | None = None,
    horizon: int | None = None,
) -> dict[str, Any]:
    """Point-in-time ALFRED macroeconomic regimes & cross-asset factor sensitivities
    strictly before holdout (contract alpha-engine-macro-intelligence/v1)."""
    from app.research.macro_intelligence import load_macro_intelligence

    try:
        return load_macro_intelligence(regime_type=regime_type, asset=asset, horizon=horizon)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/graph")
def api_research_graph(
    request: Request,
    node_type: str | None = None,
    focus_node: str | None = None,
    family: str | None = None,
    status: str | None = None,
    depth: int = 1,
) -> dict[str, Any]:
    """Scientific Knowledge Graph linking hypotheses, datasets, experiments,
    findings, discoveries, and open questions (contract alpha-engine-scientific-knowledge-graph/v1)."""
    from app.research.knowledge_graph import build_knowledge_graph

    try:
        return build_knowledge_graph(
            _svc(request).store.conn,
            node_type=node_type,
            focus_node=focus_node,
            family=family,
            status=status,
            depth=depth,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/analogs")
def api_research_analogs(
    request: Request,
    ticker: str = "SPY",
    as_of: str | None = None,
    horizon: int = 21,
    top_k: int = 20,
    mode: str = "ticker",
) -> dict[str, Any]:
    """Point-in-time Historical Analog Intelligence (contract alpha-engine-historical-analogs/v1).
    Searches pre-holdout episodes thinned by >= max(21, horizon) sessions."""
    from app.research.analogs import find_historical_analogs

    try:
        return find_historical_analogs(
            _svc(request).store.conn,
            ticker=ticker,
            as_of=as_of,
            horizon=horizon,
            top_k=top_k,
            mode=mode,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/library")
def api_research_library(
    request: Request,
    q: str | None = None,
    category: str | None = None,
    status: str | None = None,
    dataset: str | None = None,
    lane: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> dict[str, Any]:
    """Unified searchable Research Library spanning published, negative, inconclusive,
    commissioned, and open records (contract alpha-engine-research-library/v1)."""
    from app.research.library_service import search_research_library

    try:
        return search_research_library(
            _svc(request).store.conn,
            q=q,
            category=category,
            status=status,
            dataset=dataset,
            lane=lane,
            limit=limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/records/{record_id}")
def api_research_record_detail(request: Request, record_id: str) -> dict[str, Any]:
    """Unified scientific dossier & 1-hop knowledge graph context for a single research record
    (contract alpha-engine-research-record/v1)."""
    from app.research.library_service import get_research_record

    out = get_research_record(_svc(request).store.conn, record_id)
    if out is None:
        raise HTTPException(status_code=404, detail="research record not found")
    return out


@router.get("/research/evaluation")
def api_research_evaluation(request: Request) -> dict[str, Any]:
    """Aggregate independent calibration, benchmark comparisons, dispersion base rates, and
    check-grading rubric (contract alpha-engine-research-evaluation/v1)."""
    from app.research.library_service import build_research_evaluation

    return build_research_evaluation(_svc(request).store.conn)


@router.post("/research/grade-checks")
async def api_research_grade_checks(request: Request) -> dict[str, Any]:
    """Stateless expectation check grading over canonical session bars and NYSE calendar
    (contract alpha-engine-check-grades/v1). Never writes to the database or accesses holdout data."""
    from app.research.check_grading import CheckGradingInputError, grade_checks

    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=422, detail="invalid_json_body") from exc
    try:
        return grade_checks(_svc(request).store.conn, payload)
    except CheckGradingInputError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/research/experiments/requests")
async def api_commissioned_experiment_submit(request: Request):
    """Pre-register and enqueue a bounded experiment request (alpha-engine-experiment-request/v1).
    Screen/full stages only; holdout is strictly forbidden."""
    from fastapi.responses import JSONResponse

    from app.research.commissioned_lab import CommissionedLabError, QuotaExceededError, submit_request

    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=422, detail="invalid_json_body") from exc
    conn = _write_conn()
    try:
        status, out = submit_request(conn, payload)
    except QuotaExceededError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except CommissionedLabError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    finally:
        conn.close()
    return JSONResponse(status_code=status, content=out)


@router.get("/research/experiments/requests")
def api_commissioned_experiments_list(
    request: Request,
    status: str | None = None,
    agent: str | None = None,
    family: str | None = None,
    lane: str | None = None,
    limit: int = 50,
) -> dict[str, Any]:
    """List pre-registered commissioned experiments and published result summaries (read-only)."""
    from app.research.commissioned_lab import CommissionedLabError, list_requests

    try:
        return list_requests(_svc(request).store.conn, status=status, agent=agent, family=family, lane=lane, limit=limit)
    except CommissionedLabError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/research/experiments/requests/{request_id}")
def api_commissioned_experiment_detail(request: Request, request_id: str) -> dict[str, Any]:
    """Fetch one pre-registered commissioned experiment and its signed result if published."""
    from app.research.commissioned_lab import get_request

    out = get_request(_svc(request).store.conn, request_id)
    if out is None:
        raise HTTPException(status_code=404, detail="experiment request not found")
    return out


@router.post("/research/experiments/worker/claim")
async def api_commissioned_worker_claim(request: Request) -> dict[str, Any]:
    """Ed25519-signed worker claim of the next queued commissioned experiment."""
    from app.research.commissioned_lab import CommissionedLabError, claim_next_request

    key_id, body = await _verify_worker(request)
    try:
        import json

        payload = json.loads(body.decode("utf-8")) if body else {}
    except Exception as exc:
        raise HTTPException(status_code=422, detail="invalid_json_body") from exc
    conn = _write_conn()
    try:
        return claim_next_request(conn, payload, key_id=key_id)
    except CommissionedLabError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    finally:
        conn.close()


@router.post("/research/experiments/worker/results")
async def api_commissioned_worker_publish_result(request: Request):
    """Ed25519-signed publication of a local worker lab result matching its pre-registered request."""
    import json
    from fastapi.responses import JSONResponse

    from app.research.commissioned_lab import CommissionedLabError, publish_result

    key_id, body = await _verify_worker(request)
    try:
        payload = json.loads(body.decode("utf-8"))
    except Exception as exc:
        raise HTTPException(status_code=422, detail="invalid_json_body") from exc
    conn = _write_conn()
    try:
        status, out = publish_result(conn, payload, key_id=key_id)
    except CommissionedLabError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    finally:
        conn.close()
    return JSONResponse(status_code=status, content=out)


@router.get("/market/daily-bars")
def api_market_daily_bars(request: Request, ticker: str, start: str, end: str) -> dict[str, Any]:
    """Clean daily session bars [date, open, high, low, close, volume] for a live-universe ticker
    over [start, end] (at most 6 years), with the bars-sync fingerprint. Session rows only — the
    same reader research uses (no intraday/mock rows, one canonical row per date). Prices are as
    stored: consumers must validate continuity (splits) themselves."""
    from datetime import date as _date

    from app.research_publication.contract import bars_fingerprint
    from app.research_publication.live_universe import live_universe
    from app.research_publication.service import load_bars

    t = str(ticker).strip().upper()
    if t not in live_universe():
        raise HTTPException(status_code=404, detail="ticker not in live universe")
    try:
        s, e = _date.fromisoformat(start), _date.fromisoformat(end)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="start/end must be YYYY-MM-DD") from exc
    if s > e or (e - s).days > 366 * 6:
        raise HTTPException(status_code=422, detail="range must be ascending and at most 6 years")
    bars = [b for b in load_bars(_svc(request).store.conn, [t], 1600, until=e.isoformat())[t] if b[0] >= s.isoformat()]
    from app.market_data.simulation_observations import read_range
    observations = read_range(_svc(request).store.conn, t, start, end)
    return {"ticker": t, "timeframe": "1d", "start": start, "end": end, "bars": bars,
            "simulationObservations": observations,
            "sha256": bars_fingerprint(bars), "source": "alpha-engine price_bars (session bars)"}


@router.post("/portfolio/risk")
async def api_portfolio_risk(request: Request) -> dict[str, Any]:
    """Portfolio risk for one request (contract alpha-engine-portfolio-risk/v1). Positions are never stored or
    logged; validation errors never echo them."""
    from app.internal_read_v1.portfolio_risk import PortfolioInputError, build_portfolio_risk, validate

    try:
        body = await request.json()
    except ValueError:
        raise HTTPException(status_code=422, detail="body must be JSON") from None
    if not isinstance(body, dict) or set(body) - {"positions", "session"}:
        raise HTTPException(status_code=422, detail="body is {positions, session?}")
    try:
        positions, session = validate(body.get("positions"), body.get("session"))
        return build_portfolio_risk(_svc(request).store.conn, positions, session)
    except PortfolioInputError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from None


@router.get("/market/research-context")
def api_market_research_context(request: Request, ticker: str, session: str) -> dict[str, Any]:
    from datetime import date
    from app.internal_read_v1.market_research import build_market_research
    from app.research_publication.live_universe import live_universe

    symbol = ticker.strip().upper()
    conn = _svc(request).store.conn
    if symbol not in live_universe() and not _has_range_forecasts(conn, symbol):
        raise HTTPException(status_code=404, detail="ticker not in the live universe or the forecast universe")
    try:
        if date.fromisoformat(session).isoformat() != session:
            raise ValueError("noncanonical session")
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="session must be YYYY-MM-DD") from exc
    return build_market_research(conn, ticker=symbol, session=session)


def _has_range_forecasts(conn, symbol: str) -> bool:
    """Active-universe tickers with price_range/v2 forecasts (the ranges stage forecasts the active tier only)."""
    import sqlite3

    from app.core.active_universe import get_active_universe_tickers
    from app.forecast.price_range import METHOD
    from app.internal_read_v1.research_console.common import fetch_one, table_present

    if not table_present(conn, "price_range_forecasts"):
        return False
    if not fetch_one(conn, "SELECT 1 AS x FROM price_range_forecasts WHERE ticker = ? AND method = ? LIMIT 1",
                     (symbol, METHOD)):
        return False
    try:
        return symbol in set(get_active_universe_tickers(sqlite_conn=conn))
    except sqlite3.Error:
        return False


@router.get("/market/simulation-observation")
def api_simulation_observation(request: Request, ticker: str, session: str) -> dict[str, Any]:
    """Exact, immutable execution evidence. Missing provenance is unavailable."""
    from datetime import date
    from app.market_data.simulation_observations import read
    from app.research_publication.live_universe import live_universe

    symbol = ticker.strip().upper()
    try:
        if date.fromisoformat(session).isoformat() != session:
            raise ValueError("noncanonical date")
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="session must be YYYY-MM-DD") from exc
    if symbol not in live_universe():
        raise HTTPException(status_code=404, detail="ticker not in live universe")
    evidence = read(_svc(request).store.conn, symbol, session)
    if evidence is None:
        raise HTTPException(status_code=404, detail="verified simulation observation unavailable")
    return evidence


@router.get("/market/session-close")
def api_market_session_close(request: Request, ticker: str, session: str | None = None) -> dict[str, Any]:
    """Daily close of one session (latest by default) for a live-universe ticker.

    Used by TradeLoom's historical-replay simulator: fills are labelled replays of this
    session's close, never broker executions. Daily bars only (no intraday fallback).
    """
    from datetime import date as _date

    from app.research_publication.live_universe import live_universe

    t = str(ticker).strip().upper()
    if t not in live_universe():
        raise HTTPException(status_code=404, detail="ticker not in live universe")
    bound = "9999-12-31"
    if session:
        try:
            bound = _date.fromisoformat(session).isoformat()
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="session must be YYYY-MM-DD") from exc
    from app.research_publication.service import load_bars

    bars = load_bars(_svc(request).store.conn, [t], 21, until=bound)[t]
    if not bars:
        raise HTTPException(status_code=404, detail="no daily bar")
    last = bars[-1]
    prior = [b[5] for b in bars[:-1] if b[5] and b[5] > 0][-20:]
    return {
        "ticker": t, "session": last[0], "open": last[1], "close": last[4], "volume": last[5] or None,
        # Average of the 20 sessions before this one (liquidity context for risk checks).
        "avgVolume20": round(sum(prior) / len(prior), 2) if prior else None,
        "timeframe": "1d", "source": "alpha-engine price_bars",
    }



# ── Research data contract (research-data/v1): read-only inventory + paginated rows ──

_RESEARCH_DATA_RESERVED = {"from", "to", "evidence", "limit", "cursor", "include_heavy"}


def _research_data_call(fn):
    from app.internal_read_v1.research_data import ResearchDataError, open_readonly

    try:
        conn = open_readonly()
    except ResearchDataError as exc:
        raise HTTPException(status_code=exc.status, detail=str(exc)) from exc
    try:
        return fn(conn)
    except ResearchDataError as exc:
        raise HTTPException(status_code=exc.status, detail=str(exc)) from exc
    finally:
        conn.close()


@router.get("/research-data/catalog")
def api_research_data_catalog() -> dict[str, Any]:
    """Declared research tables: filters, keyset order, heavy columns, evidence classification."""
    from app.internal_read_v1.research_data import describe_catalog

    return describe_catalog()


@router.get("/research-data/inventory")
def api_research_data_inventory() -> dict[str, Any]:
    """Row counts, date ranges, tenants and backtest/forward/replay split per research table (cached 5 min)."""
    from app.internal_read_v1.research_data import build_inventory

    return _research_data_call(build_inventory)


@router.get("/research-data/processes")
def api_research_data_processes() -> dict[str, Any]:
    """Price refresh, pipeline, publisher, cutover and storage status."""
    from app.internal_read_v1.research_data import ResearchDataError, build_process_status, open_readonly

    try:
        conn = open_readonly()
    except ResearchDataError:
        conn = None
    try:
        return build_process_status(conn)
    finally:
        if conn is not None:
            conn.close()


@router.get("/research-data/tables/{table}")
def api_research_data_rows(
    request: Request,
    table: str,
    limit: int = 100,
    cursor: str | None = None,
    evidence: str | None = None,
    include_heavy: bool = False,
) -> dict[str, Any]:
    """Keyset-paginated rows (newest first). Filters are exact-match query params declared per table;
    `from`/`to` bound the table's date column (inclusive)."""
    from app.internal_read_v1.research_data import query_rows

    qp = request.query_params
    filters = {k: v for k, v in qp.items() if k not in _RESEARCH_DATA_RESERVED}
    return _research_data_call(lambda conn: query_rows(
        conn, table, filters=filters, date_from=qp.get("from"), date_to=qp.get("to"), evidence=evidence,
        limit=limit, cursor=cursor, include_heavy=include_heavy))


@router.get("/research-data/freshness")
def api_research_data_freshness() -> dict[str, Any]:
    """Whether each research input tier and FRED series is current (sessions behind the market reference)."""
    from app.market_data.freshness import build_report

    return _research_data_call(lambda conn: build_report(conn))


@router.get("/research-data/ml-readiness")
def api_research_data_ml_readiness(tickers: str | None = None) -> dict[str, Any]:
    """Newest passed-gate model per horizon: age vs expiration gate, and strict production feature coverage."""
    from app.internal_read_v1.research_data import db_path
    from app.ml.inference_readiness import readiness
    from app.research_publication.live_universe import live_universe

    wanted = [t.strip().upper() for t in tickers.split(",") if t.strip()][:50] if tickers else live_universe()
    return readiness(db_path(), tickers=wanted)


@router.get("/outputs")
def api_outputs(family: str | None = None, status: str | None = None) -> dict[str, Any]:
    """alpha-engine-outputs/v1: the calculation inventory (calculations vs findings, status, consumers)."""
    from app.contracts.outputs import FAMILIES, STATUSES, catalog

    if family is not None and family not in FAMILIES:
        raise HTTPException(status_code=422, detail=f"family must be one of {list(FAMILIES)}")
    if status is not None and not any(status in v for v in STATUSES.values()):
        raise HTTPException(status_code=422, detail="unknown status")
    return catalog(family=family, status=status)


def _session_db() -> str:
    return os.environ.get("ALPHA_DB_PATH", "data/alpha.db")


@router.get("/sessions")
def api_sessions(limit: int = 20, before: str | None = None) -> dict[str, Any]:
    """alpha-engine-session/v1: recorded market sessions, newest first (``before`` pages back)."""
    from app.sessions.record import list_sessions, open_ro, valid_session

    if before is not None and not valid_session(before):
        raise HTTPException(status_code=422, detail="before must be YYYY-MM-DD")
    db = _session_db()
    conn = open_ro(db)
    try:
        return list_sessions(conn, limit=max(1, min(int(limit), 120)), before=before, db=db)
    finally:
        conn.close()


@router.get("/sessions/latest")
def api_session_latest() -> dict[str, Any]:
    """The newest recorded session (the canonical engine health source)."""
    from app.sessions.record import list_sessions, open_ro, session_record

    db = _session_db()
    conn = open_ro(db)
    try:
        latest = list_sessions(conn, limit=1, db=db)["latest_session"]
        rec = session_record(conn, latest, db=db) if latest else None
    finally:
        conn.close()
    if rec is None:
        raise HTTPException(status_code=404, detail="no recorded sessions")
    return rec


@router.get("/sessions/{session}")
def api_session(session: str) -> dict[str, Any]:
    """One market session: stages, run days, calculations, evaluations, freshness, artifacts, service."""
    from app.sessions.record import open_ro, session_record, valid_session

    if not valid_session(session):
        raise HTTPException(status_code=422, detail="session must be YYYY-MM-DD")
    db = _session_db()
    conn = open_ro(db)
    try:
        rec = session_record(conn, session, db=db)
    finally:
        conn.close()
    if rec is None:
        raise HTTPException(status_code=404, detail=f"no lifecycle runs recorded for session {session}")
    return rec


@router.get("/research-data/lifecycle")
def api_research_data_lifecycle() -> dict[str, Any]:
    """Research lifecycle: latest session completion per stage, recent attempts, storage vs floor."""
    from app.internal_read_v1.research_data import db_path
    from app.jobs.research_lifecycle import report

    return report(db_path())



@router.get('/market-data/core')
def market_data_core(request: Request) -> dict[str, Any]:
    import os
    from app.market_data.coverage import core_symbols
    from app.jobs.market_data import read_status
    db_path = _svc(request).store.conn.execute('PRAGMA database_list').fetchone()[2]
    return {'symbols': core_symbols(), 'background': {
        'marketDataEnabled': os.environ.get('ALPHA_MARKET_DATA_ENABLED', '').lower() == 'true',
        'researchLifecycleEnabled': os.environ.get('ALPHA_RESEARCH_LIFECYCLE_ENABLED', '').lower() == 'true',
        'liveBarsEnabled': os.environ.get('ALPHA_LIVE_BARS_ENABLED', '').lower() == 'true',
        'lastMarketDataRun': read_status(db_path),
    }}


@router.put('/market-data/coverage')
async def market_data_coverage(request: Request) -> dict[str, Any]:
    # This service-to-service write only changes downloader coverage, never trading admission.
    # Require the key even when the read API permits insecure local reads.
    import os
    import hmac
    key = os.environ.get('INTERNAL_READ_KEY', '').strip()
    if not key or not hmac.compare_digest(request.headers.get('x-internal-key', ''), key):
        raise HTTPException(status_code=401, detail='service key required')
    from app.market_data.coverage import replace_coverage, replace_intraday_coverage, normalize_symbols
    try:
        payload = await request.json()
        symbols = normalize_symbols(payload.get('symbols'))
        intraday = payload.get('intraday_symbols')
        if intraday is not None:
            normalize_symbols(intraday)  # validate before writing anything
    except (ValueError, TypeError, AttributeError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    import sqlite3
    from starlette.concurrency import run_in_threadpool
    db_path = _svc(request).store.conn.execute('PRAGMA database_list').fetchone()[2]
    def persist():
        conn = sqlite3.connect(db_path, timeout=30)
        try:
            replace_coverage(conn, symbols)
            return replace_intraday_coverage(conn, intraday) if intraday is not None else None
        finally:
            conn.close()
    stored = await run_in_threadpool(persist)
    return {'symbols': symbols, **({'intraday_symbols': stored} if stored is not None else {})}


@router.get('/market-data/observations')
def market_data_observations(request: Request, symbols: str) -> dict[str, Any]:
    from app.market_data.coverage import observations
    wanted = symbols.split(',')
    if len(wanted) > 100:
        raise HTTPException(status_code=400, detail='maximum 100 symbols')
    try:
        return {'observations': observations(_svc(request).store.conn, wanted)}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


# ── Day-trade plans and outcomes (TradeLoom v2) ──

def _session_param(session: str | None) -> str:
    from datetime import date as _date

    from app.market_data import intraday_bars as _bars

    if not session:
        raise HTTPException(status_code=422, detail="session is required (YYYY-MM-DD)")
    try:
        if _date.fromisoformat(session).isoformat() != session:
            raise ValueError("noncanonical date")
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="session must be YYYY-MM-DD") from exc
    if session not in _bars.sessions():
        raise HTTPException(status_code=404, detail="not a trading session")
    return session


@router.get("/daytrade/dayplan")
def api_daytrade_dayplan(session: str | None = None) -> dict[str, Any]:
    """alpha-engine-dayplan/v1: the fixed practice menu for a session, frozen once published. 404 = NO_PLAN."""
    import sqlite3
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo

    from app.daytrade import dayplan as D

    s = _session_param(session)
    conn = sqlite3.connect(_db_file(), timeout=30)
    try:
        today = datetime.now(timezone.utc).astimezone(ZoneInfo("America/New_York")).date().isoformat()
        plan = D.dayplan_response(conn, s, today=today)
    finally:
        conn.close()
    if plan is None:
        raise HTTPException(status_code=404, detail="no plan published for this session")
    return plan


@router.get("/daytrade/outcomes")
def api_daytrade_outcomes(session: str | None = None) -> dict[str, Any]:
    """alpha-engine-setup-outcomes/v1: forward outcomes of a published session (empty until scored)."""
    import sqlite3

    from app.daytrade import dayplan as D

    s = _session_param(session)
    conn = sqlite3.connect(_db_file(), timeout=30)
    try:
        return D.outcomes_response(conn, s)
    finally:
        conn.close()


@router.get("/daytrade/earnings")
def api_daytrade_earnings(symbols: str | None = None) -> dict[str, Any]:
    """alpha-engine-earnings/v1: known earnings dates (date only) for universe symbols, from 3 days back."""
    import sqlite3
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo

    from app.daytrade import earnings as E
    from app.market_data.intraday_bars import UNIVERSE

    wanted = [s.strip().upper() for s in (symbols or ",".join(UNIVERSE)).split(",") if s.strip()]
    unknown = [s for s in wanted if s not in UNIVERSE]
    if unknown:
        raise HTTPException(status_code=422, detail=f"not in the day-trading universe: {','.join(unknown)}")
    today = datetime.now(timezone.utc).astimezone(ZoneInfo("America/New_York")).date().isoformat()
    conn = sqlite3.connect(_db_file(), timeout=30)
    try:
        return E.earnings_response(conn, wanted, today)
    finally:
        conn.close()


@router.get("/daytrade/status")
def api_daytrade_status() -> dict[str, Any]:
    from app.jobs.daytrade import DaytradeScheduler, read_status

    return {"enabled": DaytradeScheduler.is_enabled(), **read_status(_db_file())}
