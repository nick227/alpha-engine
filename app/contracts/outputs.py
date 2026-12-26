"""The calculation inventory: every output Alpha Engine produces, declared once (alpha-engine-outputs/v1).

Two families, never confused:

* **calculation** - repeated computation per security or per session. It has an observation time
  (``as_of_session`` or a dataset ``vintage``), can become stale, and may have application consumers.
* **finding** - the result of an experiment or completed investigation. It has a study period, stays
  historical evidence (it can be superseded, never stale), and has research consumers only.

Status separates what consumers may rely on from what is only being tried:

* calculation: ``production`` (application consumers may rely on it), ``shadow`` (computed beside
  production for comparison; never consumed), ``experimental`` (a lab method that happens to run nightly;
  research context only), ``internal`` (an intermediate no consumer reads), ``legacy`` (producer off,
  data frozen; pending verified retirement), ``retired``.
* finding: ``current`` or ``superseded``. Each finding carries its own verdict inside its artifact.

The contract specification is docs/contracts/OUTPUTS.md. Tests (tests/test_output_catalog.py) keep this
inventory honest against the API router, the lifecycle stages and the packaged research files.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass
from typing import Any

CONTRACT = "alpha-engine-outputs/v1"

FAMILIES = ("calculation", "finding")
CLASSES = {
    "calculation": ("session_calculation", "forward_evaluation", "reference_dataset"),
    "finding": ("study", "synthesis"),
}
STATUSES = {
    "calculation": ("production", "shadow", "experimental", "internal", "legacy", "retired"),
    "finding": ("current", "superseded"),
}
TIME_ANCHORS = {
    "calculation": ("as_of_session", "vintage"),
    "finding": ("study_period",),
}
# How an output is produced. Lifecycle stage names come from app.jobs.research_lifecycle.STAGE_NAMES.
SCHEDULES = (
    "lifecycle:market_data", "lifecycle:discovery", "lifecycle:predictions", "lifecycle:ranges",
    "lifecycle:evaluation", "live_bars", "intraday_bars", "daytrade", "publisher", "on_request", "research_build", "none",
)
# How a Trading Platform consumer uses an output. Only `application` uses may change a simulated decision.
USES = ("application", "research", "display", "admin")


@dataclass(frozen=True)
class Consumer:
    module: str  # trading-platform path, relative to the repo root
    use: str  # one of USES
    note: str = ""


@dataclass(frozen=True)
class Output:
    output_id: str
    family: str
    cls: str
    status: str
    title: str
    produces: str
    time_anchor: str
    schedule: str
    count_definition: str
    storage: tuple[str, ...] = ()
    endpoints: tuple[str, ...] = ()
    method: str | None = None
    evidence_kind: str | None = None  # forward | backtest, for validation outputs
    consumers: tuple[Consumer, ...] = ()
    notes: str = ""

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["class"] = d.pop("cls")
        d["consumers"] = [asdict(c) for c in self.consumers]
        d["storage"] = list(self.storage)
        d["endpoints"] = list(self.endpoints)
        return d


@dataclass(frozen=True)
class DerivedView:
    """A view assembled from outputs. Each section keeps the family and class of its source."""

    view_id: str
    title: str
    endpoints: tuple[str, ...]
    sources: tuple[str, ...]  # output_ids
    consumers: tuple[Consumer, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["endpoints"] = list(self.endpoints)
        d["sources"] = list(self.sources)
        d["consumers"] = [asdict(c) for c in self.consumers]
        return d


def _c(module: str, use: str, note: str = "") -> Consumer:
    return Consumer(module, use, note)


TP_ENGINE = "server/src/clients/engine.js"
TP_GATEWAY = "server/src/services/ai/evidence/alphaEngineEvidenceGateway.js"
TP_PUBLIC = "server/src/routes/alphaEnginePublic.js"
TP_PACK = "server/src/services/researchWorkflows/evidencePack.js"
TP_LAB = "server/src/services/researchWorkflows/labEvidence.js"

OUTPUTS: tuple[Output, ...] = (
    # ── Calculations: session ───────────────────────────────────────────────────────────────────
    Output(
        "daily_bars", "calculation", "session_calculation", "production", "Daily price bars",
        "Provider OHLCV per symbol and session, refreshed by tier (active, broad, macro).",
        "as_of_session", "lifecycle:market_data", "bars = symbols x sessions",
        storage=("price_bars",), endpoints=("/api/market/daily-bars", "/api/market-data/observations"),
        consumers=(
            _c("server/src/execution/providers/InternalSimulatorProvider.js", "application", "fills"),
            _c("server/src/services/portfolioValuationService.js", "application", "valuation"),
            _c("server/src/jobs/marketDataJob.js", "application", "LiveQuote observations every 5 min"),
            _c("server/src/services/ai/stockScreener.js", "research", "AI trader screening"),
        ),
    ),
    Output(
        "live_bars", "calculation", "session_calculation", "production", "Same-evening bars",
        "Same-evening refresh of the daily bar for the live-bars tickers.",
        "as_of_session", "live_bars", "bars written or corrected for the live-bars tickers",
        storage=("price_bars", "/data/live-bars-status.json"),
        notes="Writes into price_bars; kept separate because it runs before the lifecycle.",
    ),
    Output(
        "intraday_bars", "calculation", "session_calculation", "production", "One-minute bars (day-trading universe)",
        "Full-market (SIP) 1-minute OHLCV with VWAP and trade count for the 10-ticker day-trading universe plus "
        "CadenceDesk users' requested stocks (capped, ALPHA_INTRADAY_COVERAGE_MAX), 08:00-17:00 ET; 1-year backfill "
        "plus a nightly incremental.",
        "as_of_session", "intraday_bars", "bars = tickers x minutes inside 08:00-17:00 ET",
        storage=("intraday_bars", "intraday_research_coverage", "/data/intraday-bars-status.json"),
        method="alpaca_bars_1min_v1",
        notes="Separate table: legacy price_bars rows with timeframe 1m are test fixtures. "
              "Feeds the day-trade plans, replays and outcomes (daytrade_*).",
    ),
    Output(
        "daytrade_dayplan", "calculation", "session_calculation", "experimental", "Day-trade practice plan",
        "alpha-engine-dayplan/v1: the three v1 setups (orb, pd_reclaim, vwap_reclaim) on a fixed menu (SPY, QQQ, NVDA) "
        "for one session: windows, entry/stop/goal rules with the known levels filled in, prior-day levels and the "
        "typical day, plus each setup's backtest and forward evidence side by side and a verdict.",
        "as_of_session", "daytrade", "predictions = menu tickers x 3 setups per session",
        storage=("daytrade_dayplans", "daytrade_predictions", "/data/daytrade-status.json"),
        endpoints=("/api/daytrade/dayplan",), method="daytrade_setups/v1",
        notes="Experimental by evidence: the 2025-11..2026-12 replay found no setup with an edge after costs. Not "
              "selected by past results (owner decision 2026-12-21). TradeLoom v2 shows it as labelled practice "
              "ideas (display); nothing may act on it automatically until a setup passes the forward rule (§5).",
    ),
    Output(
        "daytrade_setup_outcomes", "calculation", "forward_evaluation", "experimental", "Day-trade setup outcomes",
        "alpha-engine-setup-outcomes/v1: each published prediction replayed on its session's full-market 1-minute "
        "bars after the close (basis sip_final): triggered, goal, stopped, closed out or not triggered, with R.",
        "as_of_session", "daytrade", "outcomes = published predictions x basis",
        storage=("daytrade_outcomes",), endpoints=("/api/daytrade/outcomes",), method="daytrade_setups/v1",
        evidence_kind="forward",
        notes="Forward only: predictions frozen before their session. Never merged with the backtest replays.",
    ),
    Output(
        "daytrade_earnings", "calculation", "reference_dataset", "production", "Earnings dates (day-trading universe)",
        "alpha-engine-earnings/v1: upcoming and recent earnings dates for the 10-ticker universe from FMP's earnings "
        "calendar, refreshed once per New York day for [today − 3 days, today + 90 days]. Date only.",
        "vintage", "daytrade", "rows = universe symbols x reporting dates in the window",
        storage=("daytrade_earnings", "daytrade_earnings_fetches"), endpoints=("/api/daytrade/earnings",),
        notes="External reference data (no method). TradeLoom v2 shows it in the measured case against a trade.",
    ),
    Output(
        "daytrade_setup_replays", "calculation", "session_calculation", "internal", "Day-trade setup replays",
        "Backtest: every v1 setup replayed on every stored session for the 10-ticker universe, chronologically, "
        "with $0.02/share friction. Summarised into the plan's backtest evidence.",
        "as_of_session", "daytrade", "replays = tickers x sessions x setups",
        storage=("daytrade_replays",), method="daytrade_setups/v1", evidence_kind="backtest",
    ),
    Output(
        "session_close", "calculation", "session_calculation", "production", "Session close",
        "The completed close of a symbol for a session; the simulation's fill and valuation price.",
        "as_of_session", "lifecycle:market_data", "one close per symbol and session",
        storage=("price_bars",), endpoints=("/api/market/session-close",),
        consumers=(
            _c("worker/src/broker/simulatedBroker.js", "application", "fills"),
            _c("server/src/services/simulationService.js", "application"),
            _c("worker/src/engine/botEngine.js", "application", "rule-bot decisions"),
        ),
    ),
    Output(
        "simulation_observation", "calculation", "session_calculation", "production", "Simulation observation",
        "Session open and completion record that releases exchange-clock simulated orders.",
        "as_of_session", "live_bars", "one observation per symbol and session",
        storage=("simulation_observations_v1",), endpoints=("/api/market/simulation-observation",),
        method="daily_session_v1",
        consumers=(_c("server/src/execution/simulation/ingestion.js", "application", "queued exchange-clock orders"),),
    ),
    Output(
        "market_regime", "calculation", "session_calculation", "production", "Market regime",
        "risk_on / risk_off from the close against its 20- and 200-session moving averages.",
        "as_of_session", "on_request", "one regime per symbol and session",
        storage=(), endpoints=("/api/regime/{ticker}", "/api/regime/{ticker}/history"), method="regime/sma-v1",
        consumers=(
            _c("server/src/jobs/regimeSnapshotJob.js", "application", "MarketRegime -> worker risk gate (SPY)"),
            _c("worker/src/engine/botEngine.js", "application", "trend filter rule"),
            _c(TP_GATEWAY, "research", "readMarketRegime"),
        ),
        notes="TP snapshots at 21:15 UTC, before the lifecycle ingests the session, so its copy lags one session.",
    ),
    Output(
        "price_range", "calculation", "session_calculation", "production", "Price range",
        "50% and 80% ranges of the close 5 and 21 sessions ahead, from volatility-scaled calibrated quantiles.",
        "as_of_session", "lifecycle:ranges", "forecasts = tickers x horizons (5, 21)",
        storage=("price_range_forecasts",), method="price_range/v2",
        endpoints=("/api/research/stocks/{ticker}/dossier", "/api/market/research-context", "/api/portfolio/risk"),
        consumers=(
            _c(TP_PUBLIC, "display", "stock page band, /alpha-engine"),
            _c(TP_PACK, "research", "range text with base rates"),
            _c("server/src/services/ai/evidence/alphaEngineForecastEvidence.js", "research"),
        ),
        notes=("Equities only (139 on 2026-12-04); ETFs, including SPY and QQQ, have no production range. "
               "The 21-session horizon is withdrawn from consumers (2026-12-26: backtest coverage 74.6% against 80%, "
               "too_narrow); Trading Platform passes on only the 5-session band "
               "(server/src/services/alphaEngine/rangeHorizons.js). It stays computed here for research."),
    ),
    Output(
        "price_range_etf_shadow", "calculation", "session_calculation", "shadow", "Price range, ETF variant",
        "Range variant for ETFs, computed beside production for comparison.",
        "as_of_session", "lifecycle:ranges", "forecasts = ETFs x horizons (5, 21)",
        storage=("price_range_forecasts",), method="price_range/v2-etf-shadow/v1",
    ),
    Output(
        "price_range_twopart_shadow", "calculation", "session_calculation", "shadow", "Price range, two-part variant",
        "Two-part range variant computed beside production for comparison.",
        "as_of_session", "lifecycle:ranges", "forecasts = tickers x horizons (5, 21)",
        storage=("price_range_forecasts",), method="price_range/twopart-shadow/v1",
    ),
    Output(
        "range_calibration_backtest", "calculation", "session_calculation", "production", "Range calibration backtest",
        "Rolling historical backtest of range coverage and width, recomputed each session.",
        "as_of_session", "lifecycle:ranges", "rows = methods x horizons per session; coverage over the test window",
        storage=("price_range_calibration",), endpoints=("/api/research/evaluation",), evidence_kind="backtest",
        consumers=(_c(TP_PUBLIC, "display", "Accuracy and Evaluation tabs"),),
        notes="Backtest evidence. Never a substitute for forward coverage.",
    ),
    Output(
        "discovery_screens", "calculation", "session_calculation", "experimental", "Discovery screens",
        "Seven rule screens over the discovery universe (balance_sheet_survivor, silent_compounder, ...).",
        "as_of_session", "lifecycle:discovery", "candidates persisted per session",
        storage=("discovery_candidates", "discovery_candidate_outcomes", "feature_snapshot"),
        endpoints=("/api/console/discovery",),
        notes="Not validated. Feeds forward evaluation only; no application consumer.",
    ),
    Output(
        "technical_predictions", "calculation", "session_calculation", "experimental", "Technical strategy predictions",
        "Directional predictions from eight technical rules (Bollinger, RSI, breakout, cross-asset strength).",
        "as_of_session", "lifecycle:predictions", "predictions inserted per session",
        storage=("predictions",), endpoints=("/api/console/predictions", "/api/predictions/{prediction_id}/trace"),
        consumers=(_c("server/src/services/researchTraceService.js", "admin", "prediction traces"),),
        notes="Not machine learning. None validated.",
    ),
    Output(
        "features", "calculation", "session_calculation", "internal", "Feature snapshot",
        "Per-symbol features (63-session return, 20-session volatility, 252-session percentile, liquidity).",
        "as_of_session", "lifecycle:discovery", "rows = scored symbols per session",
        storage=("feature_snapshot",),
    ),
    Output(
        "research_publication", "calculation", "session_calculation", "production", "Published research signal",
        "trend_momentum_v1 signal with its calibration-then-embargoed-holdout evaluation, published as research.",
        "as_of_session", "publisher", "accepted publications per market date",
        storage=("research_publications",), method="trend_momentum_v1",
        endpoints=("/api/research/latest", "/api/research/publications", "/api/research/publications/{publication_id}"),
        consumers=(_c("worker/src/engine/botEngine.js", "application",
                      "Alpha Research bot; TP policy requires edge over baseline and out-of-sample evidence"),),
        notes="Research, not a trade instruction. Holdout precision below the always-up baseline, so TP never trades it.",
    ),
    # ── Calculations: forward evaluation ────────────────────────────────────────────────────────
    Output(
        "range_forward_coverage", "calculation", "forward_evaluation", "production", "Range forward coverage",
        "Whether each matured range contained the realized close.",
        "as_of_session", "lifecycle:ranges", "forecasts evaluated (realized_session set)",
        storage=("price_range_forecasts",), endpoints=("/api/console/forecasts",), evidence_kind="forward",
        consumers=(_c(TP_PUBLIC, "display", "Accuracy tab"),),
    ),
    Output(
        "strategy_forward_evaluation", "calculation", "forward_evaluation", "production", "Strategy forward evaluation",
        "Scores matured predictions against outcomes; validation needs enough independent periods and an edge over the baseline.",
        "as_of_session", "lifecycle:evaluation", "outcomes scored per session; strategies validated",
        storage=("prediction_outcomes", "quarantined_prediction_outcomes", "/data/evaluation-status.json"),
        endpoints=("/api/console/summary", "/api/research/knowledge"), evidence_kind="forward",
        consumers=(_c(TP_GATEWAY, "research", "forward-strategy findings"),),
    ),
    Output(
        "expectation_grades", "calculation", "forward_evaluation", "production", "Expectation grades",
        "Grades a Trading Platform analyst's dated, checkable expectation against what happened.",
        "as_of_session", "on_request", "graded checks per request",
        endpoints=("/api/research/grade-checks",), evidence_kind="forward",
        consumers=(_c("server/src/services/researchWorkflows/gradeSync.js", "research"),),
    ),
    # ── Calculations: reference datasets ────────────────────────────────────────────────────────
    Output(
        "macro_series", "calculation", "reference_dataset", "production", "Macro series",
        "FRED/ALFRED series stored with their release vintages.",
        "vintage", "lifecycle:market_data", "observations per series",
        storage=("macro_series",), endpoints=("/api/research-data/freshness",),
    ),
    Output(
        "fundamentals", "calculation", "reference_dataset", "production", "Reported fundamentals",
        "SEC XBRL quarterly and annual figures, point-in-time by filing date, with derived margins and growth.",
        "vintage", "research_build", "companies; packaged filings",
        storage=("app/research/findings_data/fundamental_intelligence.json",),
        endpoints=("/api/research/fundamentals",),
        consumers=(_c(TP_LAB, "research", "fundamentalsItem"), _c(TP_PUBLIC, "display", "Companies")),
        notes="Only the packaged filings are served; the full local filing set is not deployed.",
    ),
    Output(
        "industry_benchmarks", "calculation", "reference_dataset", "production", "Industry benchmarks",
        "Sector medians and company percentiles over the fundamentals.",
        "vintage", "research_build", "sectors; companies ranked",
        storage=("app/research/findings_data/industry_research.json",), endpoints=("/api/research/industries",),
        consumers=(_c(TP_LAB, "research", "sector context"), _c(TP_PUBLIC, "display")),
    ),
    Output(
        "base_rate_table", "calculation", "reference_dataset", "production", "Historical base rates",
        "Forward-return statistics by market-state cell from the point-in-time panel; looked up for a symbol's state at a session.",
        "vintage", "research_build", "cells = views x states x horizons; cells with >= 30 episodes reported separately",
        storage=("app/research/findings_data/base_rates.json", "app/research/findings_data/base_rates_2026-05-27.parquet"),
        endpoints=("/api/market/research-context",),
        consumers=(_c(TP_GATEWAY, "research", "readHistoricalBaseRates"),),
        notes="The table has a vintage (2026-05-27); a session lookup reads the current state against it.",
    ),
    Output(
        "macro_analog_archive", "calculation", "reference_dataset", "production", "Macro analog archive",
        "Past macro states used to find the nearest historical analogs of today's state.",
        "vintage", "research_build", "archived states",
        storage=("app/research/findings_data/macro_analog_states.json",), endpoints=("/api/research/analogs",),
        consumers=(_c(TP_LAB, "research", "analogsItem"), _c(TP_PUBLIC, "display", "Analogs")),
    ),
    Output(
        "macro_grading_series", "calculation", "reference_dataset", "production", "Macro grading series",
        "Macro series packaged for grading macro expectations.",
        "vintage", "research_build", "series",
        storage=("app/research/findings_data/macro_grading_series.json",), endpoints=("/api/research/grade-checks",),
    ),
    Output(
        "security_metadata", "calculation", "reference_dataset", "production", "Security metadata and coverage",
        "Names, sectors and listing details per symbol, the market-data core list, and the coverage Trading Platform requests.",
        "vintage", "lifecycle:market_data", "symbols with metadata; core symbols; requested symbols",
        storage=("ticker_metadata", "market_data_coverage"),
        endpoints=("/api/company/{ticker}", "/api/tickers", "/api/market-data/core", "/api/market-data/coverage",
                   "/api/securities", "/api/securities/{symbol}"),
        consumers=(
            _c("server/src/jobs/marketDataJob.js", "application", "core list and coverage push"),
            _c("server/src/routes/marketRoutes.js", "display", "names and ticker search"),
        ),
        notes="Canonical identity and coverage: /api/securities (alpha-engine-securities/v1, config/securities.yaml).",
    ),
    # ── Findings ────────────────────────────────────────────────────────────────────────────────
    Output(
        "directional_hypotheses", "finding", "study", "current", "Directional hypotheses",
        "Point-in-time tests of short-term directional patterns, with multiple-testing correction.",
        "study_period", "research_build", "hypotheses tested; supported",
        storage=("app/research/findings_data/pit_findings.json",), endpoints=("/api/research/knowledge",),
        consumers=(_c(TP_PACK, "research", "the most-cited Alpha Engine evidence"),),
    ),
    Output(
        "discoveries", "finding", "study", "current", "Statistical discoveries",
        "Hypotheses about market behaviour tested on the sandbox and point-in-time datasets.",
        "study_period", "research_build", "hypotheses tested by verdict",
        storage=("app/research/findings_data/discovery_findings.json",), endpoints=("/api/research/discoveries",),
        consumers=(_c(TP_PUBLIC, "display", "Laboratory, Overview"),),
    ),
    Output(
        "investigations", "finding", "study", "current", "Connected investigations",
        "Follow-up investigations that test earlier results.",
        "study_period", "research_build", "investigations by verdict",
        storage=("app/research/findings_data/connected_investigations.json",), endpoints=("/api/research/knowledge",),
    ),
    Output(
        "macro_regime_studies", "finding", "study", "current", "Macro regime studies",
        "Regime tables, regime contrasts and factor sensitivities on ALFRED point-in-time macro data.",
        "study_period", "research_build", "regime tables; contrasts tested; supported after correction",
        storage=("app/research/findings_data/macro_intelligence.json",), endpoints=("/api/research/macro",),
        consumers=(_c(TP_LAB, "research", "macroItem"), _c(TP_PUBLIC, "display", "Markets")),
    ),
    Output(
        "multi_horizon_studies", "finding", "study", "current", "Multi-horizon statistics",
        "Return and volatility statistics by entity and horizon, with longitudinal findings.",
        "study_period", "research_build", "entity x horizon records",
        storage=("app/research/findings_data/multi_horizon_science.json",), endpoints=("/api/research/horizons",),
        consumers=(_c(TP_LAB, "research", "horizonsItem"), _c(TP_PUBLIC, "display", "Markets")),
    ),
    Output(
        "lab_experiments", "finding", "study", "current", "Lab experiments",
        "Recorded laboratory experiments, family trials and closed paths, under holdout governance.",
        "study_period", "research_build", "experiments recorded",
        storage=("app/research/findings_data/lab_ledger.json",),
        endpoints=("/api/research/knowledge", "/api/research/evaluation"),
        consumers=(_c(TP_PUBLIC, "display", "Evaluation"),),
    ),
    Output(
        "intraday_studies", "finding", "study", "current", "Intraday studies",
        "Pre-registered studies and reproductions of intraday trade rules on frozen one-minute snapshots, "
        "against a matched random-entry benchmark; every run is kept, including failed and unsupported ones.",
        "study_period", "research_build", "study runs recorded",
        storage=("app/research/findings_data/intraday", "research/studies/intraday"),
        method="intraday_foundation/v1", evidence_kind="backtest",
        notes="Bulk bars and snapshots live on the research machine (docs/research/INTRADAY_FOUNDATION.md). "
              "Findings never feed application decisions.",
    ),
    Output(
        "fundamental_studies", "finding", "study", "current", "Fundamental and cross-sector studies",
        "Empirical studies over reported fundamentals and across sectors.",
        "study_period", "research_build", "studies",
        storage=("app/research/findings_data/fundamental_intelligence.json", "app/research/findings_data/industry_research.json"),
        endpoints=("/api/research/fundamentals", "/api/research/industries"),
    ),
    Output(
        "commissioned_experiments", "finding", "study", "current", "Commissioned experiments",
        "Pre-registered experiments requested by Trading Platform analysts and run by the lab worker.",
        "study_period", "on_request", "requests by status",
        storage=("commissioned_experiments", "commissioned_experiment_results"),
        endpoints=("/api/research/experiments/requests", "/api/research/experiments/requests/{request_id}"),
        consumers=(_c("server/src/services/researchWorkflows/runner.js", "research", "commissionExperiment"),),
    ),
    Output(
        "syntheses", "finding", "synthesis", "current", "Research syntheses",
        "Plain-language summaries of a whole topic, derived from studies; revised only when evidence changes.",
        "study_period", "research_build", "syntheses",
        storage=("app/research/findings_data/research_syntheses.json",),
        endpoints=("/api/research/syntheses", "/api/research/syntheses/{synthesis_id}"),
        consumers=(_c(TP_LAB, "research", "synthesisItem"), _c(TP_PUBLIC, "display")),
    ),
    Output(
        "contradictions", "finding", "synthesis", "current", "Documented contradictions",
        "Pairs of Alpha Engine results that disagree, with the condition that may explain it.",
        "study_period", "research_build", "contradictions by status",
        storage=("app/research/findings_data/contradictions.json",), endpoints=("/api/research/contradictions",),
        consumers=(_c(TP_LAB, "research", "contradictionItems"), _c(TP_PUBLIC, "display")),
    ),
    # ── Legacy calculations: producer off, data frozen, retirement pending verification (P5) ──
    Output(
        "rankings", "calculation", "session_calculation", "legacy", "Rankings",
        "Relative-priority rankings from the retired daily pipeline.",
        "as_of_session", "none", "snapshot rows",
        storage=("ranking_snapshots",), endpoints=("/ranking/top", "/ranking/movers"),
        notes="Rows frozen since 2026-11-19. The evaluation stage writes rankings only for strategies with validated "
              "forward edge; none has validated, so it writes nothing. Trading Platform readers retired 2026-12-08 (P5).",
    ),
    Output(
        "recommendations", "calculation", "session_calculation", "legacy", "Recommendations",
        "House recommendations; served suppressed with no actionable rows.",
        "as_of_session", "none", "recommendation rows",
        storage=("house_recommendations",),
        endpoints=("/api/recommendations/latest", "/api/recommendations/best", "/api/recommendations/{ticker}",
                   "/api/recommendations/under/{price_cap}"),
        consumers=(_c("server/src/services/botService.js", "application",
                      "dormant live-broker path, kept by decision 2026-12-08; display readers retired (P5)"),),
        notes="Rebuilt on request from rankings and consensus behind recommendation_quality; serves no actionable rows.",
    ),
    Output(
        "consensus", "calculation", "session_calculation", "legacy", "Consensus signals",
        "Weighted consensus across validated strategies. It writes nothing while no strategy validates.",
        "as_of_session", "lifecycle:evaluation", "consensus rows",
        storage=("consensus_signals", "signals"), endpoints=("/api/consensus/signals",),
        notes="No rows since 2026-05-24. Produced only by the evaluation stage's evidence gate, which writes nothing "
              "while no strategy validates; it is kept as that gate's output. Trading Platform reader retired 2026-12-08 (P5).",
    ),
    Output(
        "ml_predictions", "calculation", "session_calculation", "legacy", "ML model predictions",
        "Walk-forward ML models trained in April 2026; no inference runs.",
        "as_of_session", "none", "models stored",
        storage=("ml_models",), endpoints=("/api/console/ml",),
    ),
    Output(
        "legacy_run_health", "calculation", "session_calculation", "legacy", "Legacy run health",
        "Prediction-run and data health from the retired pipeline. They report FAILED while lifecycle runs succeed.",
        "as_of_session", "none", "runs",
        storage=("prediction_runs",), endpoints=("/api/predictions/runs/latest", "/api/system/data-health"),
        notes="Superseded by the session record (/api/sessions, P1). The predictions stage still writes run bookkeeping "
              "to prediction_runs; the endpoints are deprecated and the data health report reads the session record (P5).",
    ),
    Output(
        "legacy_candidate_queue", "calculation", "session_calculation", "legacy", "Candidate queue and trade intents",
        "The retired discovery queue and its trade intents.",
        "as_of_session", "none", "rows",
        storage=("candidate_queue", "trade_intents"),
        notes="Frozen since 2026-11-19.",
    ),
    Output(
        "meta_ranker_experiments", "calculation", "session_calculation", "legacy", "Meta-ranker experiments",
        "Leaderboards, intents and promotion readiness from the retired meta-ranker experiment.",
        "as_of_session", "none", "experiment runs and intents",
        storage=("experiments", "experiment_runs", "experiment_results", "trade_intents"),
        endpoints=("/api/experiments/leaderboard", "/api/experiments/summary", "/api/experiments/trends",
                   "/api/experiments/meta-ranker/latest", "/api/experiments/meta-ranker/intents/latest",
                   "/api/experiments/meta-ranker/intents/replay", "/api/experiments/meta-ranker/promotion-readiness",
                   "/api/experiments/meta-ranker/strategy-queue-share", "/api/experiments/meta-ranker/alt-data/coverage"),
    ),
    Output(
        "legacy_strategy_performance", "calculation", "session_calculation", "legacy", "Legacy strategy performance",
        "Strategy catalog, performance, stability, regime performance and admission from the retired pipeline.",
        "as_of_session", "none", "strategy rows",
        storage=("strategies", "strategy_performance", "strategy_stability", "regime_performance", "admission_metrics"),
        endpoints=("/api/strategies/catalog", "/api/strategies/{strategy_id}/performance",
                   "/api/strategies/{strategy_id}/stability", "/api/performance/regime", "/admission/changes",
                   "/ticker/{symbol}/performance", "/ticker/{symbol}/why", "/api/engine/calendar"),
        consumers=(_c("server/src/services/ai/agentAnalyticalContext.js", "research",
                      "historical-behaviour tool reads /ticker/{symbol}/performance"),),
        notes="Rows frozen since 2026-04-14. Display proxies in Trading Platform retired 2026-12-08 (P5).",
    ),
)

DERIVED_VIEWS: tuple[DerivedView, ...] = (
    DerivedView(
        "stock_dossier", "Company file", ("/api/research/stocks/{ticker}/dossier",),
        ("fundamentals", "industry_benchmarks", "daily_bars", "price_range", "directional_hypotheses", "syntheses",
         "contradictions"),
        (_c(TP_PUBLIC, "display", "stock page and /alpha-engine"), _c(TP_LAB, "research", "dossierItem")),
    ),
    DerivedView(
        "stock_directory", "Stock directory", ("/api/research/stocks",),
        ("fundamentals", "industry_benchmarks", "price_range"), (_c(TP_PUBLIC, "display"),),
    ),
    DerivedView(
        "research_knowledge", "Research knowledge registry", ("/api/research/knowledge", "/api/research/library",
                                                              "/api/research/records/{record_id}"),
        ("directional_hypotheses", "discoveries", "investigations", "lab_experiments", "strategy_forward_evaluation",
         "base_rate_table", "range_calibration_backtest"),
        (_c(TP_GATEWAY, "research", "readResearchKnowledge"), _c(TP_PUBLIC, "display", "Library")),
    ),
    DerivedView(
        "knowledge_graph", "Knowledge graph", ("/api/research/graph",),
        ("directional_hypotheses", "discoveries", "investigations", "syntheses", "contradictions"),
        (_c(TP_PUBLIC, "display"),),
    ),
    DerivedView(
        "market_research_context", "Market research context", ("/api/market/research-context",),
        ("daily_bars", "market_regime", "base_rate_table", "price_range"),
        (_c(TP_GATEWAY, "research"),),
    ),
    DerivedView(
        "console_summary", "Research console summary", ("/api/console/summary",),
        ("strategy_forward_evaluation", "range_forward_coverage", "range_calibration_backtest", "research_publication"),
        (_c("server/src/routes/alphaEngineConsole.js", "admin"),),
    ),
    DerivedView(
        "price_views", "Quotes, stats and charts", ("/api/quote/{ticker}", "/api/stats/{ticker}", "/api/history/{ticker}",
                                                    "/api/candles/{ticker}"),
        ("daily_bars", "security_metadata"),
        (_c("server/src/routes/marketRoutes.js", "display", "stock page"),),
    ),
    DerivedView(
        "prediction_views", "Prediction traces and scoreboards",
        ("/api/predictions/{prediction_id}/trace", "/api/predictions/{prediction_id}/context",
         "/api/predictions/{prediction_id}/evidence", "/api/predictions/scoreboard", "/api/predictions/benchmarks/matched",
         "/api/ticker/{symbol}/accuracy", "/api/ticker/{symbol}/attribution"),
        ("technical_predictions", "strategy_forward_evaluation", "research_publication"),
        (_c("server/src/routes/researchRoutes.js", "display"), _c("server/src/services/researchTraceService.js", "admin")),
    ),
    DerivedView(
        "research_console", "Research console sections",
        ("/api/console/brief", "/api/console/foundation", "/api/console/market", "/api/console/events",
         "/api/console/strategies", "/api/console/consensus"),
        ("daily_bars", "macro_series", "strategy_forward_evaluation", "technical_predictions", "consensus"),
        (_c("server/src/routes/alphaEngineConsole.js", "admin"),),
    ),
    DerivedView(
        "session_record", "Session record (alpha-engine-session/v1)",
        ("/api/sessions", "/api/sessions/latest", "/api/sessions/{session}"),
        ("daily_bars", "macro_series", "live_bars", "simulation_observation", "discovery_screens", "features",
         "technical_predictions", "price_range", "price_range_etf_shadow", "price_range_twopart_shadow",
         "range_calibration_backtest", "range_forward_coverage", "strategy_forward_evaluation",
         "research_publication", "market_regime"),
        (),
    ),
    DerivedView(
        "session_health", "Lifecycle, freshness and data inventory",
        ("/api/research-data/lifecycle", "/api/research-data/freshness", "/api/research-data/processes",
         "/api/research-data/inventory", "/api/research-data/catalog", "/api/research-data/tables/{table}",
         "/api/research-data/ml-readiness"),
        ("daily_bars", "macro_series", "discovery_screens", "technical_predictions", "price_range",
         "strategy_forward_evaluation"),
        (_c("server/src/routes/alphaEngineConsole.js", "admin"),),
    ),
    DerivedView(
        "research_build_status", "Research archive build status", ("/api/research/refresh-status",),
        ("fundamentals", "directional_hypotheses", "discoveries", "syntheses", "contradictions"),
        (_c(TP_PUBLIC, "display"),),
    ),
)

# Endpoints that are not outputs: health, control, ingestion and write paths. Every served path must be
# claimed by an output, a derived view or this list (tests/test_output_catalog.py).
OPERATIONAL_ENDPOINTS: dict[str, str] = {
    "/health": "liveness",
    "/api/system/heartbeat": "liveness",
    "/api/outputs": "this inventory",
    "/api/pipeline/run": "legacy pipeline control (off in production)",
    "/api/pipeline/scheduler": "legacy pipeline control (off in production)",
    "/api/pipeline/status": "legacy pipeline control (off in production)",
    "/api/console/tasks": "console task control",
    "/api/console/tasks/{task_id}": "console task control",
    "/api/research/experiments/worker/claim": "commissioned lab worker (signed)",
    "/api/research/experiments/worker/results": "commissioned lab worker (signed)",
    "/api/sync/bars": "signed bar-sync worker",
    "/api/daytrade/status": "day-trade plan/outcome job status",
}

_BY_ID = {o.output_id: o for o in OUTPUTS}


def _template_re(path: str) -> "re.Pattern[str]":
    return re.compile("^" + re.sub(r"\\\{[^}]+\\\}", "[^/]+", re.escape(path)) + "$")


# Endpoints of legacy outputs, matched against request paths: responses carry deprecation headers (P5).
_LEGACY_ENDPOINTS: tuple[tuple["re.Pattern[str]", str], ...] = tuple(
    (_template_re(e), o.output_id) for o in OUTPUTS if o.status == "legacy" for e in o.endpoints)


def legacy_output_for_path(path: str) -> str | None:
    """The legacy output a request path serves, or None."""
    return next((oid for rx, oid in _LEGACY_ENDPOINTS if rx.match(path)), None)


def deprecation_headers(path: str) -> dict[str, str]:
    oid = legacy_output_for_path(path)
    if oid is None:
        return {}
    return {"Deprecation": "true", "Link": '</api/outputs?status=legacy>; rel="deprecation"',
            "X-Alpha-Engine-Output": f"{oid}; status=legacy"}


def get(output_id: str) -> Output:
    return _BY_ID[output_id]


def catalog(*, family: str | None = None, status: str | None = None) -> dict[str, Any]:
    """The inventory as served by GET /api/outputs."""
    rows = [o for o in OUTPUTS if (family is None or o.family == family) and (status is None or o.status == status)]
    return {
        "contract": CONTRACT,
        "families": {f: {"classes": list(CLASSES[f]), "statuses": list(STATUSES[f]), "time_anchors": list(TIME_ANCHORS[f])}
                     for f in FAMILIES},
        "uses": list(USES),
        "filters": {"family": family, "status": status},
        "count": len(rows),
        "outputs": [o.to_dict() for o in rows],
        "derived_views": [v.to_dict() for v in DERIVED_VIEWS],
        "operational_endpoints": OPERATIONAL_ENDPOINTS,
    }
