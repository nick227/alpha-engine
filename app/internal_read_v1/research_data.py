"""Read-only research data contract (research-data/v1).

One declarative catalog describes every research table: its date column, the filters it accepts,
a unique keyset order for stable pagination, columns too heavy to return by default, and how each
row is classified as ``backtest`` / ``forward`` / ``replay`` evidence.

Every query runs on a ``mode=ro`` SQLite connection, so these endpoints cannot write. Tables or
columns missing from the live schema are reported as absent instead of failing the request.
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "research-data/v1"
MAX_LIMIT = 500
DEFAULT_LIMIT = 100
INVENTORY_TTL_SECONDS = 300
# A discovery row written more than this many days after its as-of date was generated
# retrospectively (a historical scan), so it is backtest evidence, not a forward call.
FORWARD_MAX_LAG_DAYS = 3

EVIDENCE_KINDS = ("backtest", "forward", "replay", "model", "market", "evaluation", "reference", "unclassified")


@dataclass(frozen=True)
class TableSpec:
    name: str
    category: str                      # predictions | evaluation | discovery | models | strategies | consensus | market | publications | experiments
    description: str
    date_column: str | None
    order_key: tuple[str, ...]         # unique, used for keyset pagination (descending)
    filters: tuple[str, ...] = ()
    heavy_columns: tuple[str, ...] = ()
    required_filters: tuple[str, ...] = ()
    evidence_sql: str = "'unclassified'"  # SQL expression yielding one of EVIDENCE_KINDS
    evidence_basis: str = ""
    evidence_columns: tuple[str, ...] = ()  # columns evidence_sql reads
    tenant_column: str | None = "tenant_id"
    defaults: tuple[tuple[str, str], ...] = ()  # filters applied when the caller omits them


_MODE_EVIDENCE = (
    "CASE "
    "WHEN mode = 'backtest' THEN 'backtest' "
    "WHEN mode IN ('replay', 'historical_replay') THEN 'replay' "
    "WHEN mode IN ('forward', 'live', 'published', 'paper', 'discovery') THEN 'forward' "
    "ELSE 'unclassified' END"
)
_LAG_EVIDENCE = (
    "CASE WHEN created_at IS NULL OR as_of_date IS NULL THEN 'unclassified' "
    f"WHEN julianday(created_at) - julianday(substr(as_of_date, 1, 10)) <= {FORWARD_MAX_LAG_DAYS} THEN 'forward' "
    "ELSE 'backtest' END"
)

CATALOG: tuple[TableSpec, ...] = (
    TableSpec("predictions", "predictions", "Strategy predictions (direction, confidence, horizon).",
              "timestamp", ("timestamp", "id"),
              filters=("tenant_id", "ticker", "strategy_id", "mode", "horizon", "run_id"),
              heavy_columns=("feature_snapshot_json", "ranking_context_json"),
              evidence_sql=_MODE_EVIDENCE, evidence_basis="predictions.mode", evidence_columns=("mode",)),
    TableSpec("prediction_outcomes", "evaluation", "Realised outcome of a prediction at its horizon.",
              "evaluated_at", ("evaluated_at", "id"),
              filters=("tenant_id", "prediction_id", "horizon", "is_quarantined", "run_id"),
              evidence_sql="'evaluation'"),
    TableSpec("quarantined_prediction_outcomes", "evaluation", "Outcomes excluded from scoring, with the reason.",
              "quarantined_at", ("quarantined_at", "id"),
              filters=("tenant_id", "prediction_id", "ticker", "strategy_id"),
              evidence_sql="'evaluation'"),
    TableSpec("prediction_runs", "predictions", "Prediction run windows.",
              "created_at", ("created_at", "id"), filters=("tenant_id", "timeframe")),
    TableSpec("prediction_scores", "evaluation", "Per-run forecast accuracy and efficiency.",
              "created_at", ("created_at", "id"),
              filters=("tenant_id", "run_id", "strategy_id", "ticker", "timeframe"),
              heavy_columns=("attribution_json",), evidence_sql="'evaluation'"),
    TableSpec("predicted_series_points", "predictions", "Forecast price series points.",
              "timestamp", ("timestamp", "id"),
              filters=("tenant_id", "run_id", "strategy_id", "ticker", "timeframe")),
    TableSpec("actual_series_points", "evaluation", "Realised price series matched to forecast runs.",
              "timestamp", ("timestamp", "id"),
              filters=("tenant_id", "run_id", "ticker", "timeframe"), evidence_sql="'evaluation'"),
    TableSpec("strategies", "strategies", "Registered strategy configurations and lifecycle status.",
              None, ("id",), filters=("tenant_id", "strategy_type", "mode", "status", "active", "track"),
              heavy_columns=("gate_logs",), evidence_sql="'reference'"),
    TableSpec("strategy_performance", "evaluation", "Aggregated accuracy and return per strategy and horizon.",
              "updated_at", ("updated_at", "id"), filters=("tenant_id", "strategy_id", "horizon"),
              evidence_sql="'evaluation'"),
    TableSpec("strategy_trust", "evaluation", "Calibration, stability and trust scores per strategy and horizon.",
              "computed_at", ("computed_at", "id"), filters=("tenant_id", "strategy_id", "horizon"),
              heavy_columns=("params_json", "components_json"), evidence_sql="'evaluation'"),
    TableSpec("strategy_stability", "evaluation", "Backtest vs live accuracy per strategy.",
              "updated_at", ("updated_at", "id"), filters=("tenant_id", "strategy_id"),
              evidence_sql="'evaluation'"),
    TableSpec("ml_models", "models", "Trained ML models with training window and validation metrics.",
              "created_at", ("created_at", "model_id"), filters=("tenant_id", "horizon", "passed_gate"),
              heavy_columns=("weights_json", "scaler_json", "clip_params_json", "feature_importance_json",
                             "group_weights_json"),
              evidence_sql="'model'"),
    TableSpec("discovery_candidates", "discovery", "Daily discovery-strategy candidates and scores.",
              "as_of_date", ("as_of_date", "symbol", "strategy_type", "tenant_id"),
              filters=("tenant_id", "symbol", "strategy_type"), heavy_columns=("metadata_json",),
              evidence_sql=_LAG_EVIDENCE, evidence_columns=("created_at", "as_of_date"),
              evidence_basis=f"forward when created_at is within {FORWARD_MAX_LAG_DAYS} days of as_of_date"),
    TableSpec("discovery_candidate_outcomes", "discovery", "Forward returns of discovery candidates by horizon.",
              "as_of_date", ("as_of_date", "symbol", "strategy_type", "horizon_days", "tenant_id"),
              filters=("tenant_id", "symbol", "strategy_type", "horizon_days"),
              evidence_sql=_LAG_EVIDENCE, evidence_columns=("created_at", "as_of_date"),
              evidence_basis=f"forward when created_at is within {FORWARD_MAX_LAG_DAYS} days of as_of_date"),
    TableSpec("discovery_stats", "discovery", "Windowed discovery performance by group.",
              "computed_at", ("computed_at", "end_date", "window_days", "horizon_days", "group_type",
                              "group_value", "tenant_id"),
              filters=("tenant_id", "group_type", "group_value", "status", "horizon_days"),
              evidence_sql="'evaluation'"),
    TableSpec("discovery_jobs", "discovery", "Discovery job executions.",
              "started_at", ("started_at", "id"), filters=("tenant_id", "job_type", "status"),
              evidence_sql="'reference'"),
    TableSpec("consensus_signals", "consensus", "Cross-strategy consensus per ticker.",
              "created_at", ("created_at", "id"), filters=("tenant_id", "ticker", "horizon", "regime", "run_id"),
              heavy_columns=("strategies_json", "weights_json", "trust_json"),
              evidence_sql="CASE WHEN idempotency_key LIKE 'daily_consensus/v1:%' THEN 'forward' ELSE 'unclassified' END",
              evidence_columns=("idempotency_key",),
              evidence_basis="forward when written by daily_consensus/v1 (validated strategies only)"),
    TableSpec("ranking_snapshots", "consensus", "Ticker ranking snapshots.",
              "timestamp", ("timestamp", "id"), filters=("tenant_id", "ticker", "regime"),
              heavy_columns=("attribution_json",),
              evidence_sql="CASE WHEN id LIKE 'daily_consensus/v1:%' THEN 'forward' ELSE 'unclassified' END",
              evidence_columns=("id",), evidence_basis="forward when written by daily_consensus/v1"),
    TableSpec("strategy_forward_performance", "evaluation",
              "Forward hit rate (Wilson 95%), naive baseline, signed and excess return, validated-edge flag.",
              "computed_at", ("computed_at", "strategy_id", "horizon", "tenant_id"),
              filters=("tenant_id", "strategy_id", "horizon", "family", "validated_edge"),
              evidence_sql="'evaluation'"),
    TableSpec("house_recommendations", "consensus", "Current house recommendations per mode.",
              "as_of", ("as_of", "mode", "ticker", "tenant_id"), filters=("tenant_id", "mode", "ticker", "action"),
              heavy_columns=("thesis_json", "avoid_if_json", "source_json")),
    TableSpec("research_publications", "publications", "Signed, verified research publications.",
              "received_at", ("received_at", "id"),
              filters=("tenant_id", "strategy_key", "market_date", "status", "mode"),
              heavy_columns=("payload_json", "gates_json"),
              evidence_sql="CASE WHEN mode = 'historical_replay' THEN 'replay' WHEN mode = 'live' THEN 'forward' "
                           "ELSE 'unclassified' END",
              evidence_basis="research_publications.mode", evidence_columns=("mode",)),
    TableSpec("research_runs", "experiments", "Research lifecycle stage attempts (append-only history).",
              "started_at", ("started_at", "id"), filters=("stage", "state", "market_session", "utc_day", "cycle_id"),
              heavy_columns=("summary_json",), evidence_sql="'reference'", tenant_column=None),
    TableSpec("experiment_runs", "experiments", "Experiment executions.",
              "started_at", ("started_at", "id"), filters=("tenant_id", "class_key", "experiment_key", "status"),
              heavy_columns=("metadata_json",), evidence_sql="'reference'"),
    TableSpec("model_performance", "evaluation", "Environment-bucket model predictions and realised returns.",
              "prediction_date", ("prediction_date", "model_key"), filters=("model_key", "environment_bucket"),
              evidence_sql="'evaluation'", tenant_column=None),
    TableSpec("macro_series", "market", "FRED macro series observations.",
              "date", ("date", "series_id"), filters=("series_id", "source"), required_filters=("series_id",),
              evidence_sql="'market'", tenant_column=None),
    TableSpec("feature_snapshot", "market", "Daily price-derived features per symbol.",
              "as_of_date", ("as_of_date", "id"), filters=("symbol",), required_filters=("symbol",),
              evidence_sql="'market'", tenant_column=None),
    TableSpec("price_bars", "market", "OHLCV bars by tenant and timeframe.",
              "timestamp", ("timestamp", "tenant_id", "ticker", "timeframe"),
              filters=("tenant_id", "ticker", "timeframe"), required_filters=("ticker",),
              defaults=(("tenant_id", "default"), ("timeframe", "1d")), evidence_sql="'market'"),
)
CATALOG_BY_NAME = {t.name: t for t in CATALOG}


class ResearchDataError(ValueError):
    """Client error: unknown table, bad filter, bad cursor."""

    def __init__(self, message: str, status: int = 422) -> None:
        super().__init__(message)
        self.status = status


# ── connection ────────────────────────────────────────────────────────────────

def db_path() -> str:
    return os.environ.get("ALPHA_DB_PATH", "data/alpha.db")


def open_readonly(path: str | None = None) -> sqlite3.Connection:
    p = Path(path or db_path())
    if not p.is_file():
        raise ResearchDataError(f"database not found: {p.name}", status=503)
    conn = sqlite3.connect(f"file:{p.resolve()}?mode=ro", uri=True, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    return conn


def _columns(conn: sqlite3.Connection, table: str) -> list[str]:
    return [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]


# ── inventory ─────────────────────────────────────────────────────────────────

_cache_lock = threading.Lock()
_cache: dict[str, tuple[float, dict[str, Any]]] = {}


def _table_inventory(conn: sqlite3.Connection, spec: TableSpec) -> dict[str, Any]:
    cols = _columns(conn, spec.name)
    base: dict[str, Any] = {"table": spec.name, "category": spec.category, "description": spec.description}
    if not cols:
        return {**base, "present": False}
    out: dict[str, Any] = {**base, "present": True, "date_column": spec.date_column,
                           "evidence_basis": spec.evidence_basis or None}
    out["rows"] = conn.execute(f'SELECT COUNT(*) FROM "{spec.name}"').fetchone()[0]
    if spec.date_column and spec.date_column in cols:
        lo, hi = conn.execute(
            f'SELECT MIN("{spec.date_column}"), MAX("{spec.date_column}") FROM "{spec.name}"').fetchone()
        out["date_range"] = {"min": lo, "max": hi}
    if spec.tenant_column and spec.tenant_column in cols:
        out["tenants"] = {r[0]: r[1] for r in conn.execute(
            f'SELECT "{spec.tenant_column}", COUNT(*) FROM "{spec.name}" GROUP BY 1 ORDER BY 2 DESC')}
    if _evidence_usable(spec, cols):
        out["evidence"] = {r[0]: r[1] for r in conn.execute(
            f'SELECT {spec.evidence_sql} AS k, COUNT(*) FROM "{spec.name}" GROUP BY 1 ORDER BY 2 DESC')}
    return out


def _evidence_usable(spec: TableSpec, cols: list[str]) -> bool:
    return set(spec.evidence_columns) <= set(cols)


def build_inventory(conn: sqlite3.Connection, *, path: str | None = None, use_cache: bool = True) -> dict[str, Any]:
    key = str(Path(path or db_path()).resolve())
    now = time.monotonic()
    if use_cache:
        with _cache_lock:
            hit = _cache.get(key)
            if hit and now - hit[0] < INVENTORY_TTL_SECONDS:
                return {**hit[1], "cached": True}
    started = time.monotonic()
    tables = [_table_inventory(conn, s) for s in CATALOG]
    payload = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": _utc_now(),
        "compute_seconds": round(time.monotonic() - started, 3),
        "cache_ttl_seconds": INVENTORY_TTL_SECONDS,
        "evidence_kinds": list(EVIDENCE_KINDS),
        "tables": tables,
    }
    with _cache_lock:
        _cache[key] = (now, payload)
    return {**payload, "cached": False}


def clear_inventory_cache() -> None:
    with _cache_lock:
        _cache.clear()


# ── rows (keyset pagination) ──────────────────────────────────────────────────

def _encode_cursor(values: list[Any]) -> str:
    return base64.urlsafe_b64encode(json.dumps(values, separators=(",", ":")).encode()).decode().rstrip("=")


def _decode_cursor(cursor: str, width: int) -> list[Any]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        values = json.loads(raw)
    except (ValueError, json.JSONDecodeError) as exc:
        raise ResearchDataError("invalid cursor") from exc
    if not isinstance(values, list) or len(values) != width:
        raise ResearchDataError("invalid cursor")
    return values


def query_rows(
    conn: sqlite3.Connection,
    table: str,
    *,
    filters: dict[str, str] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    evidence: str | None = None,
    limit: int = DEFAULT_LIMIT,
    cursor: str | None = None,
    include_heavy: bool = False,
) -> dict[str, Any]:
    spec = CATALOG_BY_NAME.get(table)
    if spec is None:
        raise ResearchDataError(f"unknown table: {table}", status=404)
    cols = _columns(conn, spec.name)
    if not cols:
        raise ResearchDataError(f"table not present: {table}", status=404)
    if not 1 <= int(limit) <= MAX_LIMIT:
        raise ResearchDataError(f"limit must be 1..{MAX_LIMIT}")

    filters = {**dict(spec.defaults), **{k: v for k, v in (filters or {}).items() if v is not None and v != ""}}
    unknown = sorted(set(filters) - set(spec.filters))
    if unknown:
        raise ResearchDataError(f"unsupported filter(s) for {table}: {unknown}; allowed: {list(spec.filters)}")
    missing = [f for f in spec.required_filters if f not in filters]
    if missing:
        raise ResearchDataError(f"{table} requires filter(s): {missing}")
    if evidence is not None and evidence not in EVIDENCE_KINDS:
        raise ResearchDataError(f"evidence must be one of {list(EVIDENCE_KINDS)}")
    order_key = tuple(c for c in spec.order_key if c in cols)
    if not order_key:
        raise ResearchDataError(f"table {table} has no usable order key", status=500)

    selected = [c for c in cols if include_heavy or c not in spec.heavy_columns]
    evidence_expr = spec.evidence_sql if _evidence_usable(spec, cols) else "'unclassified'"
    where: list[str] = []
    params: list[Any] = []
    for k, v in filters.items():
        if k not in cols:
            raise ResearchDataError(f"filter column not present in {table}: {k}")
        where.append(f'"{k}" = ?')
        params.append(v)
    if spec.date_column and spec.date_column in cols:
        if date_from:
            where.append(f'"{spec.date_column}" >= ?')
            params.append(date_from)
        if date_to:
            # inclusive day bound: '2026-11-20' also matches '2026-11-20T…'
            where.append(f'"{spec.date_column}" <= ?')
            params.append(date_to + ("￿" if len(date_to) == 10 else ""))
    elif date_from or date_to:
        raise ResearchDataError(f"{table} has no date column")
    if evidence:
        where.append(f"({evidence_expr}) = ?")
        params.append(evidence)
    if cursor:
        values = _decode_cursor(cursor, len(order_key))
        tuple_sql = ", ".join(f'"{c}"' for c in order_key)
        where.append(f"({tuple_sql}) < ({', '.join('?' for _ in order_key)})")
        params.extend(values)

    sql = (
        f'SELECT {", ".join(chr(34) + c + chr(34) for c in selected)}, ({evidence_expr}) AS evidence_kind, '
        f'{", ".join(f"{chr(34)}{c}{chr(34)} AS __k{i}" for i, c in enumerate(order_key))} '
        f'FROM "{spec.name}"'
        + (f" WHERE {' AND '.join(where)}" if where else "")
        + f" ORDER BY {', '.join(chr(34) + c + chr(34) + ' DESC' for c in order_key)} LIMIT ?"
    )
    rows = conn.execute(sql, [*params, int(limit) + 1]).fetchall()
    has_more = len(rows) > int(limit)
    rows = rows[: int(limit)]
    items = []
    for r in rows:
        d = dict(r)
        for i in range(len(order_key)):
            d.pop(f"__k{i}", None)
        items.append(d)
    next_cursor = None
    if has_more and rows:
        last = rows[-1]
        next_cursor = _encode_cursor([last[f"__k{i}"] for i in range(len(order_key))])
    return {
        "schema_version": SCHEMA_VERSION,
        "table": spec.name,
        "order": [f"{c} desc" for c in order_key],
        "filters": filters,
        "date_column": spec.date_column,
        "evidence_basis": spec.evidence_basis or None,
        "omitted_columns": [c for c in cols if c not in selected],
        "count": len(items),
        "has_more": has_more,
        "next_cursor": next_cursor,
        "items": items,
    }


def describe_catalog() -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "max_limit": MAX_LIMIT,
        "evidence_kinds": list(EVIDENCE_KINDS),
        "tables": [
            {"table": s.name, "category": s.category, "description": s.description, "date_column": s.date_column,
             "order": [f"{c} desc" for c in s.order_key], "filters": list(s.filters),
             "required_filters": list(s.required_filters), "defaults": dict(s.defaults),
             "heavy_columns": list(s.heavy_columns),
             "evidence_basis": s.evidence_basis or None}
            for s in CATALOG
        ],
    }


# ── process status ────────────────────────────────────────────────────────────

_PROCESS_FLAGS = ("ALPHA_LIVE_BARS_ENABLED", "ALPHA_RESEARCH_LIFECYCLE_ENABLED", "ALPHA_MARKET_DATA_ENABLED", "ALPHA_PIPELINE_ENABLED", "ALPHA_SCHEDULER_ENABLED",
                  "ALPHA_COMPACT_CUTOVER_ENABLED", "ALPHA_PIPELINE_MIN_FREE_MB")


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def build_process_status(conn: sqlite3.Connection | None, *, path: str | None = None) -> dict[str, Any]:
    from app.jobs import live_bars, market_data, pipeline_control

    p = path or db_path()
    data_dir = Path(p).resolve().parent
    out: dict[str, Any] = {"schema_version": SCHEMA_VERSION, "generated_at": _utc_now(),
                           "flags": {k: os.environ.get(k) for k in _PROCESS_FLAGS}}
    out["live_bars"] = live_bars.read_status(p)
    out["market_data"] = market_data.read_status(p)
    from app.discovery import autonomous as discovery

    out["discovery"] = discovery.read_status(p)
    from app.engine import daily_predictions

    out["predictions"] = daily_predictions.read_status(p)
    from app.engine import forward_evaluation

    out["evaluation"] = forward_evaluation.read_status(p)
    out["pipeline"] = pipeline_control.summary(p)
    cutover = _read_json(data_dir / ".cutover_state.json")
    out["compact_cutover"] = (
        {k: cutover.get(k) for k in ("state", "last_updated", "final_bytes", "final_sha256", "error")}
        if cutover else None
    )
    try:
        du = shutil.disk_usage(data_dir)
        out["storage"] = {"total_mb": du.total // 2**20, "used_mb": du.used // 2**20, "free_mb": du.free // 2**20,
                          "db_mb": Path(p).stat().st_size // 2**20 if Path(p).is_file() else None}
    except OSError:
        out["storage"] = None
    out["research_publisher"] = _latest_publication(conn) if conn is not None else None
    return out


def _latest_publication(conn: sqlite3.Connection) -> dict[str, Any] | None:
    cols = _columns(conn, "research_publications")
    if not cols:
        return None
    mode = "mode" if "mode" in cols else "NULL"
    row = conn.execute(
        f"SELECT id, strategy_key, market_date, status, run_status, {mode} AS mode, received_at "
        "FROM research_publications ORDER BY received_at DESC LIMIT 1").fetchone()
    return dict(row) if row else None


def _utc_now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()
