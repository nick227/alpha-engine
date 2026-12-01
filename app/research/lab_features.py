"""Feature expressions for the research lab: small, pure, point-in-time functions over the dataset panel.

An expression is a Python-like formula over dataset columns, e.g. ``rank_within_day(zscore(r1, 60))`` or
``vol21 - vol63``. Only the functions below, column names, numeric constants and + - * / are allowed (parsed
with ``ast``, never ``eval``). Every function looks backwards only:

    lag(x, k=1)             x from k rows earlier for the same ticker (rows = the ticker's panel sessions)
    change(x, k=1)          x - lag(x, k)
    zscore(x, window)       (x - trailing mean) / trailing std, per ticker, window rows ending today
    rank_within_day(x)      cross-sectional percentile rank on the same date, centred on 0
    sector_relative(x)      x minus its industry's mean on the same date (needs an `industry` column)
    days_to(calendar)       sessions until the next event of a calendar known in advance (0 on the day):
                            opex (third Friday), month_end, quarter_end
    log(x), sqrt(x), abs(x) same-row transforms (log/sqrt of non-positive values give NaN)
    coalesce(x, y)          x where present, else y (same row)

Computed columns are cached by (dataset hash, normalized expression).
"""
from __future__ import annotations

import ast
import hashlib
from pathlib import Path
from typing import Callable

import numpy as np
import pandas as pd

KEYS = ["d", "ticker"]


class ExpressionError(ValueError):
    pass


# ── functions (x: Series aligned to the panel, panel sorted by d, ticker) ───────────────────────────────

def _by_ticker(panel: pd.DataFrame, x: pd.Series, fn: Callable[[pd.core.groupby.SeriesGroupBy], pd.Series]) -> pd.Series:
    order = panel.sort_values(["ticker", "d"], kind="mergesort").index
    g = x.loc[order].groupby(panel.loc[order, "ticker"].to_numpy(), sort=False)
    return fn(g).reindex(x.index)


def lag(panel: pd.DataFrame, x: pd.Series, k: int = 1) -> pd.Series:
    if int(k) < 1:
        raise ExpressionError("lag needs k >= 1 (k < 1 would look ahead)")
    return _by_ticker(panel, x, lambda g: g.shift(int(k)))


def change(panel: pd.DataFrame, x: pd.Series, k: int = 1) -> pd.Series:
    return x - lag(panel, x, k)


def zscore(panel: pd.DataFrame, x: pd.Series, window: int) -> pd.Series:
    w = int(window)
    if w < 3:
        raise ExpressionError("zscore window must be >= 3")
    mean = _by_ticker(panel, x, lambda g: g.rolling(w, min_periods=max(3, w // 2)).mean().droplevel(0))
    std = _by_ticker(panel, x, lambda g: g.rolling(w, min_periods=max(3, w // 2)).std().droplevel(0))
    return (x - mean) / std.where(std > 0)


def rank_within_day(panel: pd.DataFrame, x: pd.Series) -> pd.Series:
    """(rank - 1/2) / n - 1/2 among the date's non-missing values: symmetric in (-1/2, 1/2), mean 0."""
    g = x.groupby(panel["d"].to_numpy())
    return (g.rank() - 0.5) / g.transform("count") - 0.5


def sector_relative(panel: pd.DataFrame, x: pd.Series) -> pd.Series:
    if "industry" not in panel:
        raise ExpressionError("sector_relative needs an `industry` column in the dataset (PR C adds industry codes)")
    keys = [panel["d"].to_numpy(), panel["industry"].fillna("unknown").to_numpy()]
    return x - x.groupby(keys).transform("mean")


def _calendar_events(name: str, start: str, end: str) -> list[str]:
    days = pd.bdate_range(pd.Timestamp(start) - pd.Timedelta(days=5), pd.Timestamp(end) + pd.Timedelta(days=100))
    s = pd.Series(days, index=days)
    if name == "opex":
        fridays = s[s.dt.weekday == 4]
        ev = fridays.groupby([fridays.dt.year, fridays.dt.month]).nth(2)
    elif name == "month_end":
        ev = s.groupby([s.dt.year, s.dt.month]).max()
    elif name == "quarter_end":
        ev = s.groupby([s.dt.year, s.dt.quarter]).max()
    else:
        raise ExpressionError(f"unknown calendar {name!r} (known: opex, month_end, quarter_end)")
    return sorted(pd.Timestamp(v).date().isoformat() for v in ev)


def days_to(panel: pd.DataFrame, calendar: str) -> pd.Series:
    """Weekdays from each date to the next event (events are scheduled in advance, so this is knowable)."""
    dates = sorted(panel["d"].unique())
    events = np.array(_calendar_events(str(calendar), dates[0], dates[-1]), dtype="datetime64[D]")
    d = np.array(dates, dtype="datetime64[D]")
    nxt = events[np.searchsorted(events, d, side="left")]
    out = dict(zip(dates, np.busday_count(d, nxt).astype(float)))
    return panel["d"].map(out).astype(float)


def _log(panel: pd.DataFrame, x: pd.Series) -> pd.Series:
    return np.log(x.where(x > 0))


def _sqrt(panel: pd.DataFrame, x: pd.Series) -> pd.Series:
    return np.sqrt(x.where(x >= 0))


def _abs(panel: pd.DataFrame, x: pd.Series) -> pd.Series:
    return x.abs()


def coalesce(panel: pd.DataFrame, x: pd.Series, y) -> pd.Series:
    return x.where(x.notna(), y)


FUNCS: dict[str, Callable] = {"log": _log, "sqrt": _sqrt, "abs": _abs, "coalesce": coalesce, "lag": lag, "change": change, "zscore": zscore, "rank_within_day": rank_within_day,
                              "sector_relative": sector_relative, "days_to": days_to}
_OPS = {ast.Add: np.add, ast.Sub: np.subtract, ast.Mult: np.multiply, ast.Div: np.divide}


# ── parsing and evaluation ─────────────────────────────────────────────────────────────────────────────

def normalize(expr: str) -> str:
    try:
        tree = ast.parse(str(expr).strip(), mode="eval")
    except SyntaxError as exc:
        raise ExpressionError(f"cannot parse {expr!r}: {exc.msg}") from None
    _check(tree.body)
    return ast.unparse(tree.body)


def _check(node: ast.AST) -> None:
    if isinstance(node, ast.Call):
        if not isinstance(node.func, ast.Name) or node.func.id not in FUNCS or node.keywords:
            raise ExpressionError(f"only {sorted(FUNCS)} with positional arguments are allowed")
        for a in node.args:
            _check(a)
    elif isinstance(node, ast.BinOp):
        if type(node.op) not in _OPS:
            raise ExpressionError("only + - * / are allowed")
        _check(node.left)
        _check(node.right)
    elif isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        _check(node.operand)
    elif not isinstance(node, (ast.Name, ast.Constant)):
        raise ExpressionError(f"unsupported syntax: {ast.unparse(node)}")


def columns_used(expr: str) -> set[str]:
    tree = ast.parse(normalize(expr), mode="eval")
    funcs = {n.func.id for n in ast.walk(tree) if isinstance(n, ast.Call)}
    return {n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and n.id not in funcs}


class Evaluator:
    """Evaluates expressions on one dataset panel (sorted by d, ticker, default RangeIndex)."""

    def __init__(self, panel: pd.DataFrame, *, dataset_hash: str = "", cache_dir: Path | None = None) -> None:
        self.panel = panel
        self.dataset_hash = dataset_hash
        self.cache_dir = Path(cache_dir) if cache_dir else None
        self._mem: dict[str, pd.Series] = {}

    def _key(self, norm: str) -> str:
        return hashlib.sha256(f"{self.dataset_hash}|{norm}".encode()).hexdigest()[:24]

    def __call__(self, expr: str) -> pd.Series:
        norm = normalize(expr)
        key = self._key(norm)
        if key in self._mem:
            return self._mem[key]
        path = self.cache_dir / f"{key}.parquet" if (self.cache_dir and self.dataset_hash) else None
        if path is not None and path.exists():
            s = pd.read_parquet(path)["v"]
            s.index = self.panel.index
        else:
            s = self._eval(ast.parse(norm, mode="eval").body).astype(float)
            if path is not None:
                path.parent.mkdir(parents=True, exist_ok=True)
                pd.DataFrame({"v": s.to_numpy()}).to_parquet(path, index=False)
        s.name = norm
        self._mem[key] = s
        return s

    def _eval(self, node: ast.AST):
        if isinstance(node, ast.Name):
            if node.id not in self.panel:
                raise ExpressionError(f"unknown column {node.id!r}")
            return self.panel[node.id].astype(float)
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.UnaryOp):
            return -self._eval(node.operand)
        if isinstance(node, ast.BinOp):
            with np.errstate(divide="ignore", invalid="ignore"):
                out = _OPS[type(node.op)](self._eval(node.left), self._eval(node.right))
            return out.replace([np.inf, -np.inf], np.nan) if isinstance(out, pd.Series) else out
        fn = FUNCS[node.func.id]
        args = [self._eval(a) for a in node.args]
        if node.func.id == "days_to":
            return fn(self.panel, *args)
        if not args or not isinstance(args[0], pd.Series):
            raise ExpressionError(f"{node.func.id} needs a column or expression as its first argument")
        return fn(self.panel, *args)
