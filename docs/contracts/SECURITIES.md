# Security identity and coverage (alpha-engine-securities/v1)

Alpha Engine owns **security identity** and **research coverage**. Trading Platform owns **tradability**.

**Code:** `app/securities/registry.py`. **Identity reference:** `config/securities.yaml`.
**Tests:** `tests/test_security_registry.py`.

## Endpoints

| Endpoint | Returns |
|---|---|
| `GET /api/securities?scope=registry` | Every security Alpha Engine names or covers (default) |
| `GET /api/securities?scope=observed` | The registry plus every symbol with stored daily bars, including ones with unknown identity |
| `GET /api/securities/{symbol}` | One security by any spelling: `BRK.B`, `BRK/B` and `BRKB` all resolve to `BRK-B` |

**List filters:** `kind`, `listed`, `monitored`, `q` (symbol, name or exact alias), `limit` (at most 1000) and
`offset`.

Every list response carries a `summary` over the whole scope, before any filter is applied. It reports:
- counts by kind;
- listed and monitored securities;
- live bars;
- current history;
- fundamentals and production range;
- `listed_not_monitored` and `monitored_not_listed`.

## Identity

| Field | Rule |
|---|---|
| `symbol` | Canonical: upper case, with `.` and `/` turned into `-`, then aliases applied. Index, future and FX symbols keep their punctuation (`^VIX`, `CL=F`, `DX-Y.NYB`) |
| `aliases` | Spellings that resolve to the symbol. An alias never names a second security |
| `kind` | `company`, `etf`, `index`, `future`, `crypto` or `other` |
| `name`, `sector`, `industry` | Companies with SEC fundamentals take these from `app/research/fundamentals.py`; everything else from `config/securities.yaml`. Sectors use GICS names |
| `issuer_cik` | SEC issuer. Share classes of one issuer share a CIK (`GOOGL`, `GOOG`) but remain separate securities |
| `identity_source` | `fundamentals`, `config`, `ticker_metadata` (kind only) or `none` |

## Three independent flags
- **`directory.listed`:** whether a research directory shows it. A company or ETF is listed when it has a name,
  fundamentals or a production price range; `reason` says which.
  - Indices, futures and crypto are never listed.
  - Listing does **not** depend on monitoring.
- **`monitoring`:** whether the nightly data jobs refresh it.
  - `tier`: the market-data tier, as the nightly job resolves it.
  - `live_bars`: in the live-bars universe.
  - `subscription`: requested by Trading Platform coverage.
  - `core`: on the core list.
- **Tradability:** not here. Trading Platform decides it (`CoreSecurity`, the simulation's tradable symbols).

## Coverage

| Field | Source |
|---|---|
| `history` | `price_bars` (daily): `first_session`, `last_session`, `bars`, `sessions_behind` the market reference, and `current` (within `freshness.max_lag_sessions`) |
| `latest_observation` | Session and close of the latest daily bar |
| `calculations.price_range` | Methods with ranges for the symbol, each with its status from the output inventory (production, shadow) and latest session. `production` is set only for a production method |
| `calculations.simulation_observation` | Latest observed session |
| `calculations.discovery_screens`, `technical_predictions` | Latest date and row count (both experimental) |
| `calculations.market_regime` | `on_request` when bars exist |
| `fundamentals` | SEC filings in the research build: count, first and latest filed |
| `research` | Whether a stock dossier and an industry benchmark exist |

Figures are read from stored rows when requested, and cached for 5 minutes. Nothing here fetches market data or
changes what the nightly jobs ingest.

## Stock directory
- **`/api/research/stocks` (alpha-engine-stock-directory/v1):** keeps its entries.
  - Each entry now has a `kind`, so ETFs with price ranges are no longer implicitly "companies".
  - `summary.by_kind` gives the split.
