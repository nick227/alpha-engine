# Daily simulation observation contract

`GET /api/market/simulation-observation?ticker=SPY&session=YYYY-MM-DD`
returns an exact immutable snapshot or 404. It does not fall back to earlier
sessions or certify existing `price_bars`. The existing authenticated read API
boundary applies. Daily-bars responses additionally export these snapshots for
isolated research as `simulationObservations`.

The existing live-bars writer captures the first snapshot only when its fetch
starts after the versioned exchange close and completes before the next opening.
The source identifies yfinance, the existing split/dividend-adjusted fetch mode,
a SHA-256 content revision and actual observation time. Execution opens are
normalized to the TradeLoom model's six-decimal precision. Corrections do not
replace evidence. Schema creation and capture participate in the ingestion
transaction; reads never mutate schema or evidence.

The bundled calendar is exported from TradeLoom
`server/src/execution/simulation/calendar.js`, version `xnys_2020_2028_v1`.
It includes DST, holidays and early closes; out-of-range sessions fail closed.
TradeLoom records its own database receipt time and enforces the cutoff again.
No source field can backdate an operational receipt.

Deployment requires this reader/writer version and the existing daily live-bars
scheduler. There is intentionally no legacy backfill. The first newly completed
eligible ingestion creates evidence; before that the simulator waits/expires.
Historical prices, research results and existing fill semantics are unchanged.

Validation: 33 focused SQLite and authenticated API regression tests cover
completion, early closes, late/old/missing evidence, immutable correction handling,
transaction rollback, exact session reads, absent-schema reads and daily export.
