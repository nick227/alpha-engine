# MR 1b: Alpha Engine coverage integration

TradeLoom submits a deduplicated coverage snapshot through authenticated `PUT /api/market-data/coverage`. Coverage is durable SQLite state and is independent of the ranking/admission universe. General search does not enroll a symbol. Removing coverage never deletes historical bars.

`GET /api/market-data/core` exposes existing administrator-curated target, consumer and live universes plus cached scheduler status. `GET /api/market-data/observations?symbols=...` reads existing bars (100-symbol batches), observation times, history coverage, profile presence and persisted ingestion outcomes. No endpoint downloads provider data.

The existing tiered market-data job consumes an optional coverage tier, after higher-priority tiers, deduplicating across tiers. It retains its incremental overlap, periodic corporate-action reconciliation, writer lock and storage budget. The live publication universe retains its existing exclusive writer. Missing personal symbols remain visible as errors without blocking core research. The older daily downloader also consumes coverage and retries only missing provider symbols. Neither path changes paper simulation admission or exact-session data requirements.

Deployment requires the existing `ALPHA_RESEARCH_LIFECYCLE_ENABLED=true` or `ALPHA_MARKET_DATA_ENABLED=true` schedule, and `ALPHA_LIVE_BARS_ENABLED=true` for the separately maintained live universe. This MR does not enable deployment flags or run production jobs. An unavailable TradeLoom sync retains the last coverage snapshot; unavailable providers retain prior bars and last-success timestamps.

Validation: 44 targeted Python tests covering SQLite persistence, coverage normalization/removal, invalid updates, provider failure/recovery, existing tiered refresh, API authentication, no trading admission and existing market routes. No production runtime measurements were made.

Merge order: TradeLoom MR 1a (quote semantics), this Alpha Engine MR 1b, then TradeLoom MR 1c (background coverage/Admin). Deploy as a coordinated release after applying the TradeLoom migrations and stopping old quote-writer versions.
