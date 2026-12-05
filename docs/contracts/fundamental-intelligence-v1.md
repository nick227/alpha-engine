# Fundamental Intelligence Contract (`alpha-engine-fundamental-intelligence/v1`)

Point-in-time SEC EDGAR GAAP financial statement metrics and pre-holdout post-filing studies (`app/research/fundamentals.py`, `app/research/findings_data/fundamental_intelligence.json`).

## Endpoint

- `GET /api/research/fundamentals` (requires `X-Internal-Key`, read-only)
- Query parameters:
  - `ticker`: optional symbol (returns 20 covered US equities when omitted)
  - `as_of`: optional `YYYY-MM-DD`; strictly filters every filing to `filed <= as_of`
  - `include_history`: boolean (default `false`; returns up to 12 point-in-time discrete filings per company)

## Point-in-Time Guarantees

1. **SEC `filed` Date Indexing:** Filings are stamped with `filed` (`available_at = filed`, `applies_at = period_end`), keeping earliest filings rather than retro-applied restatements.
2. **Discrete Duration Separation:** Only discrete quarterly (`55..115` days) 10-Q/10-K facts or annual (`335..390` days) 10-K facts are ingested, comparing YoY growth only within matching duration.
3. **Zero Holdout Exposure:** Post-filing return/volatility studies restrict `filed` and observation windows strictly `< LOCK_FROM = "2026-05-28"`.
