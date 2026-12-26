# News classification: proposal and budget (Phase 0)

**Status:** proposal; nothing is built or enabled. The hard cap is **$5 a month**. AI is called only for items that
deterministic rules could not settle.

## 1. What we have today

- **Source:** Alpaca news (`/v1beta1/news`), included in the Basic plan at no cost.
  - Trading Platform reads it live (`server/src/v2/marketContext.js`): 5-minute cache, one request covers the whole
    desk.
  - Alpha Engine has an ingest adapter (`app/ingest/adapters/alpaca_news.py`).
- **Measured volume:** the week of 2026-12-14 → 12-20, for the 10 core tickers.
  - 117 items, fetched in 3 requests: about 17 a day, all from one source (`fiscal.ai`).
  - Average headline plus summary: 213 characters.
  - The current feed is low-volume and has already been deduplicated by the provider. Exact-headline deduplication
    removed nothing, and simple pattern filters removed 4 items.
- **Nothing classifies news today.** Headlines are shown as they arrive. "Market events" on the schedule come from
  structured calendars (earnings, economic releases), not from news text.

## 2. What classification is for

One question per item: **does this headline describe a scheduled or identifiable event that could affect today's
session for this stock?** The output is a small, fixed label set, not a sentiment score.

| Label | Example |
|---|---|
| `earnings` | results, guidance, pre-announcement |
| `corporate_action` | split, buyback, dividend change, M&A |
| `regulatory_legal` | ruling, investigation, approval |
| `product_operations` | launch, recall, outage, major contract |
| `analyst` | rating or target change |
| `macro_sector` | sector-wide or macro story naming the stock |
| `noise` | recap, listicle, "shares are trading higher", promotional |

Labels are **descriptive**. They make no claim of predictive value until an event study (the existing Studies →
Findings path) shows one. They would be displayed as "news: earnings", never as a signal.

## 3. Pipeline, cheapest step first

1. **Fetch once, share across users.** One shared table keyed by Alpaca news id. Users' added stocks join the same
   fetch (the coverage list from alpha-engine#150), never one fetch per user.
2. **Deduplicate.** By provider id, then a normalized-headline hash within 24 hours across symbols. A story tagged with
   many symbols is stored once.
3. **Deterministic rules settle most items:**
   - **`noise`:** recap and listicle patterns; more than 5 tagged symbols; no summary.
   - **`earnings`:** headline matches an earnings pattern and the stock has an earnings date within ±1 session (the
     earnings calendar already exists, alpha-engine-earnings/v1).
   - **`analyst`:** "upgrade", "downgrade", "price target", "initiates".
   - **`corporate_action`:** "split", "buyback", "repurchase", "dividend", "to acquire", "merger".
4. **Cache forever.** A labeled item is never sent again. The prompt version is part of the cache key, so a new
   prompt re-labels only on purpose.
5. **AI for the rest only:**
   - batches of 20 items, headline plus summary, fixed label set, JSON output, temperature 0;
   - a cheap small model;
   - every call logged with its input and output tokens.
6. **Audit.** 5% of rule-labeled items and all AI-labeled items in the first month are kept for a hand check. The
   labels' agreement rate is reported before anything is shown to users.

## 4. Budget

**Assumptions:**
- core universe plus the coverage cap of 50 added stocks;
- news volume scales with symbols;
- rules settle at least half of all items.

| Item | Estimate |
|---|---|
| Items a month (60 symbols, ≈ 6× today) | ≈ 3,000 |
| Sent to AI after rules (≤ 50%) | ≈ 1,500 → 75 batched calls |
| Tokens per call | ≈ 1,800 input (instructions + 20 × ~70), ≈ 300 output |
| Tokens a month | ≈ 135k input, ≈ 23k output |

At current small-model list prices, that is a few cents to well under $1 a month. Prices are checked at approval time,
not assumed here.

**Enforcement:**
- **Monthly token ceiling** (`NEWS_AI_MAX_TOKENS_MONTH`), derived from $5 at the chosen model's price. When it is
  reached, AI labeling stops and items stay `unlabeled` until the next month. Rule labels continue.
- **Daily ceiling** at 1/20 of the monthly ceiling, so a runaway loop cannot spend the month in a day.
- **Key and spending limit** on the provider account, set at $5, as a second guard outside our code.
- **Off by default** (`NEWS_AI_ENABLED`). Rules and deduplication can run without it.

## 5. Decisions needed

1. **Approve the $5/month experiment**, and choose the provider and model:
   - either the account Partner already uses (OpenAI), which is the smallest change;
   - or Anthropic Claude Haiku.
   This needs a key with a provider-side spending limit.
2. **Where it runs:**
   - on the research machine first (labels only for research and event studies), with no production cost;
   - or in production after the audit.
   The recommendation is research machine first.

## 6. Order of work, when approved

1. Shared news table, ingestion, deduplication and rules (no AI). Measure the share of items the rules settle on
   a month of history.
2. Hand-label 200 items to measure the rules' precision.
3. AI labeling of the remainder under the ceilings, then agreement against hand labels.
4. Event study: do labeled categories precede unusual intraday range or volume, against matched sessions without
   news? Only a supported finding becomes visible as more than a descriptive label.
