# Attention data (D2) and the first attention screen

**Conclusion.** Wikipedia pageviews add nothing measurable to price ranges, big-move odds or 5-session ranks in the period tested. Five scenarios were screened against `price_range/v2` (the experiment #0 baseline, since no estimator won). One passed the screen at t −2.28. On the full walk-forward it was *worse* than the base rate (t +2.85). Nothing goes forward. The holdout was not opened.

## Data added

| Source | What | Coverage | Point-in-time rule |
|---|---|---|---|
| Polygon ticker details (`?date=` last pit bar) | SIC code → 11 industry groups (`SIC_GROUPS`) | 1,457 of 1,576 tickers; 119 have no SIC code | Static: assumed constant over the panel (documented limit) |
| Wikidata P414/P249 → en.wikipedia | ticker → article | **1,129 of 1,576 mapped (71.6%)**; 37 ambiguous tickers skipped; 51 inactive (mostly acquired) | Current mapping; known mismaps exist (e.g. BECN → QXO) |
| Wikimedia REST per-article daily user views | `wiki_pv` | 1,089 articles, 4.0M rows, 2015-07 → 2026-11-29; 82% of pit_v3 rows | Day D is used from session D+1 (`strict: false`, `available_at = D+1`) |
| ApeWisdom all-stocks | Reddit mentions, upvotes, rank | Forward-only from 2026-11-30 (568 tickers on day 1) | `available_at` = fetch time; registry `join: false` until months of history exist |

Dataset `pit_v3` = pit_v2 + `industry` + `wiki_pv`. Content hash `cac89bea…`, built at commit 9d467ac (clean).

## Board (family `attention`, 7 trials)

| Scenario | Target | Stage | Model vs baseline | t | Verdict |
|---|---|---|---|---|---|
| attn_pv_spike_range5 | range_5s | screen | interval score +0.00011 vs v2 (worse) | +0.69 | no |
| attn_pv_trend_range21 | range_21s | screen | −0.00003 vs v2 | n/a (3 independent dates) | no |
| attn_pv_spike_bigmove5 | bigmove_5s | screen | Brier +0.000012 vs base rate (worse) | +0.36 | no |
| attn_pv_rank5 | rank_5s | screen | rank IC −0.0037 | −1.19 | no |
| attn_pv_sector_bigmove5 | bigmove_5s | screen | Brier −0.0000012 | −2.28 | passed screen |
| attn_pv_sector_bigmove5 | bigmove_5s | **full** (3 folds, 187 dates) | Brier **+0.000014 (worse)** | +2.85 | **rejected** |
| attn_pv_sector_bigmove5 | bigmove_5s | noise | +0.000004 | +2.22 | — |

The screen uses one fold (61 dates, 13 independent). A t of −2.3 among five screened ideas is the expected best-of-five by chance, and the full run reversed it.

## Reproduce

```
python -m app.research.alt_data industry | wiki-map | wiki-views     # resumable; Polygon paced at 12.5 s
python -m app.research.pit_features build-dataset --name pit_v3 --snapshot <snap.db>
python -m app.research.lab run attn_pv_spike_range5 attn_pv_trend_range21 attn_pv_spike_bigmove5 \
    attn_pv_sector_bigmove5 attn_pv_rank5 --screen --dataset pit_v3
python -m app.research.lab run attn_pv_sector_bigmove5 --full --dataset pit_v3
```

## Limits

- 21 months of panel and 9 months of tests: a weak attention effect could still exist.
- Industry is static; the Wikidata mapping is today's, so delisted names are under-mapped (mild survivorship in coverage, not in labels).
- ApeWisdom's terms are unpublished; it is collected for personal research only and isn't used yet.
