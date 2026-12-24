# Research result contract (`research_result/v1`)

Compare, Discover and event analysis write `result.json` beside the Finding. The Finding remains the scientific record. The result contract is the UI-facing projection.

## Claim levels

| Level | Meaning |
|---|---|
| `descriptive` | Availability is unknown. Suitable for exploration only. |
| `exploratory` | Discover or exploratory Compare. Multiple testing uses Benjamini-Hochberg for Discover. |
| `independently_validated` | Confirmatory Compare or event Study on untouched data, with verified release dates and no revised-only values. |
| `validated_estimated_timing` | Confirmatory Compare on untouched data where at least one input has estimated release dates or latest-revised values. Never a Market Pattern. |

`research_claim` is `pit_validated`, `pit_estimated` or `descriptive_only` (`app/research/availability.py`). Compare results list plain-sentence `limitations` for each input whose timing is estimated or whose past values are revised.

## Fields

Each relationship includes dataset names, comparison period, direction, strength, observation counts, uncertainty, stability, validation status, chart series and a methodology reference.

Direction uses plain language: `move together`, `move oppositely`, or `unclear`. Event results use `higher than baseline` or `lower than baseline`.

Observation counts are paired updated observations. They are not statistically independent sample sizes.

Weak, null and insufficient-sample results are retained.

Explore fixtures for each claim and validation state live in `research/fixtures/explore/`. CadenceDesk queue mode stores a compact projection with at most 80 chart points.

## Methodology

- Correlation: `docs/research/CORRELATION.md` (`correlation/v2`)
- Event analysis: `docs/research/EVENT_STUDY.md`
