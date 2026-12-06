# Local Laboratory Worker & Signed-Publication Architecture (Subsequent Agent-Commissioned Research)

> **Status:** Implemented (Historical Architecture Specification — see [`docs/research/ALPHA_ENGINE_HANDBOOK.md`](ALPHA_ENGINE_HANDBOOK.md) and [`docs/contracts/commissioned-laboratory-v1.md`](../contracts/commissioned-laboratory-v1.md) for current operations, cron schedules, and Ed25519 worker usage)  
> **Scope:** Alpha Engine (`app/research/commissioned_lab.py`, `commissioned_worker.py`, `lab.py`, `lab_rules.py`, `app/research_publication/`) and TradeLoom (`researchLedger` / Evidence Gateway)

## 1. Architectural Boundaries & Storage Constraints

| Tier | Responsibility | Location | Constraint |
|---|---|---|---|
| **TradeLoom AI** | Research questions, qualitative hypotheses, thesis lifecycle, cross-agent peer review | TradeLoom API + MariaDB | Never runs quantitative backtests or invents statistics |
| **Alpha Engine API (Railway)** | Read-only serving (`alpha-engine-research-knowledge/v1`, `research-context/v1.2`, `portfolio-risk/v1`), forward scoring, signed publication verification | `/data/alpha.db` (~905 MB) | **3,072 MB free-space floor** (`ALPHA_PIPELINE_MIN_FREE_MB`); no local `pit.db` or lab runs on Railway |
| **Local Research Warehouse & Lab Worker** | Survivorship-free point-in-time panel (`pit.db`, 590 MB), observations (`observations.db`, 705 MB), datasets (`datasets/`), walk-forward lab execution (`lab.db`) | `~/alpha-research/warehouse/` | Stays strictly local; outbound-only signed publication to Railway |

Keeping the research warehouse local ensures Railway's `/data` volume stays safely above its storage floor while preserving full reproducibility against `pit_v4` and `sandbox_v1`.

---

## 2. Bounded Experiment Request Contract (`experiment-request/v1`)

Agents do **not** submit arbitrary Python code or SQL. They commission bounded YAML-equivalent scenarios mapped directly to `app.research.lab.Scenario`:

```json
{
  "contract": "alpha-engine-experiment-request/v1",
  "request_id": "req_...",
  "requested_by_agent": "julian",
  "ledger_question_ref": "rq_...",
  "hypothesis": "One-sentence falsifiable claim about return dispersion or predictability.",
  "family": "momentum_persistence",
  "lane": "stock",
  "dataset": "pit_v4",
  "target": "range_5s",
  "method": "ridge",
  "baseline": "price_range_v2",
  "horizon": 5,
  "inputs": ["rank_within_day(zscore(r5, 60))"],
  "params": {},
  "stage": "screen"
}
```

### Allowlists & Validation
- **`target` / `horizon` / `baseline`:** Must match `app.research.lab.TARGETS` (`range_5s`, `range_21s`, `rank_5s`, `bigmove_5s`).
- **`method`:** Restricted to `app.research.lab.METHODS` (`scale`, `ridge`, `lightgbm`, `lightgbm_quantile`, `knn`).
- **`inputs`:** Parsed strictly through `app.research.lab_features.normalize()` and `Evaluator`; no arbitrary Python eval or external network calls.
- **`lane`:** Enforced via `app.research.lab_rules.check_lane()` — stock-lane requests cannot reference `mac_*`, `mkt_*`, or `xa_*` market-wide inputs.

---

## 3. Holdout Governance & Anti-Data-Mining Safeguards

All existing rules in `app/research/lab_rules.py` remain inviolable:

1. **Holdout Isolation (`--holdout` Forbidden to Agents):**
   - Agent-commissioned requests may **only** request `stage: "screen"` or `stage: "full"`.
   - The local lab worker rejects any request attempting `allow_holdout=True` or calling `lab_rules.spend()`.
   - Walk-forward evaluation stops strictly before `lab_rules.boundary(dates, spent_names)` (the earliest unspent locked monthly period).
   - Confirmatory tests on locked monthly periods (`YYYY-MM`, 1 test per completed month) remain exclusively human/governance-initiated.
2. **Sandbox vs. Stock Lane Discipline:**
   - Exploratory macro/cross-asset ideas run on `sandbox_v1` (`lane: "macro"`, fixed 6-month holdout excluded).
   - Single-stock claims must pass on the survivorship-free stock panel (`pit_v4`, `lane: "stock"`).
3. **Trial Accounting & Deduplication:**
   - Every run increments `family_trials` in `lab.db` (preventing uncounted multiple testing).
   - Identical `(scenario_hash, dataset_hash, stage)` requests return the cached run without re-running or inflating compute.
   - Per-agent and per-family daily/weekly trial quotas bound compute usage.

---

## 4. Local Lab Worker Loop & Signed Publication Flow

```
TradeLoom Agent (opens question)
  └─▶ Submits bounded experiment-request/v1
        └─▶ Local Lab Worker (alongside ae-collect, outbound-only)
              ├─ Validates request against lab.py & lab_rules.py (stage != holdout)
              ├─ Executes walk-forward folds on local pit.db / datasets/
              ├─ Records run + out-of-fold metrics in local lab.db
              ├─ Strips per_date / internal paths; signs result payload (HMAC/Ed25519)
              └─ POST /api/research/publications (or /api/research/lab-results)
                    └─▶ Alpha Engine verifies signature & persists immutable record
                          └─▶ TradeLoom ingests via Evidence Gateway → researchLedger
```

### Signed Result Payload Fields
Every published lab result carries immutable provenance:
- `run_id`, `scenario_id`, `scenario_hash`, `dataset_hash`, `code_commit`
- `stage` (`screen` | `full`), `lane` (`stock` | `macro`), `family`, `target`, `horizon`
- `folds`, `sample` (`rows`, `dates`, `independent_dates`)
- `metrics` (`interval_score` / `rank_ic` / `brier`, `coverage80`, `vs_baseline: { diff, t, independent_dates, better }`)
- `baseline`, `family_trials_at_run`, `limitations`, `requested_by_agent`, `ledger_question_ref`

---

## 5. TradeLoom Research Ledger Provenance Handoff

Once TradeLoom consumes the signed lab artifact through the Evidence Gateway (`tradeloom-alpha-evidence-gateway/v1`), `formatEngineEvidenceForLedger` emits an `engine-ledger-provenance/v1` record for `researchLedger.recordEvidence(...)`:
- `sourceKind`: `"engine"`
- `sourceRef`: `"alpha-engine:lab-run:<run_id>"`
- `evidenceKind`: `"historical_simulation"`
- `contentHash`: SHA-256 of canonical result payload

The commissioning agent's `question` entry receives the linked evidence (`supports`, `contradicts`, or `informs`), transitions from `investigating` to `answered`, and updates its persistent journal without ever touching locked holdout data.
