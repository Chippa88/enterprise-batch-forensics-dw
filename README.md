# Northstar Retail & Logistics — Enterprise Batch Modernization & Decommission DW

A complete, self-contained **Data Warehousing & Business Intelligence** portfolio project demonstrating dimensional star-schema design, canonical entity attribution, complete-day coverage normalization, a deterministic 7-gate tri-state rules engine, automated data-quality verification, a Power BI semantic model + DAX library, and a zero-CDN interactive GitHub Pages dashboard.

> **100% Synthetic & Original:** All schemas, code, data centers, job definitions, and run histories are generated deterministically from scratch for the fictional company **Northstar Retail & Logistics**. Zero external runtime dependencies — runs out of the box on Python 3.10+ standard library + SQLite.

---

## 1-Command Quickstart

```bash
python run_demo.py
```

What this executes end-to-end (zero `pip install` required):
1. **Streams & loads**: the generator writes raw run events incrementally to `data/raw_runs.ndjson`; the loader reads them back in fixed-size chunks (`--chunk-size`, default 5,000), stages them into `stg_raw_run`, and aggregates them into the SQLite star schema (`data/northstar_dw.sqlite`).
2. **Runs the automated QA suite** (`src/qa_runner.py`), verifying DDL grain contracts, foreign keys, relationship cardinalities/fan-out, zero `NONE`-month rows, exact cross-grain run reconciliation, G5 coverage invariants, and chunk-size invariance of the streaming ETL.
3. **Exports** all star tables and semantic views as Power BI-ready CSVs into `exports/powerbi/`.
4. **Emits** the single fact contract `facts_contract.json` (repo root) directly from the warehouse.
5. **Renders** the metrics block above and the zero-CDN, self-contained interactive dashboard at `docs/index.html` (open directly via `file://` or publish on GitHub Pages) from `facts_contract.json`.
6. **Runs the claims-audit gate**, failing the build if `facts_contract.json`, `docs/index.html`, or `README.md` disagree with each other or with SQLite.

Optional: `python run_demo.py --chunk-size 250` rebuilds with a different ingest chunk size (results are identical).

Run the unit, contract & claims-audit test suite:
```bash
python3 -m unittest discover -s tests -v
```

---

## Headline Metrics (auto-generated from `facts_contract.json`)

<!-- FACTS:BEGIN -->
<!-- Auto-generated from facts_contract.json by run_demo.py. Do not edit by hand. -->
| Metric | Value | Contract key |
|---|---:|---|
| Job definitions matched EXACT | 2,630 | attribution.EXACT |
| Job definitions reattributed UNIQUE_NAME_ORPHAN | 220 | attribution.UNIQUE_NAME_ORPHAN |
| Job definitions UNMAPPED (incl. generic-name guard) | 160 | attribution.UNMAPPED |
| coverage.all_dcs | 5 | coverage.all_dcs |
| coverage.full_condition_dcs | 3 | coverage.full_condition_dcs |
| Disposition: HOLD_INCOMPLETE_EVIDENCE | 234 | dispositions.HOLD_INCOMPLETE_EVIDENCE |
| Disposition: IGNORE_STRUCTURAL_ENDCAP | 52 | dispositions.IGNORE_STRUCTURAL_ENDCAP |
| Disposition: READY_TO_DECOMMISSION | 218 | dispositions.READY_TO_DECOMMISSION |
| Disposition: RETAIN | 1,068 | dispositions.RETAIN |
| Disposition: REVIEW_STALLED_CYCLIC | 28 | dispositions.REVIEW_STALLED_CYCLIC |
| Divested PROD opening partial month: covered days | 21 | divested_prod.opening_days_covered |
| divested_prod.opening_month_label | 2025-11* | divested_prod.opening_month_label |
| Divested PROD opening partial month: raw runs | 3,026 | divested_prod.opening_raw_runs |
| Divested PROD opening partial month: runs/covered day | 144.10 | divested_prod.opening_runs_per_covered_day |
| Divested PROD month before snapshot month: raw runs | 2,965 | divested_prod.previous_full_month_raw_runs |
| Divested PROD raw-total artificial cliff into snapshot month (%) | 54 | divested_prod.raw_cliff_drop_pct |
| Divested PROD snapshot partial month: covered days | 14 | divested_prod.snapshot_days_covered |
| divested_prod.snapshot_month_label | 2026-12* | divested_prod.snapshot_month_label |
| Divested PROD snapshot partial month: raw runs | 1,360 | divested_prod.snapshot_raw_runs |
| Divested PROD snapshot partial month: runs/covered day | 97.14 | divested_prod.snapshot_runs_per_covered_day |
| G5 = PASS in uncovered data centers | 0 | g5.pass_in_uncovered_dcs |
| G5 = UNKNOWN in uncovered data centers | 537 | g5.unknown_in_uncovered_dcs |
| gates.g1.FAIL | 912 | gates.g1.FAIL |
| gates.g1.PASS | 688 | gates.g1.PASS |
| gates.g1.UNKNOWN | 0 | gates.g1.UNKNOWN |
| gates.g2.FAIL | 952 | gates.g2.FAIL |
| gates.g2.PASS | 648 | gates.g2.PASS |
| gates.g2.UNKNOWN | 0 | gates.g2.UNKNOWN |
| gates.g3.FAIL | 904 | gates.g3.FAIL |
| gates.g3.PASS | 623 | gates.g3.PASS |
| gates.g3.UNKNOWN | 73 | gates.g3.UNKNOWN |
| gates.g4.FAIL | 610 | gates.g4.FAIL |
| gates.g4.PASS | 990 | gates.g4.PASS |
| gates.g4.UNKNOWN | 0 | gates.g4.UNKNOWN |
| gates.g5.FAIL | 524 | gates.g5.FAIL |
| gates.g5.PASS | 539 | gates.g5.PASS |
| gates.g5.UNKNOWN | 537 | gates.g5.UNKNOWN |
| gates.g6.FAIL | 121 | gates.g6.FAIL |
| gates.g6.PASS | 1,479 | gates.g6.PASS |
| gates.g6.UNKNOWN | 0 | gates.g6.UNKNOWN |
| gates.g7.FAIL | 213 | gates.g7.FAIL |
| gates.g7.PASS | 292 | gates.g7.PASS |
| gates.g7.UNKNOWN | 1,095 | gates.g7.UNKNOWN |
| Automated QA checks passed | 19 | qa.passed |
| Automated QA checks total | 19 | qa.total |
| Monthly-to-snapshot reconciliation discrepancies | 0 | reconciliation.discrepancies |
| Monthly total runs | 163,290 | reconciliation.monthly_total_runs |
| Snapshot total attributed runs | 163,290 | reconciliation.snapshot_total_runs |
| Directed dependency edges (bridge_job_condition) | 870 | row_counts.bridge_job_condition |
| Versioned job definitions (bridge_jobdef) | 3,010 | row_counts.bridge_jobdef |
| Data centers with FULL condition coverage | 3 | row_counts.dim_condition_coverage |
| Logical job x ERP process chain rows | 275 | row_counts.dim_erp_chain_map |
| Logical jobs (dim_job) | 1,600 | row_counts.dim_job |
| Calendar months (dim_month) | 16 | row_counts.dim_month |
| Snapshot activity rows | 1,600 | row_counts.fact_job_activity_snapshot |
| Assessment rows | 1,600 | row_counts.fact_job_assessment |
| Monthly run rows | 9,787 | row_counts.fact_job_run_monthly |
| ITSM context tickets (disconnected island) | 420 | row_counts.fact_ops_ticket_island |
| Raw run events staged from disk (stg_raw_run) | 75,380 | row_counts.stg_raw_run |
| Streaming ETL chunk size (rows) | 5,000 | streaming.chunk_size |
| Streaming ETL chunks read from disk | 16 | streaming.chunks_read |
| Streaming ETL largest chunk buffer (rows) | 5,000 | streaming.max_chunk_rows |
| streaming.raw_events_read | 75,380 | streaming.raw_events_read |
| streaming.raw_file_lines | 75,380 | streaming.raw_file_lines |
<!-- FACTS:END -->

## Architecture Overview

```text
+------------------------------------------------------------------------------+
|  1. Deterministic Seeded Generator (src/generator.py)                        |
|     5 Northstar DCs (3 FULL coverage, 2 UNCOVERED) | Mainframe + Distributed |
|     ~1,600 logical jobs | ~3,000 versioned jobdefs | Divested unit wind-down |
+--------------------------------------+---------------------------------------+
                                       |
                                       v
+------------------------------------------------------------------------------+
|  2. Canonical Attribution & Complete-Day Coverage (src/attribution.py,       |
|     Raw runs: generator --stream--> data/raw_runs.ndjson --chunks--> stg_raw_run |
|     src/coverage.py)                                                         |
|     - EXACT -> UNIQUE_NAME_ORPHAN -> UNMAPPED (generic-name fan-out guard)   |
|     - Single shared run rollup -> 0 snapshot-vs-monthly reconciliation drift |
|     - Complete days only (snapshot day excluded; separate PROD / NONPROD)    |
+--------------------------------------+---------------------------------------+
                                       |
                                       v
+------------------------------------------------------------------------------+
|  3. SQLite Star Schema (sql/schema.sql — "-- GRAIN:" enforced on all tables) |
|                                                                              |
|     [dim_job] <-----1:1----- [fact_job_activity_snapshot]                    |
|       ^   ^  ^                                                               |
|       |   |  +------1:1----- [fact_job_assessment] (7-Gate Tri-State Engine) |
|       |   +---------M:1----- [fact_job_run_monthly] ---M:1---> [dim_month]   |
|       |                                                                      |
|       +--M:1-- [bridge_jobdef]  |  [bridge_job_condition] (prod/cons edges)  |
|       +--M:1-- [dim_erp_chain_map] (logical grain, no instance duplication)  |
|       +--M:1-- [dim_condition_coverage] (explicit 3/5 FULL-coverage DCs)     |
|                                                                              |
|     [fact_ops_ticket_island]  (DISCONNECTED name-only ITSM context island;   |
|                                0 FKs; TREATAS context only, never in gates)  |
+--------------------------------------+---------------------------------------+
                                       |
                    +------------------+------------------+
                    v                                     v
+-----------------------------------+   +--------------------------------------+
|  4. Automated QA & Unit Tests     |   |  5. BI & Presentation Layer          |
|  + chunk-size invariance checks   |   |  facts_contract.json (single source) |
|  + claims-audit gate              |   |   -> README.md metrics block         |
|    (SQLite = contract = HTML =    |   |   -> docs/index.html data-fact KPIs  |
|     README, negative-tested)      |   |   -> embedded contract JSON          |
|  - PRAGMA foreign_key_check = 0   |   |  - exports/powerbi/*.csv             |
|  - Declared vs observed fan-out   |   |  - powerbi/semantic_model.json       |
|  - 0 rows in NONE-coverage months |   |  - powerbi/measures.dax              |
|  - 0 monthly/snapshot run drift   |   |  - docs/index.html (zero-CDN BI app) |
|  - 0 G5=PASS in uncovered DCs     |   |    * Live Normalized vs Raw toggle   |
+-----------------------------------+   +--------------------------------------+
```

---

## Key Architectural Decisions (Portfolio Summary)

1. **Explicit Grain Contracts Enforced in CI/Tests:** Every `CREATE TABLE` in `sql/schema.sql` must be immediately preceded by a `-- GRAIN:` comment, enforced automatically by `tests/test_schema_contract.py` and `src/qa_runner.py`.
2. **Single Canonical Attribution Module (`src/attribution.py`):** Versioned `jobdef_id` records from renamed or ad-hoc folders are reattributed (`UNIQUE_NAME_ORPHAN`) *only* when the name uniquely identifies one logical job within `(env, data_center)` **and** is not a generic utility name (`INIT_STEP`, `CLEANUP`, `FILE_WATCH`, etc.). Generic and ambiguous names stay `UNMAPPED` to prevent silent many-to-many fan-out. Because `bridge_jobdef`, `fact_job_activity_snapshot`, and `fact_job_run_monthly` share this exact attribution stream, cross-grain totals reconcile with **0 discrepancies**.
3. **Complete-Day Coverage Normalization (`src/coverage.py`):** `dim_month` tracks separate `PROD` and `NONPROD` complete covered days, explicitly excluding the snapshot day itself. Opening and snapshot months are flagged `PARTIAL` (`YYYY-MM*`) and out-of-window months are `NONE` (0 rows in `fact_job_run_monthly`, `BLANK()` in DAX). Normalizing the divested `LEGACY_WHOLESALE` unit by `runs_per_covered_day` eliminates the artificial partial-month drop-off cliff seen in raw monthly totals.
4. **Deterministic 7-Gate Tri-State Rules Engine (`src/rules_engine.py`):** Every gate (`G1..G7`) returns `PASS`, `FAIL`, or `UNKNOWN`, and `UNKNOWN` **never coerces to `PASS`**. In particular, `G5` (0 downstream consumers) is strictly gated by `dim_condition_coverage`: uncovered data centers return `UNKNOWN` rather than a false `PASS`. Structural cyclic end-caps are classified separately (`STRUCTURAL_IGNORE` when active in 30d; `STALLED_CYCLIC_REVIEW` when idle 30+ days).
5. **Disconnected ITSM Context Island:** `fact_ops_ticket_island` carries name-only ITSM tickets with **zero foreign keys** to `dim_job`. In Power BI, it is queried solely via `TREATAS` for analyst context and never participates in star joins or decommission verdicts.

6. **Chunked Disk-Streaming ETL:** Raw execution-run events are never held as a full in-memory list. The generator writes each event to the raw NDJSON file on disk as it is produced (flushed incrementally). The loader reads that file line-by-line in fixed-size chunks (configurable, default 5,000), inserts each chunk into the raw staging table, and feeds it to an incremental accumulator inside the single canonical attribution module. Only one chunk is resident at a time, so memory stays bounded regardless of run-history volume. The QA suite rebuilds the warehouse with chunk sizes 250, 5,000 and 1,000,000 and asserts the raw file and every table are identical.
7. **Single JSON Fact Contract + Claims-Audit Gate:** The root-level fact contract is computed directly from SQLite and holds every headline metric (row counts, attribution mix, dispositions, all 21 gate outcomes, reconciliation totals, G5 uncovered-DC counts, divested-unit normalized vs raw cliff metrics, streaming stats, QA pass counts). The demo renders the README metrics block and the dashboard KPI cards, QA strip and metrics ledger from that file, and embeds the contract verbatim in the dashboard. The claims-audit gate re-queries SQLite and parses both published surfaces, requiring 0 discrepancies; negative tests prove that mutating any number in the contract, the dashboard, or the README makes the gate fail.

---

## Repository Layout

```text
.
├── facts_contract.json         # Single authoritative headline-metrics contract (generated)
├── run_demo.py                 # 1-command end-to-end pipeline + QA + exports + dashboard
├── sql/
│   └── schema.sql              # SQLite / ANSI star schema + semantic views
├── src/
│   ├── config.py               # Seed, coverage windows, 5 fictional DCs, rules version
│   ├── coverage.py             # Complete-day coverage math (FULL / PARTIAL / NONE)
│   ├── attribution.py          # Canonical jobdef attribution + generic fan-out guard
│   ├── rules_engine.py         # Pure 7-gate tri-state engine + cyclic end-cap logic
│   ├── generator.py            # Deterministic synthetic Northstar dataset generator
│   ├── warehouse.py            # SQLite schema & ETL loader
│   ├── qa_runner.py            # Automated data quality, streaming & integrity suite
│   ├── facts_contract.py       # Fact contract emitter, README/dashboard rendering, claims audit
│   ├── exporter.py             # Power BI CSV exporter + dashboard JSON payload builder
│   ├── dashboard_builder.py    # Static zero-CDN HTML generator
│   └── dashboard_template.html # Executive BI HTML/CSS/SVG/JS template
├── powerbi/
│   ├── semantic_model.json     # Tabular semantic model spec (active/inactive rels + island)
│   └── measures.dax            # DAX measure library (Runs/Day, USERELATIONSHIP, TREATAS)
├── tests/
│   ├── test_coverage.py
│   ├── test_attribution.py
│   ├── test_rules_engine.py
│   └── test_schema_contract.py
├── exports/powerbi/            # Generated CSVs ready for Power BI Desktop
├── docs/index.html             # Generated zero-CDN interactive dashboard (GitHub Pages)
├── data/raw_runs.ndjson        # Generated raw run stream (chunked disk-streaming ETL input)
└── screens/                    # Verified desktop dashboard screenshots
```
