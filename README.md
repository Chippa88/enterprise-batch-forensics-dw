# Northstar Retail & Logistics — Enterprise Batch Modernization & Decommission DW

A complete, self-contained **Data Warehousing & Business Intelligence** portfolio project demonstrating dimensional star-schema design, canonical entity attribution, complete-day coverage normalization, a deterministic 7-gate tri-state rules engine, automated data-quality verification, a Power BI semantic model + DAX library, and a zero-CDN interactive GitHub Pages dashboard.

> **100% Synthetic & Original:** All schemas, code, data centers, job definitions, and run histories are generated deterministically from scratch for the fictional company **Northstar Retail & Logistics**. Zero external runtime dependencies — runs out of the box on Python 3.10+ standard library + SQLite.

---

## 1-Command Quickstart

```bash
python run_demo.py
```

What this executes end-to-end (zero `pip install` required):
1. **Generates & loads** the SQLite star schema (`data/northstar_dw.sqlite`) with ~1,600 logical jobs, ~3,000 versioned definitions, directed dependency edges, ERP process chains, and ITSM context tickets.
2. **Runs the automated QA suite** (`src/qa_runner.py`), verifying DDL grain contracts, foreign keys, relationship cardinalities/fan-out, zero `NONE`-month rows, exact cross-grain run reconciliation, and G5 coverage invariants.
3. **Exports** all star tables and semantic views as Power BI-ready CSVs into `exports/powerbi/`.
4. **Builds** the zero-CDN, self-contained interactive dashboard at `docs/index.html` (open directly via `file://` or publish on GitHub Pages).

Run the unit & contract test suite:
```bash
python3 -m unittest discover -s tests -v
```

---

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

---

## Repository Layout

```text
.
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
│   ├── qa_runner.py            # Automated data quality & integrity suite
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
└── screens/                    # Verified desktop dashboard screenshots
```
