"""Central configuration for the Northstar Retail & Logistics DW portfolio demo."""

from __future__ import annotations

from datetime import date
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SQL_SCHEMA_PATH = PROJECT_ROOT / "sql" / "schema.sql"
DATA_DIR = PROJECT_ROOT / "data"
DB_PATH = DATA_DIR / "northstar_dw.sqlite"
EXPORTS_DIR = PROJECT_ROOT / "exports" / "powerbi"
DOCS_DIR = PROJECT_ROOT / "docs"
DASHBOARD_HTML_PATH = DOCS_DIR / "index.html"

SEED = 20261215
RULES_VERSION = "v1.0.0"

# Snapshot taken on Dec 15, 2026. Only COMPLETE days strictly before snapshot_date are counted.
SNAPSHOT_DATE = date(2026, 12, 15)

# PROD window: 2025-11-10 through 2026-12-14 inclusive = exactly 400 complete days.
# Opening month 2025-11 (21 days) and snapshot month 2026-12 (14 days) are PARTIAL.
PROD_WINDOW_START = date(2025, 11, 10)

# NONPROD window: 2026-06-18 through 2026-12-14 inclusive = exactly 180 complete days.
# Opening month 2026-06 (13 days) and snapshot month 2026-12 (14 days) are PARTIAL.
NONPROD_WINDOW_START = date(2026, 6, 18)

# dim_month calendar range intentionally includes NONE-coverage bookend months (2025-10 and 2027-01).
CALENDAR_START_YM = (2025, 10)
CALENDAR_END_YM = (2027, 1)

# 5 fictional Northstar Retail & Logistics data centers (3 FULL coverage, 2 UNCOVERED).
DATA_CENTERS = (
    {"code": "NS-DC-EAST", "platform": "MAINFRAME", "condition_coverage": "FULL", "source_system": "NS-SCHED-MF-E1"},
    {"code": "NS-DC-CENTRAL", "platform": "DISTRIBUTED", "condition_coverage": "FULL", "source_system": "NS-SCHED-DIST-C1"},
    {"code": "NS-DC-WEST", "platform": "DISTRIBUTED", "condition_coverage": "FULL", "source_system": "NS-SCHED-DIST-W1"},
    {"code": "NS-DC-NORTH", "platform": "MAINFRAME", "condition_coverage": "UNCOVERED", "source_system": None},
    {"code": "NS-DC-SOUTH", "platform": "DISTRIBUTED", "condition_coverage": "UNCOVERED", "source_system": None},
)

FULL_COVERAGE_DCS = frozenset(
    dc["code"] for dc in DATA_CENTERS if dc["condition_coverage"] == "FULL"
)

DOMAINS = (
    "STORE_POS",
    "SUPPLY_CHAIN",
    "FINANCE_GL",
    "ECOMMERCE",
    "WAREHOUSE_WMS",
    "MERCHANDISING",
    "LEGACY_WHOLESALE",  # Divested business unit
)

OWNER_TEAMS = (
    "Core Retail Batch",
    "Supply Chain Eng",
    "Enterprise Finance Ops",
    "Digital Commerce Platform",
    "Distribution Systems",
    "Legacy Transition Office",
)

# Generic names that MUST NOT be orphan-reattributed (fan-out protection).
GENERIC_JOB_NAMES = frozenset(
    {
        "INIT_STEP",
        "CLEANUP",
        "FILE_WATCH",
        "ARCHIVE_LOG",
        "PRE_CHECK",
        "HEARTBEAT",
        "END_MARKER",
    }
)

# Repeated structural cyclic end-cap job names.
CYCLIC_ENDCAP_NAMES = (
    "CYC_START_CAP",
    "CYC_END_CAP",
    "CYC_WINDOW_GUARD",
)

# Chunked disk-streaming ETL: raw run events are streamed to NDJSON on disk and
# ingested/aggregated in fixed-size chunks (bounded RAM).
RAW_RUNS_PATH = DATA_DIR / "raw_runs.ndjson"
DEFAULT_CHUNK_SIZE = 5000
STREAMING_STATS_PATH = DATA_DIR / "streaming_stats.json"

# Single JSON fact contract (authoritative headline metrics).
FACTS_CONTRACT_PATH = PROJECT_ROOT / "facts_contract.json"
README_PATH = PROJECT_ROOT / "README.md"
