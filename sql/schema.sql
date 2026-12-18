-- Northstar Retail & Logistics — Batch Modernization & Decommission Star Schema
-- Engine: SQLite 3 (ANSI-compatible DDL)
-- Contract: Every CREATE TABLE MUST be preceded immediately by a "-- GRAIN:" comment.

PRAGMA foreign_keys = ON;

-- ============================================================================
-- DIMENSIONS & BRIDGES
-- ============================================================================

-- GRAIN: 1 row per logical job (env, data_center, folder, job_name)
CREATE TABLE dim_job (
    job_key                INTEGER PRIMARY KEY,
    env                    TEXT NOT NULL CHECK (env IN ('PROD', 'NONPROD')),
    data_center            TEXT NOT NULL,
    platform               TEXT NOT NULL CHECK (platform IN ('MAINFRAME', 'DISTRIBUTED')),
    domain                 TEXT NOT NULL,
    folder                 TEXT NOT NULL,
    job_name               TEXT NOT NULL,
    instance_count         INTEGER NOT NULL CHECK (instance_count >= 0),
    dummy_instance_count   INTEGER NOT NULL CHECK (dummy_instance_count >= 0 AND dummy_instance_count <= instance_count),
    is_cyclic_endcap       INTEGER NOT NULL CHECK (is_cyclic_endcap IN (0, 1)),
    is_protected_gate      INTEGER NOT NULL CHECK (is_protected_gate IN (0, 1)),
    is_divested_unit       INTEGER NOT NULL CHECK (is_divested_unit IN (0, 1)),
    owner_team             TEXT NOT NULL,
    last_modified_date     TEXT,
    last_ordered_date      TEXT,
    owner_signoff_status   TEXT NOT NULL CHECK (owner_signoff_status IN ('APPROVED', 'REJECTED', 'PENDING')),
    UNIQUE (env, data_center, folder, job_name)
);

-- GRAIN: 1 row per versioned job definition (jobdef_id) mapped to logical job_key (nullable when UNMAPPED)
CREATE TABLE bridge_jobdef (
    jobdef_id              INTEGER PRIMARY KEY,
    job_key                INTEGER REFERENCES dim_job(job_key),
    match_type             TEXT NOT NULL CHECK (match_type IN ('EXACT', 'UNIQUE_NAME_ORPHAN', 'UNMAPPED')),
    raw_env                TEXT NOT NULL CHECK (raw_env IN ('PROD', 'NONPROD')),
    raw_data_center        TEXT NOT NULL,
    raw_folder             TEXT NOT NULL,
    raw_job_name           TEXT NOT NULL,
    version_num            INTEGER NOT NULL CHECK (version_num >= 1),
    CHECK (
        (match_type = 'UNMAPPED' AND job_key IS NULL)
        OR (match_type IN ('EXACT', 'UNIQUE_NAME_ORPHAN') AND job_key IS NOT NULL)
    )
);

-- GRAIN: 1 row per calendar month (YYYY-MM) with separate PROD and NONPROD complete-day coverage
CREATE TABLE dim_month (
    month_key              TEXT PRIMARY KEY CHECK (length(month_key) = 7),
    year_num               INTEGER NOT NULL,
    month_num              INTEGER NOT NULL CHECK (month_num BETWEEN 1 AND 12),
    days_in_month          INTEGER NOT NULL CHECK (days_in_month BETWEEN 28 AND 31),
    prod_days_covered      INTEGER NOT NULL CHECK (prod_days_covered >= 0 AND prod_days_covered <= days_in_month),
    prod_coverage          TEXT NOT NULL CHECK (prod_coverage IN ('FULL', 'PARTIAL', 'NONE')),
    nonprod_days_covered   INTEGER NOT NULL CHECK (nonprod_days_covered >= 0 AND nonprod_days_covered <= days_in_month),
    nonprod_coverage       TEXT NOT NULL CHECK (nonprod_coverage IN ('FULL', 'PARTIAL', 'NONE'))
);

-- GRAIN: 1 row per data center with verified FULL condition dependency coverage
CREATE TABLE dim_condition_coverage (
    data_center            TEXT PRIMARY KEY,
    coverage_level         TEXT NOT NULL CHECK (coverage_level = 'FULL'),
    verified_date          TEXT NOT NULL,
    source_system          TEXT NOT NULL
);

-- GRAIN: 1 row per directed producer -> consumer dependency edge (producer_job_key, consumer_job_key, condition_name)
CREATE TABLE bridge_job_condition (
    producer_job_key       INTEGER NOT NULL REFERENCES dim_job(job_key),
    consumer_job_key       INTEGER NOT NULL REFERENCES dim_job(job_key),
    condition_name         TEXT NOT NULL,
    data_center            TEXT NOT NULL,
    PRIMARY KEY (producer_job_key, consumer_job_key, condition_name),
    CHECK (producer_job_key <> consumer_job_key)
);

-- GRAIN: 1 row per logical job x ERP process chain (collapsed without instance duplication)
CREATE TABLE dim_erp_chain_map (
    job_key                INTEGER NOT NULL REFERENCES dim_job(job_key),
    process_chain_id       TEXT NOT NULL,
    erp_module             TEXT NOT NULL,
    chain_criticality      TEXT NOT NULL CHECK (chain_criticality IN ('TIER1', 'TIER2', 'TIER3')),
    PRIMARY KEY (job_key, process_chain_id)
);

-- ============================================================================
-- FACTS & DISCONNECTED CONTEXT ISLAND
-- ============================================================================

-- GRAIN: 1 row per candidate logical job x snapshot_date
CREATE TABLE fact_job_activity_snapshot (
    job_key                INTEGER NOT NULL REFERENCES dim_job(job_key),
    snapshot_date          TEXT NOT NULL,
    runs_in_400d           INTEGER NOT NULL CHECK (runs_in_400d >= 0),
    runs_in_30d            INTEGER NOT NULL CHECK (runs_in_30d >= 0 AND runs_in_30d <= runs_in_400d),
    total_attributed_runs  INTEGER NOT NULL CHECK (total_attributed_runs >= 0),
    last_run_date          TEXT,
    PRIMARY KEY (job_key, snapshot_date)
);

-- GRAIN: 1 row per candidate logical job x calendar month (complete covered days only; 0 rows in NONE-coverage months)
CREATE TABLE fact_job_run_monthly (
    job_key                INTEGER NOT NULL REFERENCES dim_job(job_key),
    month_key              TEXT NOT NULL REFERENCES dim_month(month_key),
    run_count              INTEGER NOT NULL CHECK (run_count >= 0),
    PRIMARY KEY (job_key, month_key)
);

-- GRAIN: 1 row per candidate logical job x rules_version
CREATE TABLE fact_job_assessment (
    job_key                INTEGER NOT NULL REFERENCES dim_job(job_key),
    rules_version          TEXT NOT NULL,
    snapshot_date          TEXT NOT NULL,
    g1_zero_runs_400d      TEXT NOT NULL CHECK (g1_zero_runs_400d IN ('PASS', 'FAIL', 'UNKNOWN')),
    g2_all_dummy           TEXT NOT NULL CHECK (g2_all_dummy IN ('PASS', 'FAIL', 'UNKNOWN')),
    g3_not_ordered_30d     TEXT NOT NULL CHECK (g3_not_ordered_30d IN ('PASS', 'FAIL', 'UNKNOWN')),
    g4_untouched_180d      TEXT NOT NULL CHECK (g4_untouched_180d IN ('PASS', 'FAIL', 'UNKNOWN')),
    g5_zero_downstream     TEXT NOT NULL CHECK (g5_zero_downstream IN ('PASS', 'FAIL', 'UNKNOWN')),
    g6_not_protected       TEXT NOT NULL CHECK (g6_not_protected IN ('PASS', 'FAIL', 'UNKNOWN')),
    g7_owner_signoff       TEXT NOT NULL CHECK (g7_owner_signoff IN ('PASS', 'FAIL', 'UNKNOWN')),
    cyclic_disposition     TEXT NOT NULL CHECK (cyclic_disposition IN ('NOT_CYCLIC', 'STRUCTURAL_IGNORE', 'STALLED_CYCLIC_REVIEW')),
    overall_disposition    TEXT NOT NULL CHECK (overall_disposition IN (
        'READY_TO_DECOMMISSION',
        'HOLD_INCOMPLETE_EVIDENCE',
        'RETAIN',
        'IGNORE_STRUCTURAL_ENDCAP',
        'REVIEW_STALLED_CYCLIC'
    )),
    pass_count             INTEGER NOT NULL CHECK (pass_count BETWEEN 0 AND 7),
    fail_count             INTEGER NOT NULL CHECK (fail_count BETWEEN 0 AND 7),
    unknown_count          INTEGER NOT NULL CHECK (unknown_count BETWEEN 0 AND 7),
    PRIMARY KEY (job_key, rules_version),
    CHECK (pass_count + fail_count + unknown_count = 7)
);

-- Disconnected name-only ITSM context island: intentionally has NO foreign key to dim_job
-- and MUST NEVER join directly to dim_job in the star schema or drive any gate verdict.
-- GRAIN: 1 row per ITSM operational ticket (disconnected name-only context island)
CREATE TABLE fact_ops_ticket_island (
    ticket_id              TEXT PRIMARY KEY,
    job_name               TEXT NOT NULL,
    ticket_type            TEXT NOT NULL CHECK (ticket_type IN ('INCIDENT', 'CHANGE', 'PROBLEM', 'SERVICE_REQ')),
    status                 TEXT NOT NULL CHECK (status IN ('OPEN', 'IN_PROGRESS', 'RESOLVED', 'CLOSED')),
    opened_date            TEXT NOT NULL,
    summary                TEXT NOT NULL
);

-- Raw landing/staging table: raw execution-run events loaded from data/raw_runs.ndjson
-- in fixed-size chunks BEFORE canonical attribution (includes snapshot-day,
-- out-of-window, and unmapped-jobdef events that the facts later exclude).
-- GRAIN: 1 row per raw execution-run event as emitted by the synthetic generator (pre-attribution)
CREATE TABLE stg_raw_run (
    raw_run_seq            INTEGER PRIMARY KEY,
    jobdef_id              INTEGER NOT NULL REFERENCES bridge_jobdef(jobdef_id),
    run_date               TEXT NOT NULL,
    run_count              INTEGER NOT NULL CHECK (run_count >= 0)
);

-- ============================================================================
-- INDEXES
-- ============================================================================

CREATE INDEX idx_bridge_jobdef_job_key ON bridge_jobdef(job_key);
CREATE INDEX idx_bridge_jobdef_match_type ON bridge_jobdef(match_type);
CREATE INDEX idx_cond_producer ON bridge_job_condition(producer_job_key);
CREATE INDEX idx_cond_consumer ON bridge_job_condition(consumer_job_key);
CREATE INDEX idx_monthly_month ON fact_job_run_monthly(month_key);
CREATE INDEX idx_ticket_job_name ON fact_ops_ticket_island(job_name);

-- ============================================================================
-- SEMANTIC VIEWS
-- ============================================================================

CREATE VIEW vw_job_assessment AS
WITH downstream_counts AS (
    SELECT producer_job_key AS job_key, COUNT(*) AS downstream_consumer_count
    FROM bridge_job_condition
    GROUP BY producer_job_key
),
upstream_counts AS (
    SELECT consumer_job_key AS job_key, COUNT(*) AS upstream_producer_count
    FROM bridge_job_condition
    GROUP BY consumer_job_key
),
erp_counts AS (
    SELECT job_key, COUNT(*) AS erp_chain_count
    FROM dim_erp_chain_map
    GROUP BY job_key
)
SELECT
    j.job_key,
    j.env,
    j.data_center,
    CASE WHEN cc.data_center IS NOT NULL THEN 'FULL' ELSE 'UNCOVERED' END AS condition_coverage,
    j.platform,
    j.domain,
    j.folder,
    j.job_name,
    j.owner_team,
    j.instance_count,
    j.dummy_instance_count,
    j.is_cyclic_endcap,
    j.is_protected_gate,
    j.is_divested_unit,
    j.last_modified_date,
    j.last_ordered_date,
    j.owner_signoff_status,
    s.snapshot_date,
    s.runs_in_400d,
    s.runs_in_30d,
    s.total_attributed_runs,
    s.last_run_date,
    COALESCE(up.upstream_producer_count, 0) AS upstream_producer_count,
    COALESCE(dn.downstream_consumer_count, 0) AS downstream_consumer_count,
    COALESCE(ec.erp_chain_count, 0) AS erp_chain_count,
    a.rules_version,
    a.g1_zero_runs_400d,
    a.g2_all_dummy,
    a.g3_not_ordered_30d,
    a.g4_untouched_180d,
    a.g5_zero_downstream,
    a.g6_not_protected,
    a.g7_owner_signoff,
    a.cyclic_disposition,
    a.overall_disposition,
    a.pass_count,
    a.fail_count,
    a.unknown_count
FROM fact_job_assessment a
JOIN dim_job j ON j.job_key = a.job_key
JOIN fact_job_activity_snapshot s
  ON s.job_key = a.job_key AND s.snapshot_date = a.snapshot_date
LEFT JOIN dim_condition_coverage cc ON cc.data_center = j.data_center
LEFT JOIN upstream_counts up ON up.job_key = j.job_key
LEFT JOIN downstream_counts dn ON dn.job_key = j.job_key
LEFT JOIN erp_counts ec ON ec.job_key = j.job_key;

CREATE VIEW vw_divested_unit_monthly AS
SELECT
    m.month_key,
    j.env,
    CASE
        WHEN j.env = 'PROD' THEN m.prod_days_covered
        ELSE m.nonprod_days_covered
    END AS days_covered,
    CASE
        WHEN j.env = 'PROD' THEN m.prod_coverage
        ELSE m.nonprod_coverage
    END AS coverage_status,
    CASE
        WHEN (j.env = 'PROD' AND m.prod_coverage = 'PARTIAL')
          OR (j.env = 'NONPROD' AND m.nonprod_coverage = 'PARTIAL')
        THEN m.month_key || '*'
        ELSE m.month_key
    END AS month_label,
    COUNT(DISTINCT f.job_key) AS active_jobs,
    SUM(f.run_count) AS total_runs,
    ROUND(
        SUM(f.run_count) * 1.0 / NULLIF(
            CASE
                WHEN j.env = 'PROD' THEN m.prod_days_covered
                ELSE m.nonprod_days_covered
            END,
            0
        ),
        2
    ) AS runs_per_covered_day
FROM fact_job_run_monthly f
JOIN dim_job j ON j.job_key = f.job_key
JOIN dim_month m ON m.month_key = f.month_key
WHERE j.is_divested_unit = 1
GROUP BY
    m.month_key,
    j.env,
    days_covered,
    coverage_status,
    month_label
ORDER BY m.month_key, j.env;
