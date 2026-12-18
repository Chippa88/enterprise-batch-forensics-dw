"""Automated Data Quality & Integrity Runner for Northstar Retail & Logistics DW.

Validates:
1. PRAGMA foreign_key_check == 0 violations.
2. Declared vs observed cardinality across ALL relationships (max fan-out + orphans).
3. 0 monthly rows in NONE-coverage months (respecting PROD vs NONPROD coverage).
4. Exact monthly-to-snapshot run reconciliation (0 mismatches across all logical jobs).
5. 0 G5 = PASS outcomes in uncovered data centers.
6. UNKNOWN never coerces to READY_TO_DECOMMISSION.
7. Disconnected ITSM ticket island has 0 foreign keys in SQLite metadata.
8. Every CREATE TABLE in sql/schema.sql has a "-- GRAIN:" comment directly above it.
"""

from __future__ import annotations

import re
import sqlite3
import sys
from dataclasses import dataclass
from pathlib import Path

from .config import DB_PATH, SQL_SCHEMA_PATH


@dataclass(frozen=True)
class QACheckResult:
    name: str
    passed: bool
    detail: str


RELATIONSHIP_CONTRACTS = (
    # (child_table, child_col, parent_table, parent_col, declared_cardinality, allow_null_fk, max_allowed_fanout)
    ("bridge_jobdef", "job_key", "dim_job", "job_key", "M:1 (nullable)", True, None),
    ("bridge_job_condition", "producer_job_key", "dim_job", "job_key", "M:1", False, None),
    ("bridge_job_condition", "consumer_job_key", "dim_job", "job_key", "M:1", False, None),
    ("dim_erp_chain_map", "job_key", "dim_job", "job_key", "M:1 (1:1/1:*)", False, None),
    ("fact_job_activity_snapshot", "job_key", "dim_job", "job_key", "1:1 per snapshot", False, 1),
    ("fact_job_run_monthly", "job_key", "dim_job", "job_key", "M:1", False, None),
    ("fact_job_run_monthly", "month_key", "dim_month", "month_key", "M:1", False, None),
    ("fact_job_assessment", "job_key", "dim_job", "job_key", "1:1 per rules_version", False, 1),
)


def check_grain_ddl_contract(schema_path: Path = SQL_SCHEMA_PATH) -> QACheckResult:
    lines = schema_path.read_text(encoding="utf-8").splitlines()
    missing: list[str] = []
    table_count = 0
    for idx, line in enumerate(lines):
        m = re.match(r"^\s*CREATE\s+TABLE\s+([a-zA-Z_][a-zA-Z0-9_]*)", line, re.IGNORECASE)
        if m:
            table_count += 1
            table_name = m.group(1)
            prev = lines[idx - 1].strip() if idx > 0 else ""
            if not prev.startswith("-- GRAIN:"):
                missing.append(table_name)
    passed = table_count > 0 and len(missing) == 0
    detail = (
        f"Verified {table_count} CREATE TABLE statements; all have '-- GRAIN:' directly above."
        if passed
        else f"Missing '-- GRAIN:' comment directly above: {', '.join(missing)}"
    )
    return QACheckResult(name="ddl_grain_contract", passed=passed, detail=detail)


def run_qa_suite(
    db_path: Path = DB_PATH,
    schema_path: Path = SQL_SCHEMA_PATH,
) -> list[QACheckResult]:
    results: list[QACheckResult] = []
    results.append(check_grain_ddl_contract(schema_path))

    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = ON;")

        # 1) PRAGMA foreign_key_check == 0
        fk_violations = conn.execute("PRAGMA foreign_key_check;").fetchall()
        results.append(
            QACheckResult(
                name="pragma_foreign_key_check",
                passed=len(fk_violations) == 0,
                detail=f"{len(fk_violations)} foreign key violations",
            )
        )

        # 2) Declared vs observed cardinality across ALL relationships (max fan-out + orphans)
        for child_tbl, child_col, parent_tbl, parent_col, declared, allow_null, max_allowed in RELATIONSHIP_CONTRACTS:
            orphans = conn.execute(
                f"""
                SELECT COUNT(*) FROM {child_tbl} c
                LEFT JOIN {parent_tbl} p ON c.{child_col} = p.{parent_col}
                WHERE c.{child_col} IS NOT NULL AND p.{parent_col} IS NULL
                """
            ).fetchone()[0]
            null_fks = conn.execute(
                f"SELECT COUNT(*) FROM {child_tbl} WHERE {child_col} IS NULL"
            ).fetchone()[0]
            max_fanout = conn.execute(
                f"""
                SELECT COALESCE(MAX(cnt), 0) FROM (
                    SELECT {child_col}, COUNT(*) AS cnt
                    FROM {child_tbl}
                    WHERE {child_col} IS NOT NULL
                    GROUP BY {child_col}
                )
                """
            ).fetchone()[0]

            ok = orphans == 0
            if not allow_null and null_fks > 0:
                ok = False
            if max_allowed is not None and max_fanout > max_allowed:
                ok = False

            results.append(
                QACheckResult(
                    name=f"cardinality_{child_tbl}_to_{parent_tbl}_{child_col}",
                    passed=ok,
                    detail=(
                        f"declared={declared}, observed_max_fanout={max_fanout}, "
                        f"orphans={orphans}, null_fks={null_fks}"
                    ),
                )
            )

        # 3) 0 monthly rows in NONE-coverage months (respecting PROD vs NONPROD)
        none_month_rows = conn.execute(
            """
            SELECT COUNT(*)
            FROM fact_job_run_monthly f
            JOIN dim_job j ON j.job_key = f.job_key
            JOIN dim_month m ON m.month_key = f.month_key
            WHERE (j.env = 'PROD' AND m.prod_coverage = 'NONE')
               OR (j.env = 'NONPROD' AND m.nonprod_coverage = 'NONE')
            """
        ).fetchone()[0]
        results.append(
            QACheckResult(
                name="zero_monthly_rows_in_none_coverage",
                passed=none_month_rows == 0,
                detail=f"{none_month_rows} monthly rows in NONE-coverage months",
            )
        )

        # 4) Exact monthly-to-snapshot run reconciliation (0 mismatches)
        recon_mismatches = conn.execute(
            """
            WITH monthly_sum AS (
                SELECT job_key, SUM(run_count) AS sum_monthly
                FROM fact_job_run_monthly
                GROUP BY job_key
            )
            SELECT COUNT(*)
            FROM fact_job_activity_snapshot s
            LEFT JOIN monthly_sum m ON m.job_key = s.job_key
            WHERE s.total_attributed_runs <> COALESCE(m.sum_monthly, 0)
            """
        ).fetchone()[0]
        total_snap_runs = conn.execute(
            "SELECT COALESCE(SUM(total_attributed_runs), 0) FROM fact_job_activity_snapshot"
        ).fetchone()[0]
        total_monthly_runs = conn.execute(
            "SELECT COALESCE(SUM(run_count), 0) FROM fact_job_run_monthly"
        ).fetchone()[0]
        results.append(
            QACheckResult(
                name="exact_monthly_to_snapshot_reconciliation",
                passed=recon_mismatches == 0 and total_snap_runs == total_monthly_runs,
                detail=(
                    f"mismatches={recon_mismatches}, "
                    f"snapshot_total_runs={total_snap_runs}, monthly_total_runs={total_monthly_runs}"
                ),
            )
        )

        # 5) 0 G5 = PASS in uncovered data centers
        g5_uncovered_pass = conn.execute(
            """
            SELECT COUNT(*)
            FROM fact_job_assessment a
            JOIN dim_job j ON j.job_key = a.job_key
            LEFT JOIN dim_condition_coverage cc ON cc.data_center = j.data_center
            WHERE cc.data_center IS NULL
              AND a.g5_zero_downstream = 'PASS'
            """
        ).fetchone()[0]
        g5_uncovered_unknown = conn.execute(
            """
            SELECT COUNT(*)
            FROM fact_job_assessment a
            JOIN dim_job j ON j.job_key = a.job_key
            LEFT JOIN dim_condition_coverage cc ON cc.data_center = j.data_center
            WHERE cc.data_center IS NULL
              AND a.g5_zero_downstream = 'UNKNOWN'
            """
        ).fetchone()[0]
        results.append(
            QACheckResult(
                name="zero_g5_pass_in_uncovered_dcs",
                passed=g5_uncovered_pass == 0 and g5_uncovered_unknown > 0,
                detail=(
                    f"g5_pass_in_uncovered_dcs={g5_uncovered_pass}, "
                    f"g5_unknown_in_uncovered_dcs={g5_uncovered_unknown}"
                ),
            )
        )

        # 6) UNKNOWN never coerces to READY_TO_DECOMMISSION
        coerced = conn.execute(
            """
            SELECT COUNT(*)
            FROM fact_job_assessment
            WHERE overall_disposition = 'READY_TO_DECOMMISSION'
              AND (unknown_count > 0 OR fail_count > 0 OR pass_count <> 7)
            """
        ).fetchone()[0]
        results.append(
            QACheckResult(
                name="unknown_never_coerces_to_ready",
                passed=coerced == 0,
                detail=f"invalid_ready_dispositions={coerced}",
            )
        )

        # 7) Disconnected ITSM ticket island has 0 FKs
        island_fks = conn.execute("PRAGMA foreign_key_list(fact_ops_ticket_island);").fetchall()
        results.append(
            QACheckResult(
                name="itsm_ticket_island_disconnected",
                passed=len(island_fks) == 0,
                detail=f"fact_ops_ticket_island foreign_keys={len(island_fks)}",
            )
        )

    finally:
        conn.close()

    return results


def main() -> int:
    results = run_qa_suite()
    passed_count = sum(1 for r in results if r.passed)
    print(f"=== Northstar DW Automated QA Suite ({passed_count}/{len(results)} PASS) ===")
    for r in results:
        tag = "PASS" if r.passed else "FAIL"
        print(f"  [{tag}] {r.name}: {r.detail}")
    return 0 if passed_count == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
