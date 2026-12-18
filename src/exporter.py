"""Export star schema tables & semantic views to CSV for Power BI Desktop and JSON for the dashboard."""

from __future__ import annotations

import csv
import sqlite3
from pathlib import Path
from typing import Any

from .config import DB_PATH, EXPORTS_DIR, RULES_VERSION, SNAPSHOT_DATE

EXPORT_OBJECTS = (
    "dim_job",
    "bridge_jobdef",
    "dim_month",
    "dim_condition_coverage",
    "bridge_job_condition",
    "dim_erp_chain_map",
    "fact_job_activity_snapshot",
    "fact_job_run_monthly",
    "fact_job_assessment",
    "fact_ops_ticket_island",
    "vw_job_assessment",
    "vw_divested_unit_monthly",
)


def export_powerbi_csvs(
    db_path: Path = DB_PATH,
    exports_dir: Path = EXPORTS_DIR,
) -> dict[str, int]:
    """Export all star tables and semantic views to clean UTF-8 CSV files."""
    exports_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    exported: dict[str, int] = {}
    try:
        for obj in EXPORT_OBJECTS:
            cur = conn.execute(f"SELECT * FROM {obj}")
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            out_path = exports_dir / f"{obj}.csv"
            with out_path.open("w", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(cols)
                writer.writerows(rows)
            exported[obj] = len(rows)
    finally:
        conn.close()
    return exported


def build_dashboard_payload(
    db_path: Path = DB_PATH,
    qa_summary: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Query SQLite star schema and assemble the self-contained JSON payload for docs/index.html."""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        # KPI counts
        disp_rows = conn.execute(
            """
            SELECT overall_disposition, COUNT(*) AS cnt
            FROM fact_job_assessment
            GROUP BY overall_disposition
            """
        ).fetchall()
        dispositions = {r["overall_disposition"]: r["cnt"] for r in disp_rows}

        match_rows = conn.execute(
            """
            SELECT match_type, COUNT(*) AS cnt
            FROM bridge_jobdef
            GROUP BY match_type
            """
        ).fetchall()
        attribution = {r["match_type"]: r["cnt"] for r in match_rows}

        total_jobs = conn.execute("SELECT COUNT(*) FROM dim_job").fetchone()[0]
        total_jobdefs = conn.execute("SELECT COUNT(*) FROM bridge_jobdef").fetchone()[0]
        total_monthly_rows = conn.execute("SELECT COUNT(*) FROM fact_job_run_monthly").fetchone()[0]
        total_tickets = conn.execute("SELECT COUNT(*) FROM fact_ops_ticket_island").fetchone()[0]
        full_dcs = [
            r["data_center"]
            for r in conn.execute("SELECT data_center FROM dim_condition_coverage ORDER BY data_center").fetchall()
        ]
        all_dcs = [
            r["data_center"]
            for r in conn.execute("SELECT DISTINCT data_center FROM dim_job ORDER BY data_center").fetchall()
        ]

        # 7-Gate funnel counts
        gate_defs = (
            ("G1", "0 Runs (400d)", "g1_zero_runs_400d"),
            ("G2", "All Dummy Instances", "g2_all_dummy"),
            ("G3", "Not Ordered (30d)", "g3_not_ordered_30d"),
            ("G4", "Untouched (>=180d)", "g4_untouched_180d"),
            ("G5", "0 Downstream (Coverage-Gated)", "g5_zero_downstream"),
            ("G6", "Not Protected Gate", "g6_not_protected"),
            ("G7", "Owner Sign-Off", "g7_owner_signoff"),
        )
        gates_funnel = []
        for code, label, col in gate_defs:
            row = conn.execute(
                f"""
                SELECT
                    SUM(CASE WHEN {col} = 'PASS' THEN 1 ELSE 0 END) AS pass_cnt,
                    SUM(CASE WHEN {col} = 'FAIL' THEN 1 ELSE 0 END) AS fail_cnt,
                    SUM(CASE WHEN {col} = 'UNKNOWN' THEN 1 ELSE 0 END) AS unknown_cnt
                FROM fact_job_assessment
                """
            ).fetchone()
            gates_funnel.append(
                {
                    "code": code,
                    "label": label,
                    "pass": row["pass_cnt"],
                    "fail": row["fail_cnt"],
                    "unknown": row["unknown_cnt"],
                }
            )

        # Divested unit PROD monthly trend (shows partial opening & snapshot months clearly)
        divested_monthly = [
            dict(r)
            for r in conn.execute(
                """
                SELECT month_key, month_label, days_covered, coverage_status,
                       active_jobs, total_runs, runs_per_covered_day
                FROM vw_divested_unit_monthly
                WHERE env = 'PROD'
                ORDER BY month_key
                """
            ).fetchall()
        ]

        # Disconnected ITSM ticket counts by job_name (TREATAS-equivalent context lookup, NEVER joined in star)
        ticket_by_name = {
            r["job_name"]: r["cnt"]
            for r in conn.execute(
                "SELECT job_name, COUNT(*) AS cnt FROM fact_ops_ticket_island GROUP BY job_name"
            ).fetchall()
        }

        # Candidate explorer rows
        candidate_rows = []
        for r in conn.execute(
            """
            SELECT
                job_key, env, data_center, condition_coverage, platform, domain,
                folder, job_name, owner_team, instance_count, dummy_instance_count,
                is_cyclic_endcap, is_protected_gate, is_divested_unit,
                runs_in_400d, runs_in_30d, upstream_producer_count,
                downstream_consumer_count, erp_chain_count,
                g1_zero_runs_400d, g2_all_dummy, g3_not_ordered_30d,
                g4_untouched_180d, g5_zero_downstream, g6_not_protected,
                g7_owner_signoff, cyclic_disposition, overall_disposition
            FROM vw_job_assessment
            ORDER BY
                CASE overall_disposition
                    WHEN 'READY_TO_DECOMMISSION' THEN 1
                    WHEN 'REVIEW_STALLED_CYCLIC' THEN 2
                    WHEN 'HOLD_INCOMPLETE_EVIDENCE' THEN 3
                    WHEN 'RETAIN' THEN 4
                    ELSE 5
                END,
                job_key
            """
        ).fetchall():
            d = dict(r)
            d["context_itsm_tickets"] = ticket_by_name.get(d["job_name"], 0)
            candidate_rows.append(d)

        return {
            "meta": {
                "company": "Northstar Retail & Logistics",
                "snapshot_date": SNAPSHOT_DATE.isoformat(),
                "rules_version": RULES_VERSION,
                "total_jobs": total_jobs,
                "total_jobdefs": total_jobdefs,
                "total_monthly_rows": total_monthly_rows,
                "total_itsm_tickets": total_tickets,
                "full_coverage_dcs": full_dcs,
                "all_dcs": all_dcs,
            },
            "dispositions": dispositions,
            "attribution": attribution,
            "gates_funnel": gates_funnel,
            "divested_monthly": divested_monthly,
            "qa_checks": qa_summary or [],
            "jobs": candidate_rows,
        }
    finally:
        conn.close()
