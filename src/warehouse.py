"""SQLite warehouse loader orchestrating schema, canonical attribution, and 7-gate assessment."""

from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from datetime import date
from pathlib import Path

from .attribution import (
    LogicalJobRef,
    StreamingStats,
    attribute_jobdefs,
    rollup_attributed_runs_from_disk,
)
from .config import (
    CALENDAR_END_YM,
    CALENDAR_START_YM,
    DATA_CENTERS,
    DB_PATH,
    DEFAULT_CHUNK_SIZE,
    RAW_RUNS_PATH,
    STREAMING_STATS_PATH,
    FULL_COVERAGE_DCS,
    NONPROD_WINDOW_START,
    PROD_WINDOW_START,
    RULES_VERSION,
    SEED,
    SNAPSHOT_DATE,
    SQL_SCHEMA_PATH,
)
from .coverage import generate_dim_month_rows
from .generator import SyntheticDataset, generate_dataset
from .rules_engine import GateInput, evaluate_job


def _parse_iso(val: str | None) -> date | None:
    return date.fromisoformat(val) if val else None


def build_warehouse(
    db_path: Path = DB_PATH,
    schema_path: Path = SQL_SCHEMA_PATH,
    seed: int = SEED,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    raw_runs_path: Path | None = None,
    stats_path: Path | None = None,
) -> dict[str, int]:
    """Build the SQLite star schema database from scratch and return key table row counts.

    Chunked disk-streaming ETL:
      1. generate_dataset streams raw run events to raw_runs_path (NDJSON) as they are produced.
      2. Raw runs are read back from disk in chunks of chunk_size rows, loaded into
         stg_raw_run chunk-by-chunk, and aggregated by the canonical attribution module.
    Only one chunk (<= chunk_size rows) is resident in memory at any time.
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    raw_runs_path = Path(raw_runs_path) if raw_runs_path is not None else db_path.parent / RAW_RUNS_PATH.name
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()

    dataset: SyntheticDataset = generate_dataset(seed=seed, raw_runs_path=raw_runs_path)

    # Canonical attribution shared across bridge_jobdef, snapshot, and monthly facts
    logical_refs = [
        LogicalJobRef(
            job_key=j.job_key,
            env=j.env,
            data_center=j.data_center,
            folder=j.folder,
            job_name=j.job_name,
        )
        for j in dataset.jobs
    ]
    attributed_jobdefs = attribute_jobdefs(logical_refs, dataset.raw_jobdefs)
    # The connection is opened before streaming so raw chunks can be staged into SQLite.
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.executescript(schema_path.read_text(encoding="utf-8"))

    # Parent rows must exist before raw runs are staged (stg_raw_run.jobdef_id -> bridge_jobdef).
    with conn:
        conn.executemany(
            """
            INSERT INTO dim_job (
                job_key, env, data_center, platform, domain, folder, job_name,
                instance_count, dummy_instance_count, is_cyclic_endcap,
                is_protected_gate, is_divested_unit, owner_team,
                last_modified_date, last_ordered_date, owner_signoff_status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    j.job_key, j.env, j.data_center, j.platform, j.domain, j.folder, j.job_name,
                    j.instance_count, j.dummy_instance_count, j.is_cyclic_endcap,
                    j.is_protected_gate, j.is_divested_unit, j.owner_team,
                    j.last_modified_date, j.last_ordered_date, j.owner_signoff_status,
                )
                for j in dataset.jobs
            ],
        )
        conn.executemany(
            """
            INSERT INTO bridge_jobdef (
                jobdef_id, job_key, match_type, raw_env, raw_data_center,
                raw_folder, raw_job_name, version_num
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    a.jobdef_id, a.job_key, a.match_type, a.raw_env,
                    a.raw_data_center, a.raw_folder, a.raw_job_name, a.version_num,
                )
                for a in attributed_jobdefs
            ],
        )

    seq = 0

    def stage_chunk(chunk) -> int:
        nonlocal seq
        rows = []
        for ev in chunk:
            seq += 1
            rows.append((seq, ev.jobdef_id, ev.run_date.isoformat(), ev.run_count))
        with conn:
            conn.executemany(
                "INSERT INTO stg_raw_run (raw_run_seq, jobdef_id, run_date, run_count) VALUES (?, ?, ?, ?)",
                rows,
            )
        return len(rows)

    snapshot_rows, monthly_rows, stream_stats = rollup_attributed_runs_from_disk(
        raw_runs_path=raw_runs_path,
        logical_jobs=logical_refs,
        attributed_jobdefs=attributed_jobdefs,
        prod_window_start=PROD_WINDOW_START,
        nonprod_window_start=NONPROD_WINDOW_START,
        snapshot_date=SNAPSHOT_DATE,
        chunk_size=chunk_size,
        staging_loader=stage_chunk,
    )
    if stream_stats.raw_events_read != dataset.raw_run_count:
        raise RuntimeError(
            f"Raw run stream mismatch: generated {dataset.raw_run_count}, read {stream_stats.raw_events_read}"
        )
    stats_out = Path(stats_path) if stats_path is not None else db_path.parent / "streaming_stats.json"
    stats_out.write_text(json.dumps(stream_stats.__dict__, indent=2) + "\n", encoding="utf-8")

    dim_month_rows = generate_dim_month_rows(
        start_ym=CALENDAR_START_YM,
        end_ym=CALENDAR_END_YM,
        prod_window_start=PROD_WINDOW_START,
        nonprod_window_start=NONPROD_WINDOW_START,
        snapshot_date=SNAPSHOT_DATE,
    )

    # Compute downstream consumer counts for G5
    downstream_counts: dict[int, int] = defaultdict(int)
    for edge in dataset.conditions:
        downstream_counts[edge.producer_job_key] += 1

    snapshot_by_job = {s.job_key: s for s in snapshot_rows}

    # Evaluate 7-gate tri-state rules engine for every logical job
    assessments = []
    for j in dataset.jobs:
        snap = snapshot_by_job[j.job_key]
        gate_input = GateInput(
            job_key=j.job_key,
            data_center=j.data_center,
            instance_count=j.instance_count,
            dummy_instance_count=j.dummy_instance_count,
            is_cyclic_endcap=bool(j.is_cyclic_endcap),
            is_protected_gate=bool(j.is_protected_gate),
            last_modified_date=_parse_iso(j.last_modified_date),
            last_ordered_date=_parse_iso(j.last_ordered_date),
            owner_signoff_status=j.owner_signoff_status,
            runs_in_400d=snap.runs_in_400d,
            runs_in_30d=snap.runs_in_30d,
            downstream_consumer_count=downstream_counts.get(j.job_key, 0),
        )
        assessments.append(
            evaluate_job(
                inp=gate_input,
                snapshot_date=SNAPSHOT_DATE,
                full_coverage_dcs=FULL_COVERAGE_DCS,
                rules_version=RULES_VERSION,
            )
        )

    try:

        with conn:
            conn.executemany(
                """
                INSERT INTO dim_month (
                    month_key, year_num, month_num, days_in_month,
                    prod_days_covered, prod_coverage,
                    nonprod_days_covered, nonprod_coverage
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        m.month_key, m.year_num, m.month_num, m.days_in_month,
                        m.prod_days_covered, m.prod_coverage,
                        m.nonprod_days_covered, m.nonprod_coverage,
                    )
                    for m in dim_month_rows
                ],
            )

            conn.executemany(
                """
                INSERT INTO dim_condition_coverage (
                    data_center, coverage_level, verified_date, source_system
                ) VALUES (?, ?, ?, ?)
                """,
                [
                    (
                        dc["code"],
                        dc["condition_coverage"],
                        SNAPSHOT_DATE.isoformat(),
                        dc["source_system"],
                    )
                    for dc in DATA_CENTERS
                    if dc["condition_coverage"] == "FULL"
                ],
            )

            conn.executemany(
                """
                INSERT INTO bridge_job_condition (
                    producer_job_key, consumer_job_key, condition_name, data_center
                ) VALUES (?, ?, ?, ?)
                """,
                [
                    (e.producer_job_key, e.consumer_job_key, e.condition_name, e.data_center)
                    for e in dataset.conditions
                ],
            )

            conn.executemany(
                """
                INSERT INTO dim_erp_chain_map (
                    job_key, process_chain_id, erp_module, chain_criticality
                ) VALUES (?, ?, ?, ?)
                """,
                [
                    (c.job_key, c.process_chain_id, c.erp_module, c.chain_criticality)
                    for c in dataset.erp_chains
                ],
            )

            conn.executemany(
                """
                INSERT INTO fact_job_activity_snapshot (
                    job_key, snapshot_date, runs_in_400d, runs_in_30d,
                    total_attributed_runs, last_run_date
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        s.job_key,
                        s.snapshot_date.isoformat(),
                        s.runs_in_400d,
                        s.runs_in_30d,
                        s.total_attributed_runs,
                        s.last_run_date.isoformat() if s.last_run_date else None,
                    )
                    for s in snapshot_rows
                ],
            )

            conn.executemany(
                """
                INSERT INTO fact_job_run_monthly (
                    job_key, month_key, run_count
                ) VALUES (?, ?, ?)
                """,
                [(m.job_key, m.month_key, m.run_count) for m in monthly_rows],
            )

            conn.executemany(
                """
                INSERT INTO fact_job_assessment (
                    job_key, rules_version, snapshot_date,
                    g1_zero_runs_400d, g2_all_dummy, g3_not_ordered_30d,
                    g4_untouched_180d, g5_zero_downstream, g6_not_protected,
                    g7_owner_signoff, cyclic_disposition, overall_disposition,
                    pass_count, fail_count, unknown_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        a.job_key, a.rules_version, a.snapshot_date.isoformat(),
                        a.g1_zero_runs_400d, a.g2_all_dummy, a.g3_not_ordered_30d,
                        a.g4_untouched_180d, a.g5_zero_downstream, a.g6_not_protected,
                        a.g7_owner_signoff, a.cyclic_disposition, a.overall_disposition,
                        a.pass_count, a.fail_count, a.unknown_count,
                    )
                    for a in assessments
                ],
            )

            conn.executemany(
                """
                INSERT INTO fact_ops_ticket_island (
                    ticket_id, job_name, ticket_type, status, opened_date, summary
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    (t.ticket_id, t.job_name, t.ticket_type, t.status, t.opened_date, t.summary)
                    for t in dataset.ops_tickets
                ],
            )

        counts: dict[str, int] = {}
        for tbl in (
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
            "stg_raw_run",
        ):
            counts[tbl] = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
        return counts
    finally:
        conn.close()
