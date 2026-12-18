"""Single canonical attribution module shared by bridge_jobdef, snapshot, and monthly facts.

Guarantees:
1. Exact (env, data_center, folder, job_name) matches resolve as EXACT.
2. Renamed/ad-hoc orphan definitions resolve as UNIQUE_NAME_ORPHAN *only* when:
   - job_name is NOT a generic name (fan-out guard), AND
   - exactly ONE logical job in the same (env, data_center) has that job_name.
3. All ambiguous or generic orphan definitions stay UNMAPPED (job_key = None).
4. Both fact_job_activity_snapshot and fact_job_run_monthly derive from the same
   attributed & coverage-filtered run stream so cross-grain rollups reconcile exactly.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Iterable, Mapping

from .config import GENERIC_JOB_NAMES
from .coverage import is_date_covered


@dataclass(frozen=True)
class LogicalJobRef:
    job_key: int
    env: str
    data_center: str
    folder: str
    job_name: str


@dataclass(frozen=True)
class RawJobDef:
    jobdef_id: int
    raw_env: str
    raw_data_center: str
    raw_folder: str
    raw_job_name: str
    version_num: int


@dataclass(frozen=True)
class AttributedJobDef:
    jobdef_id: int
    job_key: int | None
    match_type: str  # 'EXACT' | 'UNIQUE_NAME_ORPHAN' | 'UNMAPPED'
    raw_env: str
    raw_data_center: str
    raw_folder: str
    raw_job_name: str
    version_num: int


@dataclass(frozen=True)
class RawRunEvent:
    jobdef_id: int
    run_date: date
    run_count: int


@dataclass(frozen=True)
class MonthlyRunRow:
    job_key: int
    month_key: str
    run_count: int


@dataclass(frozen=True)
class SnapshotActivityRow:
    job_key: int
    snapshot_date: date
    runs_in_400d: int
    runs_in_30d: int
    total_attributed_runs: int
    last_run_date: date | None


def attribute_jobdefs(
    logical_jobs: Iterable[LogicalJobRef],
    raw_jobdefs: Iterable[RawJobDef],
    generic_names: frozenset[str] = GENERIC_JOB_NAMES,
) -> list[AttributedJobDef]:
    """Map every versioned jobdef_id deterministically to at most one logical job_key."""
    exact_index: dict[tuple[str, str, str, str], int] = {}
    name_index: dict[tuple[str, str, str], list[int]] = defaultdict(list)

    for job in logical_jobs:
        exact_key = (job.env, job.data_center, job.folder, job.job_name)
        exact_index[exact_key] = job.job_key
        name_index[(job.env, job.data_center, job.job_name)].append(job.job_key)

    attributed: list[AttributedJobDef] = []
    for jd in raw_jobdefs:
        exact_key = (jd.raw_env, jd.raw_data_center, jd.raw_folder, jd.raw_job_name)
        if exact_key in exact_index:
            attributed.append(
                AttributedJobDef(
                    jobdef_id=jd.jobdef_id,
                    job_key=exact_index[exact_key],
                    match_type="EXACT",
                    raw_env=jd.raw_env,
                    raw_data_center=jd.raw_data_center,
                    raw_folder=jd.raw_folder,
                    raw_job_name=jd.raw_job_name,
                    version_num=jd.version_num,
                )
            )
            continue

        # Orphan path: never reattribute generic names, and never fan out when multiple candidates exist.
        normalized_name = jd.raw_job_name.upper()
        candidates = name_index.get((jd.raw_env, jd.raw_data_center, jd.raw_job_name), [])
        if normalized_name not in generic_names and len(candidates) == 1:
            attributed.append(
                AttributedJobDef(
                    jobdef_id=jd.jobdef_id,
                    job_key=candidates[0],
                    match_type="UNIQUE_NAME_ORPHAN",
                    raw_env=jd.raw_env,
                    raw_data_center=jd.raw_data_center,
                    raw_folder=jd.raw_folder,
                    raw_job_name=jd.raw_job_name,
                    version_num=jd.version_num,
                )
            )
        else:
            attributed.append(
                AttributedJobDef(
                    jobdef_id=jd.jobdef_id,
                    job_key=None,
                    match_type="UNMAPPED",
                    raw_env=jd.raw_env,
                    raw_data_center=jd.raw_data_center,
                    raw_folder=jd.raw_folder,
                    raw_job_name=jd.raw_job_name,
                    version_num=jd.version_num,
                )
            )

    return attributed


def rollup_attributed_runs(
    logical_jobs: Iterable[LogicalJobRef],
    attributed_jobdefs: Iterable[AttributedJobDef],
    raw_runs: Iterable[RawRunEvent],
    prod_window_start: date,
    nonprod_window_start: date,
    snapshot_date: date,
) -> tuple[list[SnapshotActivityRow], list[MonthlyRunRow]]:
    """Build snapshot and monthly run facts from one shared attribution + coverage filter."""
    job_env: Mapping[int, str] = {j.job_key: j.env for j in logical_jobs}
    jobdef_to_job: dict[int, int] = {
        a.jobdef_id: a.job_key for a in attributed_jobdefs if a.job_key is not None
    }

    last_complete = snapshot_date - timedelta(days=1)
    cutoff_400d = snapshot_date - timedelta(days=400)
    cutoff_30d = snapshot_date - timedelta(days=30)

    monthly_totals: dict[tuple[int, str], int] = defaultdict(int)
    total_runs_by_job: dict[int, int] = defaultdict(int)
    runs_400d_by_job: dict[int, int] = defaultdict(int)
    runs_30d_by_job: dict[int, int] = defaultdict(int)
    last_run_by_job: dict[int, date] = {}

    for ev in raw_runs:
        if ev.run_count <= 0:
            continue
        job_key = jobdef_to_job.get(ev.jobdef_id)
        if job_key is None:
            continue

        env = job_env[job_key]
        if not is_date_covered(
            ev.run_date, env, prod_window_start, nonprod_window_start, snapshot_date
        ):
            continue

        month_key = f"{ev.run_date.year:04d}-{ev.run_date.month:02d}"
        monthly_totals[(job_key, month_key)] += ev.run_count
        total_runs_by_job[job_key] += ev.run_count

        if cutoff_400d <= ev.run_date <= last_complete:
            runs_400d_by_job[job_key] += ev.run_count
        if cutoff_30d <= ev.run_date <= last_complete:
            runs_30d_by_job[job_key] += ev.run_count

        prev = last_run_by_job.get(job_key)
        if prev is None or ev.run_date > prev:
            last_run_by_job[job_key] = ev.run_date

    snapshot_rows: list[SnapshotActivityRow] = []
    for job_key in sorted(job_env.keys()):
        snapshot_rows.append(
            SnapshotActivityRow(
                job_key=job_key,
                snapshot_date=snapshot_date,
                runs_in_400d=runs_400d_by_job.get(job_key, 0),
                runs_in_30d=runs_30d_by_job.get(job_key, 0),
                total_attributed_runs=total_runs_by_job.get(job_key, 0),
                last_run_date=last_run_by_job.get(job_key),
            )
        )

    monthly_rows = [
        MonthlyRunRow(job_key=jk, month_key=mk, run_count=cnt)
        for (jk, mk), cnt in sorted(monthly_totals.items())
        if cnt > 0
    ]

    return snapshot_rows, monthly_rows



# ---------------------------------------------------------------------------
# Chunked disk-streaming aggregation (bounded RAM)
# ---------------------------------------------------------------------------

import json
from pathlib import Path


class RunRollupAccumulator:
    """Incremental canonical rollup of raw run events.

    Consumes raw runs one event (or one bounded chunk) at a time and keeps only
    per-job / per-(job, month) aggregate state, so memory is independent of the
    number of raw run events. Uses exactly the same attribution map and coverage
    filter as rollup_attributed_runs.
    """

    def __init__(
        self,
        logical_jobs: Iterable[LogicalJobRef],
        attributed_jobdefs: Iterable[AttributedJobDef],
        prod_window_start: date,
        nonprod_window_start: date,
        snapshot_date: date,
    ) -> None:
        self.job_env: dict[int, str] = {j.job_key: j.env for j in logical_jobs}
        self.jobdef_to_job: dict[int, int] = {
            a.jobdef_id: a.job_key for a in attributed_jobdefs if a.job_key is not None
        }
        self.prod_window_start = prod_window_start
        self.nonprod_window_start = nonprod_window_start
        self.snapshot_date = snapshot_date
        self.last_complete = snapshot_date - timedelta(days=1)
        self.cutoff_400d = snapshot_date - timedelta(days=400)
        self.cutoff_30d = snapshot_date - timedelta(days=30)

        self.monthly_totals: dict[tuple[int, str], int] = defaultdict(int)
        self.total_runs_by_job: dict[int, int] = defaultdict(int)
        self.runs_400d_by_job: dict[int, int] = defaultdict(int)
        self.runs_30d_by_job: dict[int, int] = defaultdict(int)
        self.last_run_by_job: dict[int, date] = {}
        self.events_seen = 0
        self.events_attributed = 0

    def add(self, ev: RawRunEvent) -> None:
        self.events_seen += 1
        if ev.run_count <= 0:
            return
        job_key = self.jobdef_to_job.get(ev.jobdef_id)
        if job_key is None:
            return
        env = self.job_env[job_key]
        if not is_date_covered(
            ev.run_date, env, self.prod_window_start, self.nonprod_window_start, self.snapshot_date
        ):
            return
        self.events_attributed += 1
        month_key = f"{ev.run_date.year:04d}-{ev.run_date.month:02d}"
        self.monthly_totals[(job_key, month_key)] += ev.run_count
        self.total_runs_by_job[job_key] += ev.run_count
        if self.cutoff_400d <= ev.run_date <= self.last_complete:
            self.runs_400d_by_job[job_key] += ev.run_count
        if self.cutoff_30d <= ev.run_date <= self.last_complete:
            self.runs_30d_by_job[job_key] += ev.run_count
        prev = self.last_run_by_job.get(job_key)
        if prev is None or ev.run_date > prev:
            self.last_run_by_job[job_key] = ev.run_date

    def add_chunk(self, chunk: list[RawRunEvent]) -> None:
        for ev in chunk:
            self.add(ev)

    def finalize(self) -> tuple[list[SnapshotActivityRow], list[MonthlyRunRow]]:
        snapshot_rows = [
            SnapshotActivityRow(
                job_key=job_key,
                snapshot_date=self.snapshot_date,
                runs_in_400d=self.runs_400d_by_job.get(job_key, 0),
                runs_in_30d=self.runs_30d_by_job.get(job_key, 0),
                total_attributed_runs=self.total_runs_by_job.get(job_key, 0),
                last_run_date=self.last_run_by_job.get(job_key),
            )
            for job_key in sorted(self.job_env.keys())
        ]
        monthly_rows = [
            MonthlyRunRow(job_key=jk, month_key=mk, run_count=cnt)
            for (jk, mk), cnt in sorted(self.monthly_totals.items())
            if cnt > 0
        ]
        return snapshot_rows, monthly_rows


def iter_raw_run_chunks(path: Path, chunk_size: int):
    """Yield lists of at most chunk_size RawRunEvent, read line-by-line from NDJSON."""
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    chunk: list[RawRunEvent] = []
    with Path(path).open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            chunk.append(
                RawRunEvent(
                    jobdef_id=int(obj["jobdef_id"]),
                    run_date=date.fromisoformat(obj["run_date"]),
                    run_count=int(obj["run_count"]),
                )
            )
            if len(chunk) >= chunk_size:
                yield chunk
                chunk = []
    if chunk:
        yield chunk


@dataclass(frozen=True)
class StreamingStats:
    raw_run_file: str
    chunk_size: int
    chunks_read: int
    max_chunk_rows: int
    raw_events_read: int
    raw_events_attributed_in_window: int
    staged_rows_loaded: int


def rollup_attributed_runs_from_disk(
    raw_runs_path: Path,
    logical_jobs: Iterable[LogicalJobRef],
    attributed_jobdefs: Iterable[AttributedJobDef],
    prod_window_start: date,
    nonprod_window_start: date,
    snapshot_date: date,
    chunk_size: int,
    staging_loader=None,
) -> tuple[list[SnapshotActivityRow], list[MonthlyRunRow], StreamingStats]:
    """Stream raw runs from NDJSON on disk in fixed-size chunks and aggregate them.

    staging_loader (optional) receives each chunk so the caller can insert the raw
    events into a SQLite staging table chunk-by-chunk. Only one chunk is held at a time.
    """
    logical_jobs = list(logical_jobs)
    acc = RunRollupAccumulator(
        logical_jobs, attributed_jobdefs, prod_window_start, nonprod_window_start, snapshot_date
    )
    chunks = 0
    max_chunk = 0
    staged = 0
    for chunk in iter_raw_run_chunks(raw_runs_path, chunk_size):
        chunks += 1
        max_chunk = max(max_chunk, len(chunk))
        if staging_loader is not None:
            staged += staging_loader(chunk)
        acc.add_chunk(chunk)
    snapshot_rows, monthly_rows = acc.finalize()
    stats = StreamingStats(
        raw_run_file=str(raw_runs_path),
        chunk_size=chunk_size,
        chunks_read=chunks,
        max_chunk_rows=max_chunk,
        raw_events_read=acc.events_seen,
        raw_events_attributed_in_window=acc.events_attributed,
        staged_rows_loaded=staged,
    )
    return snapshot_rows, monthly_rows, stats
