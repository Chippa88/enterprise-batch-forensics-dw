"""Deterministic seeded synthetic data generator for Northstar Retail & Logistics."""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from .attribution import LogicalJobRef, RawJobDef, RawRunEvent
from .config import (
    CYCLIC_ENDCAP_NAMES,
    DATA_CENTERS,
    DOMAINS,
    FULL_COVERAGE_DCS,
    GENERIC_JOB_NAMES,
    NONPROD_WINDOW_START,
    OWNER_TEAMS,
    PROD_WINDOW_START,
    SEED,
    SNAPSHOT_DATE,
)


@dataclass(frozen=True)
class SyntheticJob:
    job_key: int
    env: str
    data_center: str
    platform: str
    domain: str
    folder: str
    job_name: str
    instance_count: int
    dummy_instance_count: int
    is_cyclic_endcap: int
    is_protected_gate: int
    is_divested_unit: int
    owner_team: str
    last_modified_date: str | None
    last_ordered_date: str | None
    owner_signoff_status: str
    cohort: str  # internal generation tag, not persisted


@dataclass(frozen=True)
class ConditionEdge:
    producer_job_key: int
    consumer_job_key: int
    condition_name: str
    data_center: str


@dataclass(frozen=True)
class ErpChainMapping:
    job_key: int
    process_chain_id: str
    erp_module: str
    chain_criticality: str


@dataclass(frozen=True)
class OpsTicket:
    ticket_id: str
    job_name: str
    ticket_type: str
    status: str
    opened_date: str
    summary: str


@dataclass(frozen=True)
class SyntheticDataset:
    jobs: list[SyntheticJob]
    raw_jobdefs: list[RawJobDef]
    raw_run_file: Path | None
    raw_run_count: int
    conditions: list[ConditionEdge]
    erp_chains: list[ErpChainMapping]
    ops_tickets: list[OpsTicket]


def _pick_date_before(rng: random.Random, ref: date, min_days: int, max_days: int) -> str:
    return (ref - timedelta(days=rng.randint(min_days, max_days))).isoformat()


class NdjsonRunSink:
    """Incremental NDJSON writer for raw run events (never holds the full run list)."""

    def __init__(self, path: Path, flush_every: int = 1000) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("w", encoding="utf-8", newline="\n")
        self._buf: list[str] = []
        self._flush_every = flush_every
        self.count = 0

    def write(self, ev: RawRunEvent) -> None:
        self._buf.append(
            json.dumps(
                {"jobdef_id": ev.jobdef_id, "run_date": ev.run_date.isoformat(), "run_count": ev.run_count},
                separators=(",", ":"),
            )
            + "\n"
        )
        self.count += 1
        if len(self._buf) >= self._flush_every:
            self._fh.writelines(self._buf)
            self._buf.clear()

    def close(self) -> None:
        if self._buf:
            self._fh.writelines(self._buf)
            self._buf.clear()
        self._fh.close()


def generate_dataset(seed: int = SEED, raw_runs_path: Path | None = None) -> SyntheticDataset:
    """Generate a reproducible ~1,600-job, ~3,000-jobdef synthetic Northstar dataset.

    Raw run events are streamed straight to raw_runs_path as NDJSON (one event per line,
    written incrementally) and are never materialized as a list in memory. When
    raw_runs_path is None the run events are still generated (RNG sequence preserved)
    but discarded.
    """
    rng = random.Random(seed)
    dc_list = list(DATA_CENTERS)
    generic_sorted = sorted(GENERIC_JOB_NAMES)
    core_domains = [d for d in DOMAINS if d != "LEGACY_WHOLESALE"]

    jobs: list[SyntheticJob] = []
    used_exact: set[tuple[str, str, str, str]] = set()
    next_job_key = 1

    def add_job(
        *,
        env: str,
        dc_info: dict,
        domain: str,
        folder: str,
        job_name: str,
        instance_count: int,
        dummy_instance_count: int,
        is_cyclic_endcap: int,
        is_protected_gate: int,
        is_divested_unit: int,
        owner_team: str,
        last_modified_date: str | None,
        last_ordered_date: str | None,
        owner_signoff_status: str,
        cohort: str,
    ) -> SyntheticJob:
        nonlocal next_job_key
        key_tuple = (env, dc_info["code"], folder, job_name)
        assert key_tuple not in used_exact, f"Duplicate logical job {key_tuple}"
        used_exact.add(key_tuple)
        job = SyntheticJob(
            job_key=next_job_key,
            env=env,
            data_center=dc_info["code"],
            platform=dc_info["platform"],
            domain=domain,
            folder=folder,
            job_name=job_name,
            instance_count=instance_count,
            dummy_instance_count=dummy_instance_count,
            is_cyclic_endcap=is_cyclic_endcap,
            is_protected_gate=is_protected_gate,
            is_divested_unit=is_divested_unit,
            owner_team=owner_team,
            last_modified_date=last_modified_date,
            last_ordered_date=last_ordered_date,
            owner_signoff_status=owner_signoff_status,
            cohort=cohort,
        )
        next_job_key += 1
        jobs.append(job)
        return job

    # ------------------------------------------------------------------
    # Cohort 1: 120 Divested Legacy Wholesale unit jobs (90 PROD, 30 NONPROD)
    # ------------------------------------------------------------------
    for i in range(120):
        env = "PROD" if i < 90 else "NONPROD"
        dc_info = dc_list[i % len(dc_list)]
        folder = f"NS_LWH_{dc_info['code'].split('-')[-1]}_F{(i % 6) + 1:02d}"
        job_name = f"LWH_BATCH_{i + 1:04d}"
        active_winddown = i < 68 or (90 <= i < 110)
        inst = rng.randint(1, 3)
        if active_winddown:
            dummy = 0
            last_mod = _pick_date_before(rng, SNAPSHOT_DATE, 20, 260)
            last_ord = _pick_date_before(rng, SNAPSHOT_DATE, 1, 14)
            signoff = "PENDING"
            cohort = "divested_active"
        else:
            dummy = inst
            last_mod = _pick_date_before(rng, SNAPSHOT_DATE, 200, 480)
            last_ord = _pick_date_before(rng, SNAPSHOT_DATE, 60, 240)
            signoff = "APPROVED" if dc_info["code"] in FULL_COVERAGE_DCS else "PENDING"
            cohort = "divested_dormant"

        add_job(
            env=env,
            dc_info=dc_info,
            domain="LEGACY_WHOLESALE",
            folder=folder,
            job_name=job_name,
            instance_count=inst,
            dummy_instance_count=dummy,
            is_cyclic_endcap=0,
            is_protected_gate=0,
            is_divested_unit=1,
            owner_team="Legacy Transition Office",
            last_modified_date=last_mod,
            last_ordered_date=last_ord,
            owner_signoff_status=signoff,
            cohort=cohort,
        )

    # ------------------------------------------------------------------
    # Cohort 2: 80 Cyclic End-Cap jobs (52 active -> STRUCTURAL_IGNORE, 28 idle -> STALLED_CYCLIC_REVIEW)
    # ------------------------------------------------------------------
    for i in range(80):
        env = "PROD" if i < 60 else "NONPROD"
        dc_info = dc_list[i % len(dc_list)]
        domain = core_domains[i % len(core_domains)]
        folder = f"NS_{domain[:4]}_CYC_{i + 1:03d}"
        job_name = CYCLIC_ENDCAP_NAMES[i % len(CYCLIC_ENDCAP_NAMES)]
        is_active = i < 52
        inst = rng.randint(1, 2)
        add_job(
            env=env,
            dc_info=dc_info,
            domain=domain,
            folder=folder,
            job_name=job_name,
            instance_count=inst,
            dummy_instance_count=inst,  # end-caps are typically dummy markers
            is_cyclic_endcap=1,
            is_protected_gate=0,
            is_divested_unit=0,
            owner_team=OWNER_TEAMS[i % (len(OWNER_TEAMS) - 1)],
            last_modified_date=_pick_date_before(rng, SNAPSHOT_DATE, 190, 500),
            last_ordered_date=_pick_date_before(rng, SNAPSHOT_DATE, 1, 7) if is_active else _pick_date_before(rng, SNAPSHOT_DATE, 45, 210),
            owner_signoff_status="PENDING",
            cohort="cyclic_active" if is_active else "cyclic_stalled",
        )

    # ------------------------------------------------------------------
    # Cohort 3: 60 Generic-Named Multi-Folder jobs (exercises generic fan-out guard)
    # ------------------------------------------------------------------
    for i in range(60):
        env = "PROD" if i < 40 else "NONPROD"
        dc_info = dc_list[i % len(dc_list)]
        domain = core_domains[i % len(core_domains)]
        folder = f"NS_{domain[:4]}_GEN_F{(i // 5) + 1:02d}"
        job_name = generic_sorted[i % len(generic_sorted)]
        inst = rng.randint(1, 4)
        add_job(
            env=env,
            dc_info=dc_info,
            domain=domain,
            folder=folder,
            job_name=job_name,
            instance_count=inst,
            dummy_instance_count=0,
            is_cyclic_endcap=0,
            is_protected_gate=0,
            is_divested_unit=0,
            owner_team=OWNER_TEAMS[i % (len(OWNER_TEAMS) - 1)],
            last_modified_date=_pick_date_before(rng, SNAPSHOT_DATE, 15, 240),
            last_ordered_date=_pick_date_before(rng, SNAPSHOT_DATE, 1, 20),
            owner_signoff_status="PENDING",
            cohort="generic_active",
        )

    # ------------------------------------------------------------------
    # Cohort 4: 1,340 Standard Enterprise Batch Jobs -> Total = 1,600 logical jobs
    #   - 200 clean READY_TO_DECOMMISSION candidates (FULL-coverage DCs, all 7 PASS)
    #   - 220 HOLD_INCOMPLETE_EVIDENCE candidates (G5 UNKNOWN in uncovered DCs or G7 PENDING or G3 UNKNOWN)
    #   - 920 RETAIN jobs (active runs, non-dummy, downstream deps, protected gates, or rejected signoff)
    # ------------------------------------------------------------------
    full_dcs = [d for d in dc_list if d["condition_coverage"] == "FULL"]
    uncovered_dcs = [d for d in dc_list if d["condition_coverage"] != "FULL"]

    for i in range(1340):
        env = "PROD" if rng.random() < 0.68 else "NONPROD"
        domain = core_domains[i % len(core_domains)]
        owner_team = OWNER_TEAMS[i % (len(OWNER_TEAMS) - 1)]
        job_name = f"NS_{domain[:3]}_{i + 1:05d}"

        if i < 200:
            # Ready to decommission: FULL coverage DC, 0 runs, all dummy, old order/mod, 0 downstream, not protected, APPROVED
            dc_info = full_dcs[i % len(full_dcs)]
            folder = f"NS_{domain[:4]}_RET_{(i % 12) + 1:02d}"
            inst = rng.randint(1, 3)
            add_job(
                env=env,
                dc_info=dc_info,
                domain=domain,
                folder=folder,
                job_name=job_name,
                instance_count=inst,
                dummy_instance_count=inst,
                is_cyclic_endcap=0,
                is_protected_gate=0,
                is_divested_unit=0,
                owner_team=owner_team,
                last_modified_date=_pick_date_before(rng, SNAPSHOT_DATE, 185, 650),
                last_ordered_date=_pick_date_before(rng, SNAPSHOT_DATE, 45, 420),
                owner_signoff_status="APPROVED",
                cohort="ready_decomm",
            )
        elif i < 420:
            # Hold - Incomplete Evidence: no FAIL gates, but at least one UNKNOWN
            sub = (i - 200) % 3
            if sub == 0:
                # Uncovered DC -> G5 UNKNOWN even with APPROVED signoff
                dc_info = uncovered_dcs[i % len(uncovered_dcs)]
                signoff = "APPROVED"
                last_ord = _pick_date_before(rng, SNAPSHOT_DATE, 50, 380)
            elif sub == 1:
                # FULL DC, but owner signoff still PENDING -> G7 UNKNOWN
                dc_info = full_dcs[i % len(full_dcs)]
                signoff = "PENDING"
                last_ord = _pick_date_before(rng, SNAPSHOT_DATE, 50, 380)
            else:
                # Uncovered DC + missing order history -> G3 UNKNOWN & G5 UNKNOWN
                dc_info = uncovered_dcs[i % len(uncovered_dcs)]
                signoff = "PENDING"
                last_ord = None
            folder = f"NS_{domain[:4]}_HLD_{(i % 10) + 1:02d}"
            inst = rng.randint(1, 3)
            add_job(
                env=env,
                dc_info=dc_info,
                domain=domain,
                folder=folder,
                job_name=job_name,
                instance_count=inst,
                dummy_instance_count=inst,
                is_cyclic_endcap=0,
                is_protected_gate=0,
                is_divested_unit=0,
                owner_team=owner_team,
                last_modified_date=_pick_date_before(rng, SNAPSHOT_DATE, 190, 620),
                last_ordered_date=last_ord,
                owner_signoff_status=signoff,
                cohort="hold_unknown",
            )
        else:
            # Retain: active production/nonprod workload or protected/non-dummy/rejected
            dc_info = dc_list[i % len(dc_list)]
            folder = f"NS_{domain[:4]}_OPS_{(i % 18) + 1:02d}"
            inst = rng.randint(1, 5)
            roll = rng.random()
            if roll < 0.72:
                # Actively running job
                dummy = rng.randint(0, max(0, inst - 1))
                last_mod = _pick_date_before(rng, SNAPSHOT_DATE, 5, 300)
                last_ord = _pick_date_before(rng, SNAPSHOT_DATE, 1, 25)
                protected = 1 if rng.random() < 0.08 else 0
                signoff = "REJECTED" if rng.random() < 0.25 else "PENDING"
                cohort = "retain_active"
            elif roll < 0.86:
                # Dormant runs, but still non-dummy or recently modified/ordered
                dummy = rng.randint(0, max(0, inst - 1))
                last_mod = _pick_date_before(rng, SNAPSHOT_DATE, 10, 160)
                last_ord = _pick_date_before(rng, SNAPSHOT_DATE, 10, 120)
                protected = 0
                signoff = "PENDING"
                cohort = "retain_dormant_fail"
            else:
                # Dormant all-dummy, but protected gate or owner rejected
                dummy = inst
                last_mod = _pick_date_before(rng, SNAPSHOT_DATE, 200, 500)
                last_ord = _pick_date_before(rng, SNAPSHOT_DATE, 60, 300)
                protected = 1 if rng.random() < 0.55 else 0
                signoff = "REJECTED" if not protected else "PENDING"
                cohort = "retain_protected_or_rejected"

            add_job(
                env=env,
                dc_info=dc_info,
                domain=domain,
                folder=folder,
                job_name=job_name,
                instance_count=inst,
                dummy_instance_count=dummy,
                is_cyclic_endcap=0,
                is_protected_gate=protected,
                is_divested_unit=0,
                owner_team=owner_team,
                last_modified_date=last_mod,
                last_ordered_date=last_ord,
                owner_signoff_status=signoff,
                cohort=cohort,
            )

    assert len(jobs) == 1600

    # ------------------------------------------------------------------
    # Versioned job definitions (~3,000 rows in bridge_jobdef)
    # ------------------------------------------------------------------
    raw_jobdefs: list[RawJobDef] = []
    job_to_jobdefs: dict[int, list[int]] = {}
    next_jd_id = 10001

    # 1) Exact definitions (1-2 versions per job -> ~2,620 rows)
    for job in jobs:
        versions = 2 if rng.random() < 0.64 else 1
        job_to_jobdefs[job.job_key] = []
        for v in range(1, versions + 1):
            raw_jobdefs.append(
                RawJobDef(
                    jobdef_id=next_jd_id,
                    raw_env=job.env,
                    raw_data_center=job.data_center,
                    raw_folder=job.folder,
                    raw_job_name=job.job_name,
                    version_num=v,
                )
            )
            job_to_jobdefs[job.job_key].append(next_jd_id)
            next_jd_id += 1

    # 2) Unique-name orphan definitions (~220 rows from renamed/ad-hoc folders)
    # Pick non-generic, non-cyclic jobs whose name is unique within (env, data_center)
    name_counts: dict[tuple[str, str, str], int] = {}
    for j in jobs:
        k = (j.env, j.data_center, j.job_name)
        name_counts[k] = name_counts.get(k, 0) + 1

    unique_candidates = [
        j for j in jobs
        if j.job_name not in GENERIC_JOB_NAMES
        and j.is_cyclic_endcap == 0
        and name_counts[(j.env, j.data_center, j.job_name)] == 1
    ]
    orphan_targets = rng.sample(unique_candidates, 220)
    orphan_folders = ("ADHOC_MIGR_2025", "RENAMED_LEGACY_Q1", "TEMP_REORG_FOLDER", "PRE_CUTOVER_BAK")
    for idx, job in enumerate(orphan_targets):
        raw_jobdefs.append(
            RawJobDef(
                jobdef_id=next_jd_id,
                raw_env=job.env,
                raw_data_center=job.data_center,
                raw_folder=orphan_folders[idx % len(orphan_folders)],
                raw_job_name=job.job_name,
                version_num=1,
            )
        )
        job_to_jobdefs[job.job_key].append(next_jd_id)
        next_jd_id += 1

    # 3) Unmapped definitions (~160 rows: 90 generic-name fan-out traps + 70 retired/unknown job names)
    unmapped_jd_ids: list[int] = []
    for i in range(90):
        dc_info = dc_list[i % len(dc_list)]
        env = "PROD" if i < 60 else "NONPROD"
        raw_jobdefs.append(
            RawJobDef(
                jobdef_id=next_jd_id,
                raw_env=env,
                raw_data_center=dc_info["code"],
                raw_folder=f"ADHOC_ORPHAN_{(i % 5) + 1:02d}",
                raw_job_name=generic_sorted[i % len(generic_sorted)],
                version_num=1,
            )
        )
        unmapped_jd_ids.append(next_jd_id)
        next_jd_id += 1

    for i in range(70):
        dc_info = dc_list[i % len(dc_list)]
        env = "PROD" if i < 45 else "NONPROD"
        raw_jobdefs.append(
            RawJobDef(
                jobdef_id=next_jd_id,
                raw_env=env,
                raw_data_center=dc_info["code"],
                raw_folder="DECOMMISSIONED_2024_ARCHIVE",
                raw_job_name=f"RETIRED_UNKNOWN_{i + 1:04d}",
                version_num=1,
            )
        )
        unmapped_jd_ids.append(next_jd_id)
        next_jd_id += 1

    # ------------------------------------------------------------------
    def emit(ev: RawRunEvent) -> None:
        nonlocal raw_run_count
        raw_run_count += 1
        if sink is not None:
            sink.write(ev)

    # Raw Run Events (including snapshot-day and out-of-window noise to verify filtering)
    # ------------------------------------------------------------------
    sink = NdjsonRunSink(raw_runs_path) if raw_runs_path is not None else None
    raw_run_count = 0
    last_complete = SNAPSHOT_DATE - timedelta(days=1)

    # Helper to iterate every day in [start, end]
    def iter_days(start: date, end: date):
        cur = start
        while cur <= end:
            yield cur
            cur += timedelta(days=1)

    prod_days = list(iter_days(PROD_WINDOW_START, last_complete))
    nonprod_days = list(iter_days(NONPROD_WINDOW_START, last_complete))

    # A) Divested unit active jobs: smooth daily rate with gentle wind-down across every covered day
    #    PROD: 68 jobs -> ~2.1 runs/job/day early tapering to ~1.4 runs/job/day late (~143/day -> ~95/day)
    #    This creates a crystal-clear partial-month artifact in 2025-11* (21d) and 2026-12* (14d)!
    total_prod_days = len(prod_days)
    for job in jobs:
        jds = job_to_jobdefs[job.job_key]
        if job.cohort == "divested_active":
            days_seq = prod_days if job.env == "PROD" else nonprod_days
            n_days = len(days_seq)
            for idx, d in enumerate(days_seq):
                progress = idx / max(1, n_days - 1)
                # Gentle wind-down from ~2.15 runs/day to ~1.40 runs/day per active divested job
                expected = 2.15 - 0.75 * progress
                base = int(expected)
                cnt = base + (1 if rng.random() < (expected - base) else 0)
                if cnt > 0:
                    emit(RawRunEvent(jobdef_id=rng.choice(jds), run_date=d, run_count=cnt))
            # Inject snapshot-day event that MUST be excluded by complete-day coverage filter
            emit(RawRunEvent(jobdef_id=jds[0], run_date=SNAPSHOT_DATE, run_count=3))
            # Inject out-of-window (NONE coverage month 2025-10) event that MUST be excluded
            emit(RawRunEvent(jobdef_id=jds[0], run_date=date(2025, 10, 20), run_count=2))

        elif job.cohort == "cyclic_active":
            days_seq = prod_days if job.env == "PROD" else nonprod_days
            # Runs regularly including in the last 30 days
            for d in days_seq[-90:]:
                if rng.random() < 0.75:
                    emit(RawRunEvent(jobdef_id=rng.choice(jds), run_date=d, run_count=rng.randint(1, 3)))

        elif job.cohort == "cyclic_stalled":
            days_seq = prod_days if job.env == "PROD" else nonprod_days
            # Ran earlier in the window, but 0 runs in last 30+ days
            cutoff_30 = SNAPSHOT_DATE - timedelta(days=35)
            early_days = [d for d in days_seq if d < cutoff_30]
            if early_days:
                for d in rng.sample(early_days, min(len(early_days), rng.randint(5, 18))):
                    emit(RawRunEvent(jobdef_id=rng.choice(jds), run_date=d, run_count=rng.randint(1, 2)))

        elif job.cohort in ("generic_active", "retain_active"):
            days_seq = prod_days if job.env == "PROD" else nonprod_days
            sample_n = rng.randint(15, min(len(days_seq), 95))
            for d in rng.sample(days_seq, sample_n):
                emit(RawRunEvent(jobdef_id=rng.choice(jds), run_date=d, run_count=rng.randint(1, 4)))

    # Add some run events on UNMAPPED jobdefs (must be ignored by canonical attribution)
    for jd_id in unmapped_jd_ids[:40]:
        emit(RawRunEvent(jobdef_id=jd_id, run_date=date(2026, 9, 15), run_count=5))

    if sink is not None:
        sink.close()

    # ------------------------------------------------------------------
    # Directed Condition Dependencies (bridge_job_condition)
    # ------------------------------------------------------------------
    conditions: list[ConditionEdge] = []
    seen_edges: set[tuple[int, int, str]] = set()
    jobs_by_dc: dict[str, list[SyntheticJob]] = {}
    for j in jobs:
        jobs_by_dc.setdefault(j.data_center, []).append(j)

    for dc_info in dc_list:
        dc_code = dc_info["code"]
        dc_jobs = jobs_by_dc.get(dc_code, [])
        # Eligible producers: do NOT attach downstream consumers to ready_decomm or hold_unknown jobs
        producers = [j for j in dc_jobs if j.cohort not in ("ready_decomm", "hold_unknown", "divested_dormant")]
        consumers = [j for j in dc_jobs if j.cohort not in ("ready_decomm", "hold_unknown")]
        if len(producers) < 2 or len(consumers) < 2:
            continue
        # FULL coverage DCs get dense dependency graphs; uncovered DCs get sparse partial observations
        edge_target = 260 if dc_code in FULL_COVERAGE_DCS else 45
        attempts = 0
        created = 0
        while created < edge_target and attempts < edge_target * 5:
            attempts += 1
            p = rng.choice(producers)
            c = rng.choice(consumers)
            if p.job_key == c.job_key or p.env != c.env:
                continue
            cond_name = f"COND_{p.job_name}_TO_{c.job_name}"
            edge_key = (p.job_key, c.job_key, cond_name)
            if edge_key in seen_edges:
                continue
            seen_edges.add(edge_key)
            conditions.append(
                ConditionEdge(
                    producer_job_key=p.job_key,
                    consumer_job_key=c.job_key,
                    condition_name=cond_name,
                    data_center=dc_code,
                )
            )
            created += 1

    # ------------------------------------------------------------------
    # ERP Process Chain Map (collapsed to logical job_key x process_chain_id)
    # ------------------------------------------------------------------
    erp_modules = ("FI-GL", "MM-INV", "SD-POS", "WM-EWM", "CO-PA")
    erp_criticalities = ("TIER1", "TIER2", "TIER3")
    erp_chains: list[ErpChainMapping] = []
    erp_jobs = rng.sample(jobs, 220)
    for idx, job in enumerate(erp_jobs):
        n_chains = 2 if idx % 4 == 0 else 1
        for c_idx in range(n_chains):
            mod = erp_modules[(idx + c_idx) % len(erp_modules)]
            chain_id = f"ZPC_{mod.replace('-', '_')}_{(idx % 35) + 1:03d}"
            erp_chains.append(
                ErpChainMapping(
                    job_key=job.job_key,
                    process_chain_id=chain_id,
                    erp_module=mod,
                    chain_criticality=erp_criticalities[(idx + c_idx) % len(erp_criticalities)],
                )
            )

    # ------------------------------------------------------------------
    # Disconnected ITSM Ticket Island (fact_ops_ticket_island — name-only, NO FK)
    # ------------------------------------------------------------------
    ticket_types = ("INCIDENT", "CHANGE", "PROBLEM", "SERVICE_REQ")
    ticket_statuses = ("OPEN", "IN_PROGRESS", "RESOLVED", "CLOSED")
    summaries = (
        "Batch SLA warning during overnight retail close",
        "Requested schedule hold for seasonal promo freeze",
        "Transient file arrival delay from regional DC",
        "Decommission readiness review inquiry",
        "Post-patching restart verification",
    )
    ops_tickets: list[OpsTicket] = []
    sampled_names = [j.job_name for j in rng.sample(jobs, 320)] + [
        f"LEGACY_UNMATCHED_JOB_{k:03d}" for k in range(1, 51)
    ]
    for i in range(420):
        t_type = ticket_types[i % len(ticket_types)]
        ops_tickets.append(
            OpsTicket(
                ticket_id=f"INC-{20260001 + i}" if t_type == "INCIDENT" else f"CHG-{20260001 + i}",
                job_name=rng.choice(sampled_names),
                ticket_type=t_type,
                status=ticket_statuses[i % len(ticket_statuses)],
                opened_date=_pick_date_before(rng, SNAPSHOT_DATE, 1, 360),
                summary=summaries[i % len(summaries)],
            )
        )

    return SyntheticDataset(
        jobs=jobs,
        raw_jobdefs=raw_jobdefs,
        raw_run_file=Path(raw_runs_path) if raw_runs_path is not None else None,
        raw_run_count=raw_run_count,
        conditions=conditions,
        erp_chains=erp_chains,
        ops_tickets=ops_tickets,
    )
