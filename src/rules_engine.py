"""Deterministic 7-Gate Tri-State Rules Engine.

Core Invariants:
- Every gate returns strictly 'PASS' | 'FAIL' | 'UNKNOWN'.
- 'UNKNOWN' NEVER coerces to 'PASS'.
- G5 (0 downstream consumers) is ONLY allowed to return 'PASS' when the job's
  data_center is registered in full_coverage_dcs (dim_condition_coverage).
- Cyclic end-cap rule:
    * active (>0 runs in 30d) -> STRUCTURAL_IGNORE -> overall IGNORE_STRUCTURAL_ENDCAP
    * idle (>=30d, i.e., 0 runs in 30d) -> STALLED_CYCLIC_REVIEW -> overall REVIEW_STALLED_CYCLIC
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import AbstractSet

PASS = "PASS"
FAIL = "FAIL"
UNKNOWN = "UNKNOWN"
VALID_STATES = frozenset({PASS, FAIL, UNKNOWN})


@dataclass(frozen=True)
class GateInput:
    job_key: int
    data_center: str
    instance_count: int | None
    dummy_instance_count: int | None
    is_cyclic_endcap: bool
    is_protected_gate: bool | None
    last_modified_date: date | None
    last_ordered_date: date | None
    owner_signoff_status: str | None  # 'APPROVED' | 'REJECTED' | 'PENDING' | None
    runs_in_400d: int | None
    runs_in_30d: int | None
    downstream_consumer_count: int | None


@dataclass(frozen=True)
class AssessmentResult:
    job_key: int
    rules_version: str
    snapshot_date: date
    g1_zero_runs_400d: str
    g2_all_dummy: str
    g3_not_ordered_30d: str
    g4_untouched_180d: str
    g5_zero_downstream: str
    g6_not_protected: str
    g7_owner_signoff: str
    cyclic_disposition: str
    overall_disposition: str
    pass_count: int
    fail_count: int
    unknown_count: int


def eval_g1_zero_runs_400d(runs_in_400d: int | None) -> str:
    if runs_in_400d is None:
        return UNKNOWN
    return PASS if runs_in_400d == 0 else FAIL


def eval_g2_all_dummy(instance_count: int | None, dummy_instance_count: int | None) -> str:
    if instance_count is None or dummy_instance_count is None or instance_count <= 0:
        return UNKNOWN
    return PASS if dummy_instance_count == instance_count else FAIL


def eval_g3_not_ordered_30d(last_ordered_date: date | None, snapshot_date: date) -> str:
    if last_ordered_date is None:
        return UNKNOWN
    days_since_ordered = (snapshot_date - last_ordered_date).days
    return PASS if days_since_ordered > 30 else FAIL


def eval_g4_untouched_180d(last_modified_date: date | None, snapshot_date: date) -> str:
    if last_modified_date is None:
        return UNKNOWN
    days_since_modified = (snapshot_date - last_modified_date).days
    return PASS if days_since_modified >= 180 else FAIL


def eval_g5_zero_downstream(
    downstream_consumer_count: int | None,
    data_center: str,
    full_coverage_dcs: AbstractSet[str],
) -> str:
    """Only PASS if data_center has FULL condition coverage and 0 downstream consumers."""
    if downstream_consumer_count is None:
        return UNKNOWN
    if downstream_consumer_count > 0:
        return FAIL
    if data_center in full_coverage_dcs:
        return PASS
    return UNKNOWN


def eval_g6_not_protected(is_protected_gate: bool | None) -> str:
    if is_protected_gate is None:
        return UNKNOWN
    return FAIL if is_protected_gate else PASS


def eval_g7_owner_signoff(owner_signoff_status: str | None) -> str:
    if owner_signoff_status == "APPROVED":
        return PASS
    if owner_signoff_status == "REJECTED":
        return FAIL
    return UNKNOWN


def eval_cyclic_disposition(is_cyclic_endcap: bool, runs_in_30d: int | None) -> str:
    if not is_cyclic_endcap:
        return "NOT_CYCLIC"
    if runs_in_30d is not None and runs_in_30d > 0:
        return "STRUCTURAL_IGNORE"
    return "STALLED_CYCLIC_REVIEW"


def evaluate_job(
    inp: GateInput,
    snapshot_date: date,
    full_coverage_dcs: AbstractSet[str],
    rules_version: str,
) -> AssessmentResult:
    """Evaluate all 7 gates and produce a deterministic overall disposition."""
    g1 = eval_g1_zero_runs_400d(inp.runs_in_400d)
    g2 = eval_g2_all_dummy(inp.instance_count, inp.dummy_instance_count)
    g3 = eval_g3_not_ordered_30d(inp.last_ordered_date, snapshot_date)
    g4 = eval_g4_untouched_180d(inp.last_modified_date, snapshot_date)
    g5 = eval_g5_zero_downstream(
        inp.downstream_consumer_count, inp.data_center, full_coverage_dcs
    )
    g6 = eval_g6_not_protected(inp.is_protected_gate)
    g7 = eval_g7_owner_signoff(inp.owner_signoff_status)

    gates = (g1, g2, g3, g4, g5, g6, g7)
    pass_count = sum(1 for g in gates if g == PASS)
    fail_count = sum(1 for g in gates if g == FAIL)
    unknown_count = sum(1 for g in gates if g == UNKNOWN)

    cyclic_disp = eval_cyclic_disposition(inp.is_cyclic_endcap, inp.runs_in_30d)

    if cyclic_disp == "STRUCTURAL_IGNORE":
        overall = "IGNORE_STRUCTURAL_ENDCAP"
    elif cyclic_disp == "STALLED_CYCLIC_REVIEW":
        overall = "REVIEW_STALLED_CYCLIC"
    elif fail_count > 0:
        overall = "RETAIN"
    elif pass_count == 7 and unknown_count == 0:
        overall = "READY_TO_DECOMMISSION"
    else:
        # Never coerce UNKNOWN to PASS.
        overall = "HOLD_INCOMPLETE_EVIDENCE"

    return AssessmentResult(
        job_key=inp.job_key,
        rules_version=rules_version,
        snapshot_date=snapshot_date,
        g1_zero_runs_400d=g1,
        g2_all_dummy=g2,
        g3_not_ordered_30d=g3,
        g4_untouched_180d=g4,
        g5_zero_downstream=g5,
        g6_not_protected=g6,
        g7_owner_signoff=g7,
        cyclic_disposition=cyclic_disp,
        overall_disposition=overall,
        pass_count=pass_count,
        fail_count=fail_count,
        unknown_count=unknown_count,
    )
