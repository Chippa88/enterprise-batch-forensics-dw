"""Unit tests for deterministic 7-gate tri-state rules engine (src/rules_engine.py)."""

from __future__ import annotations

import unittest
from datetime import date

from src.rules_engine import (
    FAIL,
    PASS,
    UNKNOWN,
    GateInput,
    eval_g5_zero_downstream,
    evaluate_job,
)

SNAP = date(2026, 12, 15)
FULL_DCS = frozenset({"NS-DC-EAST", "NS-DC-CENTRAL", "NS-DC-WEST"})


def _base_passing_input(**overrides) -> GateInput:
    kwargs = dict(
        job_key=1,
        data_center="NS-DC-EAST",
        instance_count=2,
        dummy_instance_count=2,
        is_cyclic_endcap=False,
        is_protected_gate=False,
        last_modified_date=date(2026, 1, 1),
        last_ordered_date=date(2026, 10, 1),
        owner_signoff_status="APPROVED",
        runs_in_400d=0,
        runs_in_30d=0,
        downstream_consumer_count=0,
    )
    kwargs.update(overrides)
    return GateInput(**kwargs)


class TestRulesEngine(unittest.TestCase):
    def test_all_seven_pass_is_ready_to_decommission(self) -> None:
        res = evaluate_job(_base_passing_input(), SNAP, FULL_DCS, "v1.0.0")
        self.assertEqual(res.pass_count, 7)
        self.assertEqual(res.fail_count, 0)
        self.assertEqual(res.unknown_count, 0)
        self.assertEqual(res.overall_disposition, "READY_TO_DECOMMISSION")

    def test_unknown_never_coerces_to_pass_or_ready(self) -> None:
        # Pending owner sign-off -> G7 UNKNOWN -> HOLD_INCOMPLETE_EVIDENCE
        res = evaluate_job(_base_passing_input(owner_signoff_status="PENDING"), SNAP, FULL_DCS, "v1.0.0")
        self.assertEqual(res.g7_owner_signoff, UNKNOWN)
        self.assertEqual(res.pass_count, 6)
        self.assertEqual(res.unknown_count, 1)
        self.assertEqual(res.overall_disposition, "HOLD_INCOMPLETE_EVIDENCE")

        # Missing order history -> G3 UNKNOWN -> HOLD_INCOMPLETE_EVIDENCE
        res2 = evaluate_job(_base_passing_input(last_ordered_date=None), SNAP, FULL_DCS, "v1.0.0")
        self.assertEqual(res2.g3_not_ordered_30d, UNKNOWN)
        self.assertEqual(res2.overall_disposition, "HOLD_INCOMPLETE_EVIDENCE")

    def test_g5_coverage_rule_uncovered_dc_never_passes(self) -> None:
        # Uncovered DC with 0 observed consumers -> UNKNOWN (never PASS)
        self.assertEqual(eval_g5_zero_downstream(0, "NS-DC-NORTH", FULL_DCS), UNKNOWN)
        # Uncovered DC with >0 observed consumers -> FAIL
        self.assertEqual(eval_g5_zero_downstream(2, "NS-DC-NORTH", FULL_DCS), FAIL)
        # Covered DC with 0 consumers -> PASS
        self.assertEqual(eval_g5_zero_downstream(0, "NS-DC-EAST", FULL_DCS), PASS)

        res = evaluate_job(_base_passing_input(data_center="NS-DC-SOUTH"), SNAP, FULL_DCS, "v1.0.0")
        self.assertEqual(res.g5_zero_downstream, UNKNOWN)
        self.assertEqual(res.overall_disposition, "HOLD_INCOMPLETE_EVIDENCE")

    def test_any_fail_forces_retain(self) -> None:
        res = evaluate_job(_base_passing_input(is_protected_gate=True), SNAP, FULL_DCS, "v1.0.0")
        self.assertEqual(res.g6_not_protected, FAIL)
        self.assertEqual(res.overall_disposition, "RETAIN")

    def test_cyclic_endcap_active_vs_stalled(self) -> None:
        # Active (>0 runs in 30d) -> STRUCTURAL_IGNORE
        active = evaluate_job(
            _base_passing_input(is_cyclic_endcap=True, runs_in_400d=50, runs_in_30d=12),
            SNAP,
            FULL_DCS,
            "v1.0.0",
        )
        self.assertEqual(active.cyclic_disposition, "STRUCTURAL_IGNORE")
        self.assertEqual(active.overall_disposition, "IGNORE_STRUCTURAL_ENDCAP")

        # Idle >= 30d (0 runs in 30d) -> STALLED_CYCLIC_REVIEW
        stalled = evaluate_job(
            _base_passing_input(is_cyclic_endcap=True, runs_in_400d=15, runs_in_30d=0),
            SNAP,
            FULL_DCS,
            "v1.0.0",
        )
        self.assertEqual(stalled.cyclic_disposition, "STALLED_CYCLIC_REVIEW")
        self.assertEqual(stalled.overall_disposition, "REVIEW_STALLED_CYCLIC")


if __name__ == "__main__":
    unittest.main()
