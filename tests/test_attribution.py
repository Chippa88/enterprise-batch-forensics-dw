"""Unit tests for canonical jobdef attribution & fan-out protection (src/attribution.py)."""

from __future__ import annotations

import unittest
from datetime import date

from src.attribution import (
    LogicalJobRef,
    RawJobDef,
    RawRunEvent,
    attribute_jobdefs,
    rollup_attributed_runs,
)


class TestCanonicalAttribution(unittest.TestCase):
    def setUp(self) -> None:
        self.jobs = [
            LogicalJobRef(1, "PROD", "NS-DC-EAST", "F_FIN_01", "GL_CLOSE_POST"),
            LogicalJobRef(2, "PROD", "NS-DC-EAST", "F_FIN_01", "INIT_STEP"),
            LogicalJobRef(3, "PROD", "NS-DC-EAST", "F_POS_01", "INIT_STEP"),
            LogicalJobRef(4, "PROD", "NS-DC-EAST", "F_POS_01", "DUP_CUSTOM_JOB"),
            LogicalJobRef(5, "PROD", "NS-DC-EAST", "F_POS_02", "DUP_CUSTOM_JOB"),
            LogicalJobRef(6, "PROD", "NS-DC-WEST", "F_WMS_01", "CLEANUP"),  # single generic job in DC
        ]

    def test_exact_match_takes_precedence(self) -> None:
        raw = [RawJobDef(101, "PROD", "NS-DC-EAST", "F_FIN_01", "GL_CLOSE_POST", 2)]
        res = attribute_jobdefs(self.jobs, raw)
        self.assertEqual(res[0].job_key, 1)
        self.assertEqual(res[0].match_type, "EXACT")

    def test_unique_name_orphan_reattribution(self) -> None:
        # Renamed folder ADHOC_MIGR_2025 -> uniquely matches job_key=1 in (PROD, NS-DC-EAST)
        raw = [RawJobDef(102, "PROD", "NS-DC-EAST", "ADHOC_MIGR_2025", "GL_CLOSE_POST", 1)]
        res = attribute_jobdefs(self.jobs, raw)
        self.assertEqual(res[0].job_key, 1)
        self.assertEqual(res[0].match_type, "UNIQUE_NAME_ORPHAN")

    def test_generic_name_fanout_protection_multi_and_single(self) -> None:
        raw = [
            # Generic name appearing in multiple folders -> MUST stay UNMAPPED
            RawJobDef(103, "PROD", "NS-DC-EAST", "ADHOC_TEMP", "INIT_STEP", 1),
            # Generic name appearing in only 1 folder in NS-DC-WEST -> STILL MUST stay UNMAPPED
            RawJobDef(104, "PROD", "NS-DC-WEST", "ADHOC_TEMP", "CLEANUP", 1),
        ]
        res = attribute_jobdefs(self.jobs, raw)
        for item in res:
            self.assertIsNone(item.job_key)
            self.assertEqual(item.match_type, "UNMAPPED")

    def test_ambiguous_non_generic_name_stays_unmapped(self) -> None:
        # DUP_CUSTOM_JOB exists in 2 folders in (PROD, NS-DC-EAST) -> cannot fan out
        raw = [RawJobDef(105, "PROD", "NS-DC-EAST", "ADHOC_TEMP", "DUP_CUSTOM_JOB", 1)]
        res = attribute_jobdefs(self.jobs, raw)
        self.assertIsNone(res[0].job_key)
        self.assertEqual(res[0].match_type, "UNMAPPED")

    def test_cross_grain_reconciliation_and_window_filtering(self) -> None:
        raw_jds = [
            RawJobDef(101, "PROD", "NS-DC-EAST", "F_FIN_01", "GL_CLOSE_POST", 1),
            RawJobDef(102, "PROD", "NS-DC-EAST", "ADHOC_MIGR", "GL_CLOSE_POST", 1),  # UNIQUE_NAME_ORPHAN -> job 1
            RawJobDef(103, "PROD", "NS-DC-EAST", "ADHOC_TEMP", "INIT_STEP", 1),      # UNMAPPED
        ]
        attributed = attribute_jobdefs(self.jobs[:1], raw_jds)
        runs = [
            RawRunEvent(101, date(2026, 11, 20), 4),
            RawRunEvent(102, date(2026, 12, 10), 3),  # attributed via orphan
            RawRunEvent(101, date(2026, 12, 15), 9),  # snapshot day -> excluded
            RawRunEvent(101, date(2025, 10, 15), 5),  # out-of-window -> excluded
            RawRunEvent(103, date(2026, 12, 5), 7),   # unmapped -> excluded
        ]
        snaps, monthly = rollup_attributed_runs(
            logical_jobs=self.jobs[:1],
            attributed_jobdefs=attributed,
            raw_runs=runs,
            prod_window_start=date(2025, 11, 10),
            nonprod_window_start=date(2026, 6, 18),
            snapshot_date=date(2026, 12, 15),
        )
        self.assertEqual(len(snaps), 1)
        self.assertEqual(snaps[0].total_attributed_runs, 7)
        self.assertEqual(snaps[0].runs_in_400d, 7)
        self.assertEqual(snaps[0].runs_in_30d, 7)
        self.assertEqual(sum(m.run_count for m in monthly), snaps[0].total_attributed_runs)


if __name__ == "__main__":
    unittest.main()
