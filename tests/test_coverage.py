"""Unit tests for complete-day coverage math (src/coverage.py)."""

from __future__ import annotations

import unittest
from datetime import date

from src.config import (
    CALENDAR_END_YM,
    CALENDAR_START_YM,
    NONPROD_WINDOW_START,
    PROD_WINDOW_START,
    SNAPSHOT_DATE,
)
from src.coverage import (
    compute_month_days_covered,
    generate_dim_month_rows,
    is_date_covered,
    last_complete_day,
)


class TestCoverageMath(unittest.TestCase):
    def test_snapshot_day_is_excluded(self) -> None:
        self.assertEqual(last_complete_day(date(2026, 12, 15)), date(2026, 12, 14))
        self.assertFalse(
            is_date_covered(
                date(2026, 12, 15), "PROD", PROD_WINDOW_START, NONPROD_WINDOW_START, SNAPSHOT_DATE
            )
        )
        self.assertTrue(
            is_date_covered(
                date(2026, 12, 14), "PROD", PROD_WINDOW_START, NONPROD_WINDOW_START, SNAPSHOT_DATE
            )
        )

    def test_opening_and_snapshot_months_are_partial(self) -> None:
        # PROD opening month: 2025-11-10..2025-11-30 = 21 complete days
        days, status = compute_month_days_covered(2025, 11, PROD_WINDOW_START, SNAPSHOT_DATE)
        self.assertEqual((days, status), (21, "PARTIAL"))

        # Snapshot month: 2026-12-01..2026-12-14 = 14 complete days (Dec 15 excluded)
        days, status = compute_month_days_covered(2026, 12, PROD_WINDOW_START, SNAPSHOT_DATE)
        self.assertEqual((days, status), (14, "PARTIAL"))

    def test_full_and_none_coverage_months(self) -> None:
        self.assertEqual(
            compute_month_days_covered(2025, 10, PROD_WINDOW_START, SNAPSHOT_DATE),
            (0, "NONE"),
        )
        self.assertEqual(
            compute_month_days_covered(2026, 2, PROD_WINDOW_START, SNAPSHOT_DATE),
            (28, "FULL"),
        )
        self.assertEqual(
            compute_month_days_covered(2027, 1, PROD_WINDOW_START, SNAPSHOT_DATE),
            (0, "NONE"),
        )

    def test_separate_prod_and_nonprod_windows(self) -> None:
        rows = generate_dim_month_rows(
            CALENDAR_START_YM,
            CALENDAR_END_YM,
            PROD_WINDOW_START,
            NONPROD_WINDOW_START,
            SNAPSHOT_DATE,
        )
        by_key = {r.month_key: r for r in rows}

        # 2026-03 is FULL for PROD, NONE for NONPROD
        self.assertEqual(by_key["2026-03"].prod_coverage, "FULL")
        self.assertEqual(by_key["2026-03"].prod_days_covered, 31)
        self.assertEqual(by_key["2026-03"].nonprod_coverage, "NONE")
        self.assertEqual(by_key["2026-03"].nonprod_days_covered, 0)

        # 2026-06 is FULL for PROD, PARTIAL (13d) for NONPROD
        self.assertEqual(by_key["2026-06"].prod_coverage, "FULL")
        self.assertEqual(by_key["2026-06"].nonprod_coverage, "PARTIAL")
        self.assertEqual(by_key["2026-06"].nonprod_days_covered, 13)

        # Exact total covered days across calendar: PROD=400, NONPROD=180
        self.assertEqual(sum(r.prod_days_covered for r in rows), 400)
        self.assertEqual(sum(r.nonprod_days_covered for r in rows), 180)


if __name__ == "__main__":
    unittest.main()
