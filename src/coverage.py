"""Pure complete-day coverage math for dim_month and run-event windowing."""

from __future__ import annotations

import calendar
from dataclasses import dataclass
from datetime import date, timedelta


@dataclass(frozen=True)
class MonthCoverage:
    month_key: str
    year_num: int
    month_num: int
    days_in_month: int
    prod_days_covered: int
    prod_coverage: str
    nonprod_days_covered: int
    nonprod_coverage: str


def last_complete_day(snapshot_date: date) -> date:
    """Exclude the snapshot day itself; only complete days strictly before snapshot_date count."""
    return snapshot_date - timedelta(days=1)


def compute_month_days_covered(
    year: int,
    month: int,
    window_start: date,
    snapshot_date: date,
) -> tuple[int, str]:
    """Return (complete_days_covered, status['FULL'|'PARTIAL'|'NONE']) for one calendar month."""
    days_in_month = calendar.monthrange(year, month)[1]
    month_start = date(year, month, 1)
    month_end = date(year, month, days_in_month)
    window_end = last_complete_day(snapshot_date)

    if window_end < window_start:
        return 0, "NONE"

    overlap_start = max(month_start, window_start)
    overlap_end = min(month_end, window_end)

    if overlap_end < overlap_start:
        return 0, "NONE"

    covered = (overlap_end - overlap_start).days + 1
    if covered == days_in_month:
        return covered, "FULL"
    return covered, "PARTIAL"


def is_date_covered(
    run_date: date,
    env: str,
    prod_window_start: date,
    nonprod_window_start: date,
    snapshot_date: date,
) -> bool:
    """Return True iff run_date falls on a complete covered day for the given environment."""
    if env == "PROD":
        start = prod_window_start
    elif env == "NONPROD":
        start = nonprod_window_start
    else:
        raise ValueError(f"Unknown env: {env!r}")

    end = last_complete_day(snapshot_date)
    return start <= run_date <= end


def generate_dim_month_rows(
    start_ym: tuple[int, int],
    end_ym: tuple[int, int],
    prod_window_start: date,
    nonprod_window_start: date,
    snapshot_date: date,
) -> list[MonthCoverage]:
    """Generate dim_month rows from start_ym through end_ym inclusive."""
    rows: list[MonthCoverage] = []
    year, month = start_ym
    end_year, end_month = end_ym

    while (year, month) <= (end_year, end_month):
        days_in_month = calendar.monthrange(year, month)[1]
        prod_days, prod_cov = compute_month_days_covered(
            year, month, prod_window_start, snapshot_date
        )
        nonprod_days, nonprod_cov = compute_month_days_covered(
            year, month, nonprod_window_start, snapshot_date
        )
        rows.append(
            MonthCoverage(
                month_key=f"{year:04d}-{month:02d}",
                year_num=year,
                month_num=month,
                days_in_month=days_in_month,
                prod_days_covered=prod_days,
                prod_coverage=prod_cov,
                nonprod_days_covered=nonprod_days,
                nonprod_coverage=nonprod_cov,
            )
        )
        if month == 12:
            year += 1
            month = 1
        else:
            month += 1

    return rows
