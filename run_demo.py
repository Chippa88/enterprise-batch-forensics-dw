#!/usr/bin/env python3
"""1-Command End-to-End Demo Runner for Northstar Retail & Logistics DW Portfolio.

Steps:
1. Generate deterministic synthetic data & load SQLite star schema (data/northstar_dw.sqlite).
2. Run automated QA suite (exits non-zero on any contract or reconciliation failure).
3. Export all star tables & semantic views as CSVs to exports/powerbi/.
4. Build zero-CDN interactive GitHub Pages dashboard at docs/index.html.
"""

from __future__ import annotations

import sys

from src.config import DASHBOARD_HTML_PATH, DB_PATH, EXPORTS_DIR
from src.dashboard_builder import build_dashboard_html
from src.exporter import build_dashboard_payload, export_powerbi_csvs
from src.qa_runner import run_qa_suite
from src.warehouse import build_warehouse


def main() -> int:
    print("1/4 Building SQLite star schema warehouse (deterministic synthetic dataset)...")
    counts = build_warehouse(db_path=DB_PATH)
    for tbl, cnt in counts.items():
        print(f"    {tbl:30s} {cnt:>7,d} rows")

    print("\n2/4 Running automated QA & integrity suite...")
    qa_results = run_qa_suite(db_path=DB_PATH)
    passed = sum(1 for r in qa_results if r.passed)
    for r in qa_results:
        status = "PASS" if r.passed else "FAIL"
        print(f"    [{status}] {r.name}: {r.detail}")
    if passed != len(qa_results):
        print(f"\nERROR: QA suite failed ({passed}/{len(qa_results)} passed).", file=sys.stderr)
        return 1

    print("\n3/4 Exporting Power BI CSVs to exports/powerbi/...")
    exported = export_powerbi_csvs(db_path=DB_PATH, exports_dir=EXPORTS_DIR)
    print(f"    Exported {len(exported)} CSV files ({sum(exported.values()):,d} total rows).")

    print("\n4/4 Building zero-CDN interactive dashboard (docs/index.html)...")
    qa_summary = [{"name": r.name, "passed": r.passed, "detail": r.detail} for r in qa_results]
    payload = build_dashboard_payload(db_path=DB_PATH, qa_summary=qa_summary)
    out_html = build_dashboard_html(payload=payload, output_path=DASHBOARD_HTML_PATH)
    print(f"    Wrote {out_html} ({out_html.stat().st_size:,d} bytes).")

    print("\nALL STEPS SUCCEEDED.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
