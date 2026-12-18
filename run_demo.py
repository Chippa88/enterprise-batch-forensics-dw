#!/usr/bin/env python3
"""1-Command End-to-End Demo Runner for Northstar Retail & Logistics DW Portfolio.

Steps:
1. Stream deterministic synthetic raw runs to data/raw_runs.ndjson and load the SQLite
   star schema (data/northstar_dw.sqlite) with chunked disk-streaming ingest.
2. Run automated structural + streaming QA suite (exits non-zero on any failure).
3. Export all star tables & semantic views as CSVs to exports/powerbi/.
4. Emit the single fact contract facts_contract.json from the warehouse.
5. Render README.md metrics block and zero-CDN dashboard docs/index.html from the contract.
6. Run the automated claims-audit gate (SQLite vs contract vs dashboard vs README).
"""

from __future__ import annotations

import argparse
import sys

from src.config import (
    DASHBOARD_HTML_PATH,
    DB_PATH,
    DEFAULT_CHUNK_SIZE,
    EXPORTS_DIR,
    FACTS_CONTRACT_PATH,
    README_PATH,
)
from src.dashboard_builder import build_dashboard_html
from src.exporter import build_dashboard_payload, export_powerbi_csvs
from src.facts_contract import build_contract, compute_contract_metrics, update_readme, write_contract
from src.qa_runner import run_claims_audit, run_qa_suite
from src.warehouse import build_warehouse


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Northstar DW portfolio demo")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE,
                        help=f"raw-run ingest chunk size (default {DEFAULT_CHUNK_SIZE})")
    args = parser.parse_args(argv)

    print(f"1/6 Streaming synthetic raw runs to disk and building SQLite warehouse (chunk_size={args.chunk_size})...")
    counts = build_warehouse(db_path=DB_PATH, chunk_size=args.chunk_size)
    for tbl, cnt in counts.items():
        print(f"    {tbl:30s} {cnt:>7,d} rows")

    print("\n2/6 Running automated QA & integrity suite (incl. chunked streaming checks)...")
    qa_results = run_qa_suite(db_path=DB_PATH)
    passed = sum(1 for r in qa_results if r.passed)
    for r in qa_results:
        print(f"    [{'PASS' if r.passed else 'FAIL'}] {r.name}: {r.detail}")
    if passed != len(qa_results):
        print(f"\nERROR: QA suite failed ({passed}/{len(qa_results)} passed).", file=sys.stderr)
        return 1

    print("\n3/6 Exporting Power BI CSVs to exports/powerbi/...")
    exported = export_powerbi_csvs(db_path=DB_PATH, exports_dir=EXPORTS_DIR)
    print(f"    Exported {len(exported)} CSV files ({sum(exported.values()):,d} total rows).")

    print("\n4/6 Emitting single fact contract facts_contract.json from the warehouse...")
    metrics = compute_contract_metrics(db_path=DB_PATH, qa_passed=passed, qa_total=len(qa_results))
    contract = build_contract(metrics)
    write_contract(contract, FACTS_CONTRACT_PATH)
    print(f"    Wrote {FACTS_CONTRACT_PATH.name} ({len(metrics)} metrics).")

    print("\n5/6 Rendering README.md metrics block and docs/index.html from facts_contract.json...")
    update_readme(contract, README_PATH)
    qa_summary = [{"name": r.name, "passed": r.passed, "detail": r.detail} for r in qa_results]
    payload = build_dashboard_payload(db_path=DB_PATH, qa_summary=qa_summary)
    out_html = build_dashboard_html(payload=payload, contract=contract, output_path=DASHBOARD_HTML_PATH)
    print(f"    Wrote {out_html} ({out_html.stat().st_size:,d} bytes).")

    print("\n6/6 Running automated claims-audit gate...")
    claims = run_claims_audit()
    for r in claims:
        print(f"    [{'PASS' if r.passed else 'FAIL'}] {r.name}: {r.detail}")
    c_passed = sum(1 for r in claims if r.passed)
    if c_passed != len(claims):
        print(f"\nERROR: claims-audit gate failed ({c_passed}/{len(claims)} passed).", file=sys.stderr)
        return 1

    print(f"\nALL STEPS SUCCEEDED. QA {passed}/{len(qa_results)} PASS, claims audit {c_passed}/{len(claims)} PASS.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
