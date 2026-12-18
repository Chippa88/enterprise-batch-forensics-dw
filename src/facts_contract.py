"""Single JSON fact contract + automated claims-audit gate.

facts_contract.json (repo root) is the ONE authoritative source of headline metrics.
It is computed directly from the built SQLite warehouse. run_demo.py then:
  * renders the README.md metrics block (between FACTS:BEGIN / FACTS:END markers),
  * renders the docs/index.html summary metrics (data-fact elements) and embeds the
    contract verbatim in docs/index.html.

The claims-audit gate proves, with zero tolerance:
  1. re-querying SQLite reproduces every contract metric exactly,
  2. every docs/index.html data-fact value (and the embedded contract) equals the contract,
  3. every README.md metrics-block value equals the contract,
  4. no contract metric is missing from either published surface.
"""

from __future__ import annotations

import html
import json
import re
import sqlite3
from pathlib import Path
from typing import Any

from .config import (
    DASHBOARD_HTML_PATH,
    DB_PATH,
    FACTS_CONTRACT_PATH,
    RAW_RUNS_PATH,
    README_PATH,
    RULES_VERSION,
    SNAPSHOT_DATE,
    STREAMING_STATS_PATH,
)

CONTRACT_VERSION = "1.0.0"
README_BEGIN = "<!-- FACTS:BEGIN -->"
README_END = "<!-- FACTS:END -->"

GATE_COLUMNS = (
    ("g1", "g1_zero_runs_400d"),
    ("g2", "g2_all_dummy"),
    ("g3", "g3_not_ordered_30d"),
    ("g4", "g4_untouched_180d"),
    ("g5", "g5_zero_downstream"),
    ("g6", "g6_not_protected"),
    ("g7", "g7_owner_signoff"),
)

ROW_COUNT_TABLES = (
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
)


def _scalar(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> Any:
    return conn.execute(sql, params).fetchone()[0]


def compute_contract_metrics(
    db_path: Path = DB_PATH,
    streaming_stats_path: Path = STREAMING_STATS_PATH,
    raw_runs_path: Path = RAW_RUNS_PATH,
    qa_passed: int | None = None,
    qa_total: int | None = None,
) -> dict[str, Any]:
    """Compute every authoritative headline metric directly from the SQLite warehouse."""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    m: dict[str, Any] = {}
    try:
        for tbl in ROW_COUNT_TABLES:
            m[f"row_counts.{tbl}"] = _scalar(conn, f"SELECT COUNT(*) FROM {tbl}")

        for mt in ("EXACT", "UNIQUE_NAME_ORPHAN", "UNMAPPED"):
            m[f"attribution.{mt}"] = _scalar(
                conn, "SELECT COUNT(*) FROM bridge_jobdef WHERE match_type = ?", (mt,)
            )

        for disp in (
            "READY_TO_DECOMMISSION",
            "HOLD_INCOMPLETE_EVIDENCE",
            "RETAIN",
            "IGNORE_STRUCTURAL_ENDCAP",
            "REVIEW_STALLED_CYCLIC",
        ):
            m[f"dispositions.{disp}"] = _scalar(
                conn,
                "SELECT COUNT(*) FROM fact_job_assessment WHERE overall_disposition = ?",
                (disp,),
            )

        for code, col in GATE_COLUMNS:
            for state in ("PASS", "FAIL", "UNKNOWN"):
                m[f"gates.{code}.{state}"] = _scalar(
                    conn, f"SELECT COUNT(*) FROM fact_job_assessment WHERE {col} = ?", (state,)
                )

        snap_total = _scalar(conn, "SELECT COALESCE(SUM(total_attributed_runs), 0) FROM fact_job_activity_snapshot")
        monthly_total = _scalar(conn, "SELECT COALESCE(SUM(run_count), 0) FROM fact_job_run_monthly")
        discrepancies = _scalar(
            conn,
            """
            WITH monthly_sum AS (
                SELECT job_key, SUM(run_count) AS s FROM fact_job_run_monthly GROUP BY job_key
            )
            SELECT COUNT(*) FROM fact_job_activity_snapshot s
            LEFT JOIN monthly_sum m ON m.job_key = s.job_key
            WHERE s.total_attributed_runs <> COALESCE(m.s, 0)
            """,
        )
        m["reconciliation.snapshot_total_runs"] = snap_total
        m["reconciliation.monthly_total_runs"] = monthly_total
        m["reconciliation.discrepancies"] = discrepancies

        uncovered = """
            FROM fact_job_assessment a
            JOIN dim_job j ON j.job_key = a.job_key
            LEFT JOIN dim_condition_coverage cc ON cc.data_center = j.data_center
            WHERE cc.data_center IS NULL AND a.g5_zero_downstream = ?
        """
        m["g5.pass_in_uncovered_dcs"] = _scalar(conn, "SELECT COUNT(*) " + uncovered, ("PASS",))
        m["g5.unknown_in_uncovered_dcs"] = _scalar(conn, "SELECT COUNT(*) " + uncovered, ("UNKNOWN",))

        div = conn.execute(
            """
            SELECT month_key, month_label, days_covered, coverage_status, total_runs, runs_per_covered_day
            FROM vw_divested_unit_monthly WHERE env = 'PROD' ORDER BY month_key
            """
        ).fetchall()
        if len(div) >= 3:
            first, prev, last = div[0], div[-2], div[-1]
            m["divested_prod.opening_month_label"] = first["month_label"]
            m["divested_prod.opening_days_covered"] = first["days_covered"]
            m["divested_prod.opening_raw_runs"] = first["total_runs"]
            m["divested_prod.opening_runs_per_covered_day"] = first["runs_per_covered_day"]
            m["divested_prod.snapshot_month_label"] = last["month_label"]
            m["divested_prod.snapshot_days_covered"] = last["days_covered"]
            m["divested_prod.snapshot_raw_runs"] = last["total_runs"]
            m["divested_prod.snapshot_runs_per_covered_day"] = last["runs_per_covered_day"]
            m["divested_prod.previous_full_month_raw_runs"] = prev["total_runs"]
            m["divested_prod.raw_cliff_drop_pct"] = round((1 - last["total_runs"] / prev["total_runs"]) * 100)

        m["coverage.full_condition_dcs"] = _scalar(conn, "SELECT COUNT(*) FROM dim_condition_coverage")
        m["coverage.all_dcs"] = _scalar(conn, "SELECT COUNT(DISTINCT data_center) FROM dim_job")
    finally:
        conn.close()

    if Path(streaming_stats_path).exists():
        st = json.loads(Path(streaming_stats_path).read_text(encoding="utf-8"))
        m["streaming.chunk_size"] = st["chunk_size"]
        m["streaming.chunks_read"] = st["chunks_read"]
        m["streaming.max_chunk_rows"] = st["max_chunk_rows"]
        m["streaming.raw_events_read"] = st["raw_events_read"]
    if Path(raw_runs_path).exists():
        with Path(raw_runs_path).open("r", encoding="utf-8") as fh:
            m["streaming.raw_file_lines"] = sum(1 for line in fh if line.strip())

    if qa_passed is not None:
        m["qa.passed"] = qa_passed
    if qa_total is not None:
        m["qa.total"] = qa_total
    return m


def build_contract(metrics: dict[str, Any]) -> dict[str, Any]:
    return {
        "contract_version": CONTRACT_VERSION,
        "company": "Northstar Retail & Logistics",
        "snapshot_date": SNAPSHOT_DATE.isoformat(),
        "rules_version": RULES_VERSION,
        "source": "Computed directly from data/northstar_dw.sqlite by src/facts_contract.py",
        "metrics": dict(sorted(metrics.items())),
    }


def write_contract(contract: dict[str, Any], path: Path = FACTS_CONTRACT_PATH) -> Path:
    Path(path).write_text(json.dumps(contract, indent=2) + "\n", encoding="utf-8")
    return Path(path)


def load_contract(path: Path = FACTS_CONTRACT_PATH) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def format_metric(value: Any) -> str:
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.2f}"
    return str(value)


def parse_metric(text: str) -> Any:
    s = html.unescape(text).strip()
    plain = s.replace(",", "")
    if re.fullmatch(r"-?\d+", plain):
        return int(plain)
    if re.fullmatch(r"-?\d+\.\d+", plain):
        return float(plain)
    return s


METRIC_LABELS = {
    "row_counts.dim_job": "Logical jobs (dim_job)",
    "row_counts.bridge_jobdef": "Versioned job definitions (bridge_jobdef)",
    "row_counts.dim_month": "Calendar months (dim_month)",
    "row_counts.dim_condition_coverage": "Data centers with FULL condition coverage",
    "row_counts.bridge_job_condition": "Directed dependency edges (bridge_job_condition)",
    "row_counts.dim_erp_chain_map": "Logical job x ERP process chain rows",
    "row_counts.fact_job_activity_snapshot": "Snapshot activity rows",
    "row_counts.fact_job_run_monthly": "Monthly run rows",
    "row_counts.fact_job_assessment": "Assessment rows",
    "row_counts.fact_ops_ticket_island": "ITSM context tickets (disconnected island)",
    "row_counts.stg_raw_run": "Raw run events staged from disk (stg_raw_run)",
    "attribution.EXACT": "Job definitions matched EXACT",
    "attribution.UNIQUE_NAME_ORPHAN": "Job definitions reattributed UNIQUE_NAME_ORPHAN",
    "attribution.UNMAPPED": "Job definitions UNMAPPED (incl. generic-name guard)",
    "dispositions.READY_TO_DECOMMISSION": "Disposition: READY_TO_DECOMMISSION",
    "dispositions.HOLD_INCOMPLETE_EVIDENCE": "Disposition: HOLD_INCOMPLETE_EVIDENCE",
    "dispositions.RETAIN": "Disposition: RETAIN",
    "dispositions.IGNORE_STRUCTURAL_ENDCAP": "Disposition: IGNORE_STRUCTURAL_ENDCAP",
    "dispositions.REVIEW_STALLED_CYCLIC": "Disposition: REVIEW_STALLED_CYCLIC",
    "reconciliation.snapshot_total_runs": "Snapshot total attributed runs",
    "reconciliation.monthly_total_runs": "Monthly total runs",
    "reconciliation.discrepancies": "Monthly-to-snapshot reconciliation discrepancies",
    "g5.pass_in_uncovered_dcs": "G5 = PASS in uncovered data centers",
    "g5.unknown_in_uncovered_dcs": "G5 = UNKNOWN in uncovered data centers",
    "divested_prod.opening_days_covered": "Divested PROD opening partial month: covered days",
    "divested_prod.opening_raw_runs": "Divested PROD opening partial month: raw runs",
    "divested_prod.opening_runs_per_covered_day": "Divested PROD opening partial month: runs/covered day",
    "divested_prod.snapshot_days_covered": "Divested PROD snapshot partial month: covered days",
    "divested_prod.snapshot_raw_runs": "Divested PROD snapshot partial month: raw runs",
    "divested_prod.snapshot_runs_per_covered_day": "Divested PROD snapshot partial month: runs/covered day",
    "divested_prod.previous_full_month_raw_runs": "Divested PROD month before snapshot month: raw runs",
    "divested_prod.raw_cliff_drop_pct": "Divested PROD raw-total artificial cliff into snapshot month (%)",
    "streaming.chunk_size": "Streaming ETL chunk size (rows)",
    "streaming.chunks_read": "Streaming ETL chunks read from disk",
    "streaming.max_chunk_rows": "Streaming ETL largest chunk buffer (rows)",
    "qa.passed": "Automated QA checks passed",
    "qa.total": "Automated QA checks total",
}


def render_readme_block(contract: dict[str, Any]) -> str:
    lines = [
        README_BEGIN,
        "<!-- Auto-generated from facts_contract.json by run_demo.py. Do not edit by hand. -->",
        "| Metric | Value | Contract key |",
        "|---|---:|---|",
    ]
    for key, value in contract["metrics"].items():
        label = METRIC_LABELS.get(key, key)
        lines.append("| " + label + " | " + format_metric(value) + " | " + key + " |")
    lines.append(README_END)
    return "\n".join(lines)


def update_readme(contract: dict[str, Any], readme_path: Path = README_PATH) -> None:
    text = Path(readme_path).read_text(encoding="utf-8")
    if README_BEGIN not in text or README_END not in text:
        raise RuntimeError("README.md is missing the FACTS:BEGIN / FACTS:END markers")
    start = text.index(README_BEGIN)
    end = text.index(README_END) + len(README_END)
    Path(readme_path).write_text(text[:start] + render_readme_block(contract) + text[end:], encoding="utf-8")


_DATA_FACT_RE = re.compile(
    r'<(?P<tag>[a-zA-Z0-9]+)\b[^>]*\bdata-fact="(?P<key>[^"]+)"[^>]*>(?P<val>[^<]*)</(?P=tag)>'
)
_EMBEDDED_RE = re.compile(
    r'<script id="facts-contract" type="application/json">(?P<json>.*?)<\/script>', re.DOTALL
)
_README_ROW_RE = re.compile(r"^\|\s*(?P<label>[^|]*?)\s*\|\s*(?P<val>[^|]*?)\s*\|\s*(?P<key>[A-Za-z0-9_.]+)\s*\|\s*$")


def _same(a: Any, b: Any) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return abs(float(a) - float(b)) < 1e-9
    return a == b


def audit_claims(
    db_path: Path = DB_PATH,
    contract_path: Path = FACTS_CONTRACT_PATH,
    html_path: Path = DASHBOARD_HTML_PATH,
    readme_path: Path = README_PATH,
    streaming_stats_path: Path = STREAMING_STATS_PATH,
    raw_runs_path: Path = RAW_RUNS_PATH,
) -> list[tuple[str, bool, str]]:
    """Return [(check_name, passed, detail)]."""
    results: list[tuple[str, bool, str]] = []
    if not Path(contract_path).exists():
        return [("claims_contract_exists", False, f"missing {contract_path}")]
    contract = load_contract(contract_path)
    metrics: dict[str, Any] = contract.get("metrics", {})

    fresh = compute_contract_metrics(
        db_path=db_path,
        streaming_stats_path=streaming_stats_path,
        raw_runs_path=raw_runs_path,
        qa_passed=metrics.get("qa.passed"),
        qa_total=metrics.get("qa.total"),
    )
    diffs = [
        k for k in sorted(set(fresh) | set(metrics))
        if k not in fresh or k not in metrics or not _same(fresh.get(k), metrics.get(k))
    ]
    results.append((
        "claims_contract_matches_sqlite",
        not diffs and len(metrics) > 0,
        f"{len(metrics)} contract metrics checked against SQLite, {len(diffs)} discrepancies"
        + (f": {diffs[:5]}" if diffs else ""),
    ))

    if not Path(html_path).exists():
        results.append(("claims_dashboard_matches_contract", False, f"missing {html_path}"))
    else:
        doc = Path(html_path).read_text(encoding="utf-8")
        # Only server-rendered markup carries claims; JS templates inside <script> are excluded.
        markup = re.sub(r"<script\b.*?</script>", "", doc, flags=re.DOTALL | re.IGNORECASE)
        found: dict[str, list[Any]] = {}
        for mt in _DATA_FACT_RE.finditer(markup):
            found.setdefault(mt.group("key"), []).append(parse_metric(mt.group("val")))
        bad = [k for k, vals in found.items() if k not in metrics or any(not _same(v, metrics[k]) for v in vals)]
        missing = [k for k in metrics if k not in found]
        embedded_ok = False
        em = _EMBEDDED_RE.search(doc)
        if em:
            try:
                embedded_ok = json.loads(em.group("json").replace("<\\/", "</")) == contract
            except json.JSONDecodeError:
                embedded_ok = False
        ok = not bad and not missing and embedded_ok
        results.append((
            "claims_dashboard_matches_contract",
            ok,
            f"{sum(len(v) for v in found.values())} data-fact values across {len(found)} keys; "
            f"conflicting={len(bad)} missing={len(missing)} embedded_contract_identical={embedded_ok}"
            + (f"; conflicting keys={bad[:5]}" if bad else "")
            + (f"; missing keys={missing[:5]}" if missing else ""),
        ))

    if not Path(readme_path).exists():
        results.append(("claims_readme_matches_contract", False, f"missing {readme_path}"))
    else:
        text = Path(readme_path).read_text(encoding="utf-8")
        if README_BEGIN not in text or README_END not in text:
            results.append(("claims_readme_matches_contract", False, "README metrics block markers missing"))
        else:
            block = text[text.index(README_BEGIN): text.index(README_END)]
            rows: dict[str, Any] = {}
            dup: list[str] = []
            for line in block.splitlines():
                rm = _README_ROW_RE.match(line.strip())
                if rm and rm.group("key") not in ("Contract",):
                    key = rm.group("key")
                    if key in rows:
                        dup.append(key)
                    rows[key] = parse_metric(rm.group("val"))
            bad = [k for k, v in rows.items() if k not in metrics or not _same(v, metrics[k])]
            missing = [k for k in metrics if k not in rows]
            ok = not bad and not missing and not dup
            results.append((
                "claims_readme_matches_contract",
                ok,
                f"{len(rows)} README metric rows; conflicting={len(bad)} missing={len(missing)} duplicates={len(dup)}"
                + (f"; conflicting keys={bad[:5]}" if bad else "")
                + (f"; missing keys={missing[:5]}" if missing else ""),
            ))
    return results
