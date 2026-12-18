"""Build the zero-CDN, self-contained interactive HTML dashboard for GitHub Pages.

Summary metrics are rendered server-side from facts_contract.json (data-fact elements),
and the contract itself is embedded verbatim so the claims-audit gate can verify both.
"""

from __future__ import annotations

import html as html_lib
import json
from pathlib import Path
from typing import Any

from .config import DASHBOARD_HTML_PATH
from .facts_contract import METRIC_LABELS, format_metric

TEMPLATE_PATH = Path(__file__).resolve().parent / "dashboard_template.html"


def _e(v: Any) -> str:
    return html_lib.escape(str(v), quote=True)


def render_kpi_cards(metrics: dict[str, Any]) -> str:
    f = format_metric
    cards = [
        ("Logical Jobs", "row_counts.dim_job", f(metrics["row_counts.dim_job"]),
         f(metrics["row_counts.bridge_jobdef"]) + " versioned defs", "primary"),
        ("Ready to Decommission", "dispositions.READY_TO_DECOMMISSION",
         f(metrics["dispositions.READY_TO_DECOMMISSION"]), "All 7 gates PASS", "pass"),
        ("Hold (Incomplete Evidence)", "dispositions.HOLD_INCOMPLETE_EVIDENCE",
         f(metrics["dispositions.HOLD_INCOMPLETE_EVIDENCE"]), "0 FAIL, &gt;=1 UNKNOWN", "warn"),
        ("Retain", "dispositions.RETAIN", f(metrics["dispositions.RETAIN"]), "&gt;=1 gate FAIL", ""),
        ("Stalled Cyclic Review", "dispositions.REVIEW_STALLED_CYCLIC",
         f(metrics["dispositions.REVIEW_STALLED_CYCLIC"]),
         f(metrics["dispositions.IGNORE_STRUCTURAL_ENDCAP"]) + " active structural ignored", "warn"),
        ("Unmapped / Guarded Defs", "attribution.UNMAPPED", f(metrics["attribution.UNMAPPED"]),
         f(metrics["attribution.UNIQUE_NAME_ORPHAN"]) + " unique-name orphans", ""),
    ]
    return "".join(
        '<div class="kpi ' + cls + '"><div class="kpi-label">' + label + '</div>'
        '<div class="kpi-value" data-fact="' + key + '">' + val + '</div>'
        '<div class="kpi-sub">' + sub + '</div></div>'
        for label, key, val, sub, cls in cards
    )


def render_qa_cards(metrics: dict[str, Any]) -> str:
    f = format_metric
    cards = [
        ("Canonical Attribution (bridge_jobdef)",
         f(metrics["attribution.EXACT"]) + " EXACT / " + f(metrics["attribution.UNIQUE_NAME_ORPHAN"]) + " ORPHAN",
         '<span data-fact="attribution.UNMAPPED">' + f(metrics["attribution.UNMAPPED"]) + "</span> UNMAPPED (generic names protected from fan-out)"),
        ("Condition Coverage Registry",
         '<span data-fact="coverage.full_condition_dcs">' + f(metrics["coverage.full_condition_dcs"]) + "</span> / "
         '<span data-fact="coverage.all_dcs">' + f(metrics["coverage.all_dcs"]) + "</span> DCs FULL",
         '<span data-fact="g5.pass_in_uncovered_dcs">' + f(metrics["g5.pass_in_uncovered_dcs"]) + "</span> G5=PASS in uncovered DCs (NS-DC-NORTH, NS-DC-SOUTH)"),
        ("Cross-Grain Run Reconciliation",
         '<span data-fact="reconciliation.discrepancies">' + f(metrics["reconciliation.discrepancies"]) + "</span> Discrepancies",
         '<span data-fact="row_counts.fact_job_run_monthly">' + f(metrics["row_counts.fact_job_run_monthly"]) + "</span> monthly rows reconcile to snapshot totals"),
        ("ITSM Context Island",
         '<span data-fact="row_counts.fact_ops_ticket_island">' + f(metrics["row_counts.fact_ops_ticket_island"]) + "</span> Tickets (0 FKs)",
         "Name-only TREATAS lookup; never joined in star or gate verdicts"),
    ]
    return "".join(
        '<div class="qa-card"><div class="qa-title">' + t + '</div><div class="qa-main">' + m + '</div><div class="qa-detail">' + d + "</div></div>"
        for t, m, d in cards
    )


def render_ledger(metrics: dict[str, Any]) -> str:
    return "".join(
        "<tr><td>" + _e(METRIC_LABELS.get(k, k)) + '</td><td class="mono" data-fact="' + _e(k) + '">'
        + _e(format_metric(v)) + '</td><td class="mono">' + _e(k) + "</td></tr>"
        for k, v in metrics.items()
    )


def build_dashboard_html(
    payload: dict[str, Any],
    contract: dict[str, Any],
    output_path: Path = DASHBOARD_HTML_PATH,
    template_path: Path = TEMPLATE_PATH,
) -> Path:
    """Write the self-contained zero-CDN interactive dashboard to docs/index.html."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    template = template_path.read_text(encoding="utf-8")
    metrics = contract["metrics"]
    html = template.replace("__PAYLOAD_JSON__", json.dumps(payload, separators=(",", ":")).replace("</", r"<\/"))
    html = html.replace("__FACTS_CONTRACT_JSON__", json.dumps(contract, separators=(",", ":")).replace("</", r"<\/"))
    html = html.replace("__KPI_CARDS__", render_kpi_cards(metrics))
    html = html.replace("__QA_CARDS__", render_qa_cards(metrics))
    html = html.replace("__FACTS_LEDGER__", render_ledger(metrics))
    output_path.write_text(html, encoding="utf-8")
    return output_path
