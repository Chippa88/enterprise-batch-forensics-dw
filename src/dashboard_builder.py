"""Build the zero-CDN, self-contained interactive HTML dashboard for GitHub Pages."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .config import DASHBOARD_HTML_PATH

TEMPLATE_PATH = Path(__file__).resolve().parent / "dashboard_template.html"


def build_dashboard_html(
    payload: dict[str, Any],
    output_path: Path = DASHBOARD_HTML_PATH,
    template_path: Path = TEMPLATE_PATH,
) -> Path:
    """Write the self-contained zero-CDN interactive dashboard to docs/index.html."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    template = template_path.read_text(encoding="utf-8")
    serialized = json.dumps(payload, separators=(",", ":")).replace("</", r"<\/")
    html = template.replace("__PAYLOAD_JSON__", serialized)
    output_path.write_text(html, encoding="utf-8")
    return output_path
