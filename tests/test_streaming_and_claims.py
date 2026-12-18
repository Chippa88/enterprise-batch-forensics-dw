"""Tests for chunked disk-streaming ETL and the single fact contract + claims-audit gate."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path

from src.config import DEFAULT_CHUNK_SIZE, PROJECT_ROOT
from src.facts_contract import audit_claims, build_contract, compute_contract_metrics, update_readme, write_contract
from src.qa_runner import run_claims_audit, warehouse_fingerprint
from src.warehouse import build_warehouse


class TestChunkedDiskStreaming(unittest.TestCase):
    def test_chunk_sizes_produce_identical_warehouse_and_bounded_buffers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            prints = {}
            raws = {}
            for cs in (250, DEFAULT_CHUNK_SIZE):
                d = root / f"cs{cs}"
                d.mkdir()
                build_warehouse(db_path=d / "dw.sqlite", chunk_size=cs)
                raw = d / "raw_runs.ndjson"
                self.assertTrue(raw.exists(), "raw run stream must be written to disk")
                stats = json.loads((d / "streaming_stats.json").read_text(encoding="utf-8"))
                self.assertEqual(stats["chunk_size"], cs)
                self.assertLessEqual(stats["max_chunk_rows"], cs)
                with raw.open(encoding="utf-8") as fh:
                    lines = sum(1 for line in fh if line.strip())
                self.assertEqual(lines, stats["raw_events_read"])
                self.assertGreater(stats["chunks_read"], 1 if cs == 250 else 0)
                prints[cs] = warehouse_fingerprint(d / "dw.sqlite")
                raws[cs] = raw.read_bytes()
            self.assertEqual(raws[250], raws[DEFAULT_CHUNK_SIZE])
            self.assertEqual(prints[250], prints[DEFAULT_CHUNK_SIZE])
            self.assertIn("stg_raw_run", prints[250])

    def test_invalid_chunk_size_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                build_warehouse(db_path=Path(tmp) / "dw.sqlite", chunk_size=0)


class TestClaimsAuditGate(unittest.TestCase):
    """Uses copies of the committed pipeline outputs so the repo is never mutated."""

    @classmethod
    def setUpClass(cls) -> None:
        needed = ["facts_contract.json", "docs/index.html", "README.md", "data/northstar_dw.sqlite"]
        missing = [n for n in needed if not (PROJECT_ROOT / n).exists()]
        if missing:
            raise unittest.SkipTest(f"run python3 run_demo.py first; missing {missing}")

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        (root / "data").mkdir()
        (root / "docs").mkdir()
        for rel in ("facts_contract.json", "docs/index.html", "README.md", "data/northstar_dw.sqlite",
                    "data/streaming_stats.json", "data/raw_runs.ndjson"):
            shutil.copy2(PROJECT_ROOT / rel, root / rel)
        self.paths = dict(
            db_path=root / "data/northstar_dw.sqlite",
            contract_path=root / "facts_contract.json",
            html_path=root / "docs/index.html",
            readme_path=root / "README.md",
            streaming_stats_path=root / "data/streaming_stats.json",
            raw_runs_path=root / "data/raw_runs.ndjson",
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _results(self) -> dict[str, bool]:
        return {r.name: r.passed for r in run_claims_audit(**self.paths)}

    def test_baseline_claims_audit_passes(self) -> None:
        res = self._results()
        self.assertEqual(len(res), 3)
        self.assertTrue(all(res.values()), res)

    def test_mutated_contract_fails(self) -> None:
        p = self.paths["contract_path"]
        c = json.loads(p.read_text(encoding="utf-8"))
        c["metrics"]["row_counts.dim_job"] += 1
        p.write_text(json.dumps(c, indent=2), encoding="utf-8")
        res = self._results()
        self.assertFalse(res["claims_contract_matches_sqlite"])
        self.assertFalse(res["claims_dashboard_matches_contract"])
        self.assertFalse(res["claims_readme_matches_contract"])

    def test_mutated_dashboard_fails(self) -> None:
        p = self.paths["html_path"]
        doc = p.read_text(encoding="utf-8")
        old = 'data-fact="dispositions.READY_TO_DECOMMISSION">218<'
        self.assertIn(old, doc)
        p.write_text(doc.replace(old, 'data-fact="dispositions.READY_TO_DECOMMISSION">219<', 1), encoding="utf-8")
        res = self._results()
        self.assertFalse(res["claims_dashboard_matches_contract"])
        self.assertTrue(res["claims_contract_matches_sqlite"])

    def test_mutated_embedded_contract_fails(self) -> None:
        p = self.paths["html_path"]
        doc = p.read_text(encoding="utf-8")
        old = '"reconciliation.discrepancies":0'
        self.assertIn(old, doc)
        p.write_text(doc.replace(old, '"reconciliation.discrepancies":1', 1), encoding="utf-8")
        self.assertFalse(self._results()["claims_dashboard_matches_contract"])

    def test_mutated_readme_fails(self) -> None:
        p = self.paths["readme_path"]
        text = p.read_text(encoding="utf-8")
        old = "| 163,290 | reconciliation.snapshot_total_runs |"
        self.assertIn(old, text)
        p.write_text(text.replace(old, "| 163,291 | reconciliation.snapshot_total_runs |", 1), encoding="utf-8")
        res = self._results()
        self.assertFalse(res["claims_readme_matches_contract"])
        self.assertTrue(res["claims_dashboard_matches_contract"])

    def test_removed_readme_row_fails(self) -> None:
        p = self.paths["readme_path"]
        lines = p.read_text(encoding="utf-8").splitlines()
        lines = [ln for ln in lines if not ln.endswith("| attribution.UNMAPPED |")]
        p.write_text("\n".join(lines) + "\n", encoding="utf-8")
        self.assertFalse(self._results()["claims_readme_matches_contract"])


if __name__ == "__main__":
    unittest.main()
