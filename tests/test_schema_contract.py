"""DDL '-- GRAIN:' contract test, semantic model spec check, and end-to-end QA test."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from src.config import PROJECT_ROOT, SQL_SCHEMA_PATH
from src.qa_runner import check_grain_ddl_contract, run_qa_suite
from src.warehouse import build_warehouse


class TestSchemaContractAndEndToEndQA(unittest.TestCase):
    def test_every_create_table_has_grain_comment(self) -> None:
        res = check_grain_ddl_contract(SQL_SCHEMA_PATH)
        self.assertTrue(res.passed, msg=res.detail)

    def test_missing_grain_comment_fails_contract(self) -> None:
        bad_sql = "CREATE TABLE missing_grain_tbl (id INTEGER PRIMARY KEY);\n"
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "bad.sql"
            p.write_text(bad_sql, encoding="utf-8")
            res = check_grain_ddl_contract(p)
            self.assertFalse(res.passed)
            self.assertIn("missing_grain_tbl", res.detail)

    def test_powerbi_semantic_model_contract(self) -> None:
        spec_path = PROJECT_ROOT / "powerbi" / "semantic_model.json"
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        rels = {r["name"]: r for r in spec["relationships"]}
        self.assertTrue(rels["rel_bridge_job_condition_producer_active"]["isActive"])
        self.assertFalse(rels["rel_bridge_job_condition_consumer_inactive"]["isActive"])
        self.assertIn("fact_ops_ticket_island", spec["disconnectedTables"])
        for rel in spec["relationships"]:
            self.assertNotEqual(rel["fromTable"], "fact_ops_ticket_island")
            self.assertNotEqual(rel["toTable"], "fact_ops_ticket_island")

    def test_end_to_end_warehouse_and_qa_suite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test_northstar.sqlite"
            counts = build_warehouse(db_path=db_path)
            self.assertEqual(counts["dim_job"], 1600)
            self.assertGreaterEqual(counts["bridge_jobdef"], 2900)
            self.assertEqual(counts["dim_condition_coverage"], 3)

            qa_results = run_qa_suite(db_path=db_path)
            failures = [r for r in qa_results if not r.passed]
            self.assertEqual(failures, [], msg=f"QA failures: {failures}")


if __name__ == "__main__":
    unittest.main()
