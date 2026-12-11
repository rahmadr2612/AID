import tempfile
import unittest
import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from src.pipeline import ROOT, _pick_latest, _surrogate_key, _to_decimal, run
from src.validation.schema import inspect_schema
from src.monitoring.freshness import freshness_report
import pandas as pd


class PipelineTests(unittest.TestCase):
    def test_latest_update_wins_deterministically(self):
        df = pd.DataFrame({"id": [1, 1], "updated": ["2025-01-01", "2025-01-02"], "value": ["old", "new"]})
        self.assertEqual(_pick_latest(df, "id", "updated").iloc[0].value, "new")

    def test_latest_update_does_not_select_null_timestamp_over_known_update(self):
        df = pd.DataFrame({"id": [1, 1], "updated": ["2025-01-02", None], "value": ["known", "unknown"]})
        self.assertEqual(_pick_latest(df, "id", "updated").iloc[0].value, "known")

    def test_money_is_parsed_as_exact_decimal(self):
        self.assertEqual(_to_decimal("0.10") + _to_decimal("0.20"), _to_decimal("0.30"))
        self.assertIsNone(_to_decimal(None))

    def test_surrogate_key_is_stable(self):
        self.assertEqual(_surrogate_key("customer", "C00001"), _surrogate_key("customer", "C00001"))
        self.assertNotEqual(_surrogate_key("customer", "C00001"), _surrogate_key("branch", "C00001"))

    def test_freshness_separates_stale_source_from_stale_pipeline(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "latest_run.json"
            path.write_text(json.dumps({"finished_at": "2026-12-11T09:00:00+00:00", "success": True,
                "latest_source_updated_at": "2026-12-11T08:55:00+00:00", "latest_gold_transaction_at": "2026-12-11T08:00:00+00:00"}))
            now = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)
            self.assertEqual(freshness_report(path, now, 120)["status"], "OK")
            self.assertEqual(freshness_report(path, now, 30)["status"], "PIPELINE_STALE")
            path.write_text(json.dumps({"finished_at": "2026-12-11T09:00:00+00:00", "success": True,
                "latest_source_updated_at": "2026-12-11T06:00:00+00:00", "latest_gold_transaction_at": "2026-12-11T06:00:00+00:00"}))
            self.assertEqual(freshness_report(path, now, 120)["status"], "SOURCE_STALE")

    def test_failure_marker_is_written_and_exception_propagates(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(FileNotFoundError):
                run(root / "missing.xlsx", root)
            failure = json.loads((root / "data/gold/latest_failure.json").read_text())
            self.assertFalse(failure["success"])

    def test_schema_addition_is_tolerated_and_break_is_rejected(self):
        base = {"customers": ["customer_id", "customer_name", "customer_status"],
                "transactions": ["transaction_id", "customer_id", "branch_id", "transaction_date", "amount", "updated_at", "currency"],
                "branches": ["branch_id", "branch_status"]}
        base["transactions"].append("new_optional_field")
        self.assertEqual(inspect_schema(base)["extra_columns"]["transactions"], ["new_optional_field"])
        base["transactions"].remove("amount")
        with self.assertRaises(ValueError):
            inspect_schema(base)

    def test_end_to_end_rerun_is_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "data/raw").mkdir(parents=True)
            (root / "sql/ddl").mkdir(parents=True)
            source = root / "data/raw/study_case.xlsx"
            source.write_bytes((ROOT / "data/raw/study_case.xlsx").read_bytes())
            (root / "sql/ddl/schema.sql").write_bytes((ROOT / "sql/ddl/schema.sql").read_bytes())
            first = run(source, root)
            first_bronze_batches = len(list((root / "data/bronze").glob("*_*.parquet")))
            second = run(source, root)
            self.assertEqual(len(list((root / "data/bronze").glob("*_*.parquet"))), first_bronze_batches)
            self.assertEqual(first["gold_fact_rows"], second["gold_fact_rows"])
            self.assertEqual(first["changed_source_transactions"], 12000)
            self.assertEqual(second["changed_source_transactions"], 0)
            self.assertEqual(second["changed_customer_dimensions"], 0)
            self.assertEqual(second["changed_branch_dimensions"], 0)
            self.assertGreater(second["lookback_transactions"], 0)
            self.assertLess(second["gold_rows_upserted"], second["gold_fact_rows"])
            con = duckdb.connect(str(root / "data/warehouse.duckdb"), read_only=True)
            try:
                rows, distinct_ids = con.execute("SELECT count(*), count(distinct transaction_id_bk) FROM fact_transactions").fetchone()
                self.assertEqual(rows, distinct_ids)
                self.assertEqual(rows, second["gold_fact_rows"])
                self.assertEqual(con.execute("SELECT typeof(amount) FROM fact_transactions LIMIT 1").fetchone()[0], "DECIMAL(18,2)")
                late_id, old_amount, old_update = con.execute("""
                    SELECT transaction_id_bk, amount, updated_at FROM fact_transactions
                    WHERE updated_at < (SELECT max(updated_at) - INTERVAL 10 DAY FROM fact_transactions)
                    ORDER BY updated_at LIMIT 1
                """).fetchone()
            finally:
                con.close()
            # Change an old record without advancing updated_at: full-key reconciliation catches it
            # even though it is outside the configured 7-day overlap.
            from openpyxl import load_workbook
            book = load_workbook(source)
            sheet = book["transactions"]
            for row in range(2, sheet.max_row + 1):
                if sheet.cell(row, 1).value == late_id:
                    sheet.cell(row, 5).value = int(old_amount) + 123
                    break
            book.save(source)
            third = run(source, root)
            self.assertEqual(third["changed_source_transactions"], 1)
            con = duckdb.connect(str(root / "data/warehouse.duckdb"), read_only=True)
            try:
                self.assertEqual(con.execute("SELECT amount FROM fact_transactions WHERE transaction_id_bk=?", [late_id]).fetchone()[0], old_amount + 123)
                self.assertEqual(con.execute("SELECT count(*),count(distinct run_id) FROM pipeline_runs").fetchone(), (3, 3))
                reconciliation = con.execute("SELECT reconciliation FROM pipeline_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0]
                self.assertIn('"passed": true', reconciliation)
            finally:
                con.close()
            con = duckdb.connect(str(root / "data/warehouse.duckdb"), read_only=True)
            try:
                customer_id = con.execute("SELECT d.customer_id FROM fact_transactions f JOIN dim_customers d USING(customer_sk) LIMIT 1").fetchone()[0]
            finally:
                con.close()
            book = load_workbook(source)
            customer_sheet = book["customers"]
            matching_rows = [row for row in range(2, customer_sheet.max_row + 1) if customer_sheet.cell(row, 1).value == customer_id]
            customer_sheet.cell(matching_rows[-1], 3).value = "REVIEW_DIMENSION_UPDATE"
            book.save(source)
            fourth = run(source, root)
            self.assertEqual(fourth["changed_source_transactions"], 0)
            self.assertEqual(fourth["changed_customer_dimensions"], 1)
            con = duckdb.connect(str(root / "data/warehouse.duckdb"), read_only=True)
            try:
                city = con.execute("SELECT city FROM dim_customers WHERE customer_id=?", [customer_id]).fetchone()[0]
                self.assertEqual(city, "REVIEW_DIMENSION_UPDATE")
                self.assertEqual(con.execute("SELECT count(*) FROM fact_transactions").fetchone()[0], fourth["gold_fact_rows"])
                self.assertEqual(con.execute("SELECT count(*),count(distinct run_id) FROM pipeline_runs").fetchone(), (4, 4))
            finally:
                con.close()


if __name__ == "__main__":
    unittest.main()
