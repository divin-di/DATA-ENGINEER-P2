"""Integration tests run real DuckDB SQL, with isolated temporary databases."""
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

from recon.contracts import ContractError, parse
from recon.generate import event, generate, write_jsonl
from recon.pipeline import discover, load, open_database

DAY = date(2025, 1, 1)


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.con = open_database(self.root / "test.duckdb")

    def tearDown(self):
        self.con.close()
        self.tmp.cleanup()

    def send(self, name, processor=None, ledger=None, threshold=1):
        for source, rows in (("processor", processor), ("ledger", ledger)):
            if rows is not None:
                write_jsonl(self.root / name / source / "events.jsonl", rows)
        return load(self.con, discover(self.root / name), threshold)

    def status(self, txn):
        return self.con.execute("SELECT reconciliation_status FROM gold.reconciliation WHERE transaction_id=?", [txn]).fetchone()

    def test_all_exception_types_and_exact_money(self):
        p = [event("processor", t, 1, 100, "USD", status, DAY)
             for t, status in [("good", "SETTLED"), ("amount", "SETTLED"),
                               ("currency", "SETTLED"), ("missing", "SETTLED"),
                               ("unexp", "AUTHORIZED"), ("date", "SETTLED")]]
        l = [event("ledger", t, 1, amount, currency, "POSTED", day)
             for t, amount, currency, day in [("good", 100, "USD", DAY),
                 ("amount", 103, "USD", DAY), ("currency", 100, "EUR", DAY),
                 ("orphan", 100, "USD", DAY), ("unexp", 100, "USD", DAY),
                 ("date", 100, "USD", date(2025, 1, 2))]]
        stats = self.send("a", p, l)
        self.assertEqual(stats["accepted_rows"], 12)
        for key, status in {
            "good": "MATCHED", "amount": "AMOUNT_MISMATCH",
            "currency": "CURRENCY_MISMATCH", "missing": "MISSING_LEDGER",
            "orphan": "ORPHAN_LEDGER", "unexp": "UNEXPECTED_LEDGER",
            "date": "DATE_MISMATCH",
        }.items():
            self.assertEqual(self.status(key), (status,))
        self.assertEqual(self.con.execute("SELECT discrepancy_minor FROM gold.reconciliation WHERE transaction_id='amount'").fetchone(), (3,))
        # Native currency/date control totals, no FX conversion.
        self.assertEqual(self.con.execute("SELECT expected_minor, observed_minor FROM gold.daily_control_totals WHERE currency='EUR'").fetchone(), (0, 100))
        self.assertEqual(self.con.execute("SELECT observed_minor FROM gold.daily_control_totals WHERE business_date=DATE '2025-01-02'").fetchone(), (100,))

    def test_late_versions_corrections_and_reversal(self):
        p = event("processor", "a", 2, 100, "USD", "SETTLED", DAY)
        self.send("a", [p])
        self.assertEqual(self.status("a"), ("MISSING_LEDGER",))
        self.send("b", [event("processor", "a", 1, 100, "USD", "AUTHORIZED", DAY)],
                  [event("ledger", "a", 1, 100, "USD", "POSTED", DAY)])
        self.assertEqual(self.status("a"), ("MATCHED",))
        self.send("c", [event("processor", "a", 3, 100, "USD", "REVERSED", DAY)])
        self.assertEqual(self.status("a"), ("UNEXPECTED_LEDGER",))
        self.send("d", ledger=[event("ledger", "a", 2, 100, "USD", "VOIDED", DAY)])
        self.assertIsNone(self.status("a"))
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM silver.events").fetchone(), (5,))

    def test_file_replay_and_semantic_event_duplicates(self):
        p = event("processor", "a", 1, 100, "USD", "SETTLED", DAY)
        result = self.send("a", [p, p])
        self.assertEqual((result["accepted_rows"], result["duplicate_rows"]), (1, 1))
        before = self.con.execute("SELECT * FROM gold.reconciliation").fetchall()
        result = self.send("b", [p, p])
        self.assertEqual(result["files_skipped"], 1)
        result = self.send("c", [{**p, "event_timestamp": "2025-01-01T07:00:00-05:00"}])
        self.assertEqual(result["duplicate_rows"], 1)
        self.assertEqual(result["impacted_transactions"], 0)
        self.assertEqual(before, self.con.execute("SELECT * FROM gold.reconciliation").fetchall())

    def test_contract_failures_and_conflicts(self):
        p = event("processor", "a", 1, 100, "USD", "SETTLED", DAY)
        result = self.send("a", [p, {**p, "amount_minor": 200},
                                  {**p, "event_id": "new-id"}, "{bad",
                                  {**p, "amount_minor": True},
                                  {**p, "event_timestamp": "2025-01-01T12:00:00"}])
        self.assertEqual(result["accepted_rows"], 1)
        self.assertEqual(result["rejected_rows"], 5)
        reasons = {r[0] for r in self.con.execute("SELECT reason FROM ops.quarantine").fetchall()}
        self.assertEqual(reasons, {"EVENT_ID_CONFLICT", "VERSION_CONFLICT", "INVALID_JSON",
                                   "INVALID_AMOUNT", "INVALID_DATE_OR_TIMESTAMP"})
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM bronze.raw_rows").fetchone(), (6,))

    def test_reject_threshold_rolls_back_and_retry_succeeds(self):
        p = event("processor", "a", 1, 100, "USD", "SETTLED", DAY)
        with self.assertRaisesRegex(RuntimeError, "Reject rate"):
            self.send("a", [p, "bad"], threshold=0)
        for table in ("bronze.files", "bronze.raw_rows", "silver.events", "gold.reconciliation", "ops.quarantine"):
            self.assertEqual(self.con.execute(f"SELECT COUNT(*) FROM {table}").fetchone(), (0,))
        self.assertEqual(self.con.execute("SELECT status FROM ops.runs").fetchone(), ("FAILED",))
        self.assertEqual(self.send("a", [p, "bad"])["accepted_rows"], 1)

    def test_partial_file_failure_is_atomic(self):
        p = event("processor", "a", 1, 100, "USD", "SETTLED", DAY)
        path = self.root / "valid.jsonl"
        write_jsonl(path, [p])
        with self.assertRaises(FileNotFoundError):
            load(self.con, [("processor", path), ("ledger", self.root / "missing.jsonl")])
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM silver.events").fetchone(), (0,))
        self.assertEqual(self.con.execute("SELECT status FROM ops.runs").fetchone(), ("FAILED",))

    def test_incremental_materialization_leaves_untouched_rows_alone(self):
        p = [event("processor", t, 1, 100, "USD", "SETTLED", DAY) for t in ("a", "b")]
        result = self.send("first", p)
        self.send("second", ledger=[event("ledger", "a", 1, 100, "USD", "POSTED", DAY)])
        self.assertEqual(self.con.execute("SELECT updated_run_id FROM gold.reconciliation WHERE transaction_id='b'").fetchone(), (result["run_id"],))

    def test_deterministic_generated_demo(self):
        generate(self.root / "demo", 100)
        load(self.con, discover(self.root / "demo/initial"))
        initial = self.con.execute("SELECT COUNT(*) FROM gold.exceptions").fetchone()[0]
        self.assertEqual(initial, 16)
        load(self.con, discover(self.root / "demo/corrections"))
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM gold.exceptions").fetchone(), (6,))
        self.assertEqual(load(self.con, discover(self.root / "demo/corrections"))["files_skipped"], 2)


class ContractTests(unittest.TestCase):
    def test_duplicate_fields_are_rejected(self):
        with self.assertRaisesRegex(ContractError, "DUPLICATE_JSON_KEY"):
            parse('{"event_id":"a","event_id":"b"}', "processor")

    def test_unknown_schema(self):
        row = event("processor", "a", 1, 100, "USD", "SETTLED", DAY)
        with self.assertRaisesRegex(ContractError, "SCHEMA_MISMATCH"):
            parse(json.dumps({**row, "extra": True}), "processor")


if __name__ == "__main__":
    unittest.main()
