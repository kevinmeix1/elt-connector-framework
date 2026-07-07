from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from elt_framework.cli import demo
from elt_framework.connectors import CsvIncrementalConnector, FakeApiConnector, SyncRequest
from elt_framework.core import SyncRunner, validate_rows
from elt_framework.destinations import CsvLakeDestination, read_csv
from elt_framework.metadata import MetadataStore


def write_orders(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=sorted({field for row in rows for field in row}))
        writer.writeheader()
        writer.writerows(rows)


def contract_path(name: str = "orders") -> Path:
    return Path(__file__).resolve().parents[1] / "contracts" / f"{name}.json"


class EltFrameworkTest(unittest.TestCase):
    def test_incremental_sync_advances_checkpoint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "orders.csv"
            write_orders(
                source,
                [
                    {"order_id": "o1", "customer_id": "c1", "amount": "10.0", "updated_at": "2026-05-01T00:00:00Z"},
                    {"order_id": "o2", "customer_id": "c2", "amount": "20.0", "updated_at": "2026-05-01T01:00:00Z"},
                ],
            )
            runner = SyncRunner(
                CsvIncrementalConnector("orders", source, primary_key=["order_id"]),
                CsvLakeDestination(root / "lake"),
                contract_path(),
                root / "state.json",
            )
            first = runner.sync()
            second = runner.sync()
            self.assertEqual(first["records"], 2)
            self.assertEqual(second["records"], 0)
            self.assertEqual(first["checkpoint"], "2026-05-01T01:00:00Z")

    def test_schema_drift_reports_allowed_and_unexpected_fields(self) -> None:
        contract = {
            "required_fields": {"order_id": "str", "amount": "float"},
            "allowed_schema_drift": ["coupon_code"],
            "quality": {},
        }
        allowed = validate_rows([{"order_id": "o1", "amount": "10", "coupon_code": "SAVE10"}], contract)
        unexpected = validate_rows([{"order_id": "o1", "amount": "10", "legacy_field": "x"}], contract)
        self.assertTrue(allowed["passed"])
        self.assertEqual(allowed["allowed_added_fields"], ["coupon_code"])
        self.assertFalse(unexpected["passed"])
        self.assertEqual(unexpected["unexpected_fields"], ["legacy_field"])

    def test_pagination_reads_all_pages(self) -> None:
        connector = FakeApiConnector(
            "orders",
            [
                {"order_id": "o1", "customer_id": "c1", "amount": "1", "updated_at": "2026-05-01T00:00:00Z"},
                {"order_id": "o2", "customer_id": "c1", "amount": "2", "updated_at": "2026-05-01T01:00:00Z"},
                {"order_id": "o3", "customer_id": "c1", "amount": "3", "updated_at": "2026-05-01T02:00:00Z"},
            ],
            primary_key=["order_id"],
        )
        rows = connector.read(page_size=1)
        self.assertEqual([row["order_id"] for row in rows], ["o1", "o2", "o3"])
        self.assertEqual(connector.client.page_calls, {0: 1, 1: 1, 2: 1})

    def test_retry_and_rate_limit_are_recorded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            connector = FakeApiConnector(
                "orders",
                [
                    {"order_id": "o1", "customer_id": "c1", "amount": "1", "updated_at": "2026-05-01T00:00:00Z"},
                    {"order_id": "o2", "customer_id": "c1", "amount": "2", "updated_at": "2026-05-01T01:00:00Z"},
                    {"order_id": "o3", "customer_id": "c1", "amount": "3", "updated_at": "2026-05-01T02:00:00Z"},
                ],
                primary_key=["order_id"],
                rate_limit_pages=[0],
                fail_once_pages=[1],
            )
            runner = SyncRunner(
                connector,
                CsvLakeDestination(root / "lake"),
                contract_path(),
                root / "state.json",
                metadata_path=root / "metadata.db",
                page_size=2,
            )
            result = runner.sync()
            self.assertEqual(result["status"], "success")
            self.assertGreaterEqual(result["retry_count"], 1)

    def test_bad_records_are_quarantined(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            connector = FakeApiConnector(
                "orders",
                [
                    {"order_id": "o1", "customer_id": "c1", "amount": "1", "updated_at": "2026-05-01T00:00:00Z"},
                    {"order_id": "bad", "customer_id": "", "amount": "-9", "updated_at": "2026-05-01T01:00:00Z"},
                ],
                primary_key=["order_id"],
            )
            runner = SyncRunner(
                connector,
                CsvLakeDestination(root / "lake"),
                contract_path(),
                root / "state.json",
                metadata_path=root / "metadata.db",
            )
            result = runner.sync()
            self.assertEqual(result["records_loaded"], 1)
            self.assertEqual(result["records_quarantined"], 1)
            self.assertTrue(list((root / "lake" / "quarantine" / "orders").glob("*.jsonl")))

    def test_upsert_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            destination = CsvLakeDestination(root / "lake")
            rows = [{"order_id": "o1", "customer_id": "c1", "amount": "1", "updated_at": "2026-05-01T00:00:00Z"}]
            destination.write("orders", rows, mode="upsert", primary_key=["order_id"], run_id="r1")
            destination.write("orders", rows, mode="upsert", primary_key=["order_id"], run_id="r2")
            loaded = read_csv(root / "lake" / "tables" / "orders.csv")
            self.assertEqual(len(loaded), 1)

    def test_demo_runs_two_connectors_and_dashboard(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = demo(tmp)
            self.assertEqual(len(result["full_refresh"]), 2)
            self.assertEqual(len(result["incremental"]), 2)
            self.assertTrue((Path(tmp) / "dashboard" / "index.html").exists())
            self.assertTrue((Path(tmp) / "modeled" / "mart_revenue_by_segment.csv").exists())
            store = MetadataStore(Path(tmp) / "metadata" / "elt_metadata.db")
            runs = store.fetch_all("sync_runs")
            statuses = store.fetch_all("stream_status")
            store.close()
            self.assertEqual(len(runs), 4)
            self.assertEqual({row["stream"] for row in statuses}, {"orders", "customers"})


if __name__ == "__main__":
    unittest.main()
