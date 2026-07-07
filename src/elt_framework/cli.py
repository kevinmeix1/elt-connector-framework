from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

from .connectors import CsvIncrementalConnector, FakeApiConnector
from .core import SyncRunner
from .dashboard import render_dashboard
from .destinations import CsvLakeDestination, build_modeled_tables
from .metadata import MetadataStore


def project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def write_csv_source(path: str | Path, rows: list[dict]) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = sorted({field for row in rows for field in row})
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return path


def orders_batch(include_incremental: bool = False, include_bad: bool = True) -> list[dict]:
    rows = [
        {"order_id": "o1", "customer_id": "c1", "amount": "12.50", "status": "paid", "updated_at": "2026-05-01T00:00:00Z"},
        {"order_id": "o2", "customer_id": "c2", "amount": "99.10", "status": "paid", "updated_at": "2026-05-01T01:00:00Z"},
        {"order_id": "o3", "customer_id": "c1", "amount": "45.00", "coupon_code": "SAVE10", "updated_at": "2026-05-01T02:00:00Z"},
    ]
    if include_bad:
        rows.append({"order_id": "o_bad", "customer_id": "", "amount": "-5.00", "updated_at": "2026-05-01T02:30:00Z"})
    if include_incremental:
        rows.extend(
            [
                {"order_id": "o4", "customer_id": "c3", "amount": "140.00", "status": "paid", "updated_at": "2026-05-01T03:00:00Z"},
                {"order_id": "o2", "customer_id": "c2", "amount": "101.25", "status": "adjusted", "updated_at": "2026-05-01T04:00:00Z"},
            ]
        )
    return rows


def customers_batch(include_incremental: bool = False) -> list[dict]:
    rows = [
        {"customer_id": "c1", "email": "a@example.com", "segment": "enterprise", "updated_at": "2026-05-01T00:00:00Z"},
        {"customer_id": "c2", "email": "b@example.com", "segment": "self_serve", "updated_at": "2026-05-01T00:30:00Z"},
        {"customer_id": "c3", "email": "c@example.com", "segment": "enterprise", "marketing_opt_in": "true", "updated_at": "2026-05-01T01:30:00Z"},
    ]
    if include_incremental:
        rows.append({"customer_id": "c4", "email": "d@example.com", "segment": "self_serve", "updated_at": "2026-05-01T03:30:00Z"})
    return rows


def connector_specs(include_incremental: bool = False) -> list[dict]:
    return [
        {
            "name": "orders",
            "contract": project_root() / "contracts" / "orders.json",
            "connector": FakeApiConnector(
                "orders",
                orders_batch(include_incremental=include_incremental),
                primary_key=["order_id"],
                fail_once_pages=[1],
                rate_limit_pages=[0],
                min_interval_seconds=0.0,
            ),
            "sync_modes": "full_refresh, incremental, append, upsert",
        },
        {
            "name": "customers",
            "contract": project_root() / "contracts" / "customers.json",
            "connector": FakeApiConnector(
                "customers",
                customers_batch(include_incremental=include_incremental),
                primary_key=["customer_id"],
                rate_limit_pages=[1],
            ),
            "sync_modes": "full_refresh, incremental, append, upsert",
        },
    ]


def run_connector(
    spec: dict,
    root: Path,
    *,
    sync_mode: str,
    destination_mode: str,
    page_size: int = 2,
) -> dict:
    runner = SyncRunner(
        spec["connector"],
        CsvLakeDestination(root / "lake"),
        spec["contract"],
        root / "state" / "state.json",
        metadata_path=root / "metadata" / "elt_metadata.db",
        sync_mode=sync_mode,
        destination_mode=destination_mode,
        page_size=page_size,
    )
    return runner.sync()


def collect_metadata(root: Path) -> tuple[list[dict], list[dict], list[dict]]:
    store = MetadataStore(root / "metadata" / "elt_metadata.db")
    runs = store.fetch_all("sync_runs")
    status = store.fetch_all("stream_status")
    schema_changes = store.fetch_all("schema_changes")
    store.close()
    return runs, status, schema_changes


def render(root: Path, specs: list[dict], modeled_tables: dict) -> Path:
    runs, status, schema_changes = collect_metadata(root)
    connectors = [
        {
            "stream": spec["name"],
            "connector": spec["connector"].__class__.__name__,
            "sync_modes": spec["sync_modes"],
            "command": "PYTHONPATH=src python3 -m elt_framework sync --output .local",
        }
        for spec in specs
    ]
    return render_dashboard(
        root / "dashboard" / "index.html",
        connectors=connectors,
        runs=runs,
        stream_status=status,
        schema_changes=schema_changes,
        modeled_tables=modeled_tables,
    )


def sync(output: str | Path) -> dict:
    root = Path(output)
    root.mkdir(parents=True, exist_ok=True)
    specs = connector_specs(include_incremental=False)
    full_refresh_results = [
        run_connector(spec, root, sync_mode="full_refresh", destination_mode="full_refresh")
        for spec in specs
    ]
    incremental_specs = connector_specs(include_incremental=True)
    incremental_results = [
        run_connector(spec, root, sync_mode="incremental", destination_mode="upsert")
        for spec in incremental_specs
    ]
    modeled_tables = build_modeled_tables(root / "lake", root / "modeled")
    dashboard = render(root, incremental_specs, modeled_tables)
    return {
        "full_refresh": full_refresh_results,
        "incremental": incremental_results,
        "modeled_tables": modeled_tables,
        "dashboard": str(dashboard),
        "metadata": str(root / "metadata" / "elt_metadata.db"),
    }


def demo(output: str | Path) -> dict:
    return sync(output)


def csv_demo(output: str | Path) -> dict:
    root = Path(output)
    source = write_csv_source(root / "sources" / "orders.csv", orders_batch(include_incremental=False, include_bad=False))
    runner = SyncRunner(
        CsvIncrementalConnector("orders", source, primary_key=["order_id"]),
        CsvLakeDestination(root / "lake"),
        project_root() / "contracts" / "orders.json",
        root / "state" / "csv_state.json",
        metadata_path=root / "metadata" / "csv_metadata.db",
    )
    return runner.sync()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    sync_cmd = sub.add_parser("sync")
    sync_cmd.add_argument("--output", default=".local")
    demo_cmd = sub.add_parser("demo")
    demo_cmd.add_argument("--output", default=".local")
    csv_cmd = sub.add_parser("csv-demo")
    csv_cmd.add_argument("--output", default=".local")
    args = parser.parse_args(argv)
    if args.command == "sync":
        print(json.dumps(sync(args.output), indent=2, sort_keys=True))
    if args.command == "demo":
        print(json.dumps(demo(args.output), indent=2, sort_keys=True))
    if args.command == "csv-demo":
        print(json.dumps(csv_demo(args.output), indent=2, sort_keys=True))
    return 0
