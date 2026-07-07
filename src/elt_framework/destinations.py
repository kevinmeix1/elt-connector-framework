from __future__ import annotations

import csv
import json
from pathlib import Path


def write_csv(path: str | Path, rows: list[dict]) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        if not path.exists():
            path.write_text("", encoding="utf-8")
        return path
    fieldnames = sorted({field for row in rows for field in row})
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return path


def read_csv(path: str | Path) -> list[dict]:
    path = Path(path)
    if not path.exists() or path.stat().st_size == 0:
        return []
    with path.open(encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def primary_key_value(row: dict, primary_key: list[str]) -> tuple:
    return tuple(str(row.get(field, "")) for field in primary_key)


class CsvLakeDestination:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def write(
        self,
        stream: str,
        rows: list[dict],
        *,
        mode: str = "append",
        primary_key: list[str] | None = None,
        schema_version: int | None = None,
        run_id: str | None = None,
    ) -> Path:
        table_path = self.root / "tables" / f"{stream}.csv"
        raw_path = self.root / "raw" / stream / f"{run_id or 'manual'}.jsonl"
        self.root.mkdir(parents=True, exist_ok=True)
        self.write_raw(raw_path, rows)

        existing = [] if mode == "full_refresh" else read_csv(table_path)
        if mode == "upsert" and primary_key:
            by_key = {primary_key_value(row, primary_key): row for row in existing}
            for row in rows:
                by_key[primary_key_value(row, primary_key)] = row
            output_rows = list(by_key.values())
        else:
            output_rows = existing + rows
        write_csv(table_path, output_rows)
        schema = sorted({field for row in output_rows for field in row})
        (self.root / "schemas").mkdir(parents=True, exist_ok=True)
        (self.root / "schemas" / f"{stream}_v{schema_version or 1}.json").write_text(
            json.dumps({"stream": stream, "schema_version": schema_version or 1, "fields": schema}, indent=2),
            encoding="utf-8",
        )
        return table_path

    def write_raw(self, path: str | Path, rows: list[dict]) -> Path:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, sort_keys=True) + "\n")
        return path

    def quarantine(self, stream: str, rows: list[dict], *, run_id: str, reason: str) -> Path:
        path = self.root / "quarantine" / stream / f"{run_id}_{reason}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, sort_keys=True) + "\n")
        return path


def build_modeled_tables(lake_root: str | Path, output_root: str | Path) -> dict:
    lake_root = Path(lake_root)
    output_root = Path(output_root)
    orders = read_csv(lake_root / "tables" / "orders.csv")
    customers = read_csv(lake_root / "tables" / "customers.csv")
    customer_by_id = {row["customer_id"]: row for row in customers}
    modeled_orders = []
    revenue_by_segment: dict[str, dict] = {}
    for order in orders:
        customer = customer_by_id.get(order.get("customer_id", ""), {})
        segment = customer.get("segment", "unknown")
        amount = float(order.get("amount", 0) or 0)
        modeled_orders.append(
            {
                "order_id": order.get("order_id"),
                "customer_id": order.get("customer_id"),
                "segment": segment,
                "amount": amount,
                "updated_at": order.get("updated_at"),
            }
        )
        state = revenue_by_segment.setdefault(segment, {"segment": segment, "orders": 0, "revenue": 0.0})
        state["orders"] += 1
        state["revenue"] = round(state["revenue"] + amount, 2)
    dim_customers = [
        {
            "customer_id": row.get("customer_id"),
            "email": row.get("email"),
            "segment": row.get("segment"),
            "updated_at": row.get("updated_at"),
        }
        for row in customers
    ]
    output_root.mkdir(parents=True, exist_ok=True)
    orders_path = write_csv(output_root / "fct_orders.csv", modeled_orders)
    customers_path = write_csv(output_root / "dim_customers.csv", dim_customers)
    revenue_path = write_csv(output_root / "mart_revenue_by_segment.csv", list(revenue_by_segment.values()))
    return {
        "fct_orders": str(orders_path),
        "dim_customers": str(customers_path),
        "mart_revenue_by_segment": str(revenue_path),
    }
