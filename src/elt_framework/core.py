from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, TypeVar

from .connectors import RateLimitError
from .metadata import MetadataStore, utc_iso
from .state import load_state, save_state

T = TypeVar("T")


def load_contract(path: str | Path) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def infer_schema(rows: list[dict]) -> dict[str, str]:
    schema: dict[str, str] = {}
    for row in rows:
        for field, value in row.items():
            if field in schema and schema[field] != "str":
                continue
            schema[field] = infer_type(value)
    return dict(sorted(schema.items()))


def infer_type(value: object) -> str:
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if value is None:
        return "str"
    text = str(value)
    if text == "":
        return "str"
    try:
        int(text)
        return "int"
    except ValueError:
        pass
    try:
        float(text)
        return "float"
    except ValueError:
        return "str"


def coerce_type(value: object, expected_type: str) -> bool:
    if value is None or value == "":
        return False
    if expected_type == "str":
        return True
    if expected_type == "float":
        try:
            float(value)
            return True
        except Exception:
            return False
    if expected_type == "int":
        try:
            int(value)
            return True
        except Exception:
            return False
    if expected_type == "bool":
        return isinstance(value, bool) or str(value).lower() in {"true", "false"}
    return True


def validate_rows(rows: list[dict], contract: dict) -> dict:
    required = contract["required_fields"]
    allowed_drift = set(contract.get("allowed_schema_drift", []))
    errors = []
    observed_fields = set().union(*(row.keys() for row in rows)) if rows else set(required)
    missing = sorted(set(required) - observed_fields)
    added = sorted(observed_fields - set(required))
    unexpected = sorted(set(added) - allowed_drift)
    bad_rows = []
    for idx, row in enumerate(rows):
        row_errors = []
        for field, expected_type in required.items():
            if row.get(field, "") == "":
                row_errors.append({"field": field, "error": "missing_required"})
            elif not coerce_type(row.get(field), expected_type):
                row_errors.append({"field": field, "error": f"invalid_{expected_type}"})
        for field in contract.get("quality", {}).get("non_negative_fields", []):
            try:
                if float(row.get(field, 0)) < 0:
                    row_errors.append({"field": field, "error": "negative_value"})
            except Exception:
                row_errors.append({"field": field, "error": "invalid_numeric"})
        for item in row_errors:
            errors.append({"row": idx, **item})
        if row_errors:
            bad_rows.append({"row_number": idx, "row": row, "errors": row_errors})
    return {
        "passed": not missing and not unexpected and not errors,
        "contract_status": "failed" if missing or unexpected else ("passed_with_quarantine" if errors else "passed"),
        "missing_fields": missing,
        "added_fields": added,
        "unexpected_fields": unexpected,
        "allowed_added_fields": sorted(set(added) & allowed_drift),
        "errors": errors,
        "bad_rows": bad_rows,
        "inferred_schema": infer_schema(rows),
    }


def with_retries(operation: Callable[[], T], attempts: int = 3, delay_seconds: float = 0.01) -> tuple[T, int]:
    last_error: Exception | None = None
    retries = 0
    for attempt in range(1, attempts + 1):
        try:
            return operation(), retries
        except RateLimitError as exc:
            last_error = exc
            retries += 1
            time.sleep(exc.retry_after_seconds)
        except Exception as exc:
            last_error = exc
            retries += 1
            if attempt == attempts:
                break
            time.sleep(delay_seconds * attempt)
    assert last_error is not None
    raise last_error


def max_cursor(rows: list[dict], cursor_field: str, previous: str | None = None) -> str | None:
    values = [str(row[cursor_field]) for row in rows if row.get(cursor_field)]
    if previous:
        values.append(previous)
    return max(values) if values else previous


class SyncRunner:
    def __init__(
        self,
        connector,
        destination,
        contract_path: str | Path,
        state_path: str | Path,
        *,
        metadata_path: str | Path | None = None,
        sync_mode: str = "incremental",
        destination_mode: str = "upsert",
        page_size: int = 100,
    ):
        self.connector = connector
        self.destination = destination
        self.contract = load_contract(contract_path)
        self.state_path = Path(state_path)
        self.metadata_path = Path(metadata_path) if metadata_path else self.state_path.parent / "metadata.db"
        self.sync_mode = sync_mode
        self.destination_mode = destination_mode
        self.page_size = page_size

    def sync(self) -> dict:
        started_at = utc_iso()
        run_id = f"{self.connector.stream}-{int(datetime.now(timezone.utc).timestamp() * 1000000)}"
        state = load_state(self.state_path)
        stream_state = state.get(self.connector.stream, {})
        cursor = None if self.sync_mode == "full_refresh" else stream_state.get("cursor")
        previous_schema = stream_state.get("schema", {})
        previous_schema_version = int(stream_state.get("schema_version", 0))
        retry_count = 0
        rows: list[dict] = []
        validation = {"contract_status": "not_run", "bad_rows": []}
        store = MetadataStore(self.metadata_path)
        try:
            rows, retry_count = with_retries(
                lambda: self.connector.read(cursor, sync_mode=self.sync_mode, page_size=self.page_size)
            )
            validation = validate_rows(rows, self.contract)
            good_rows = [
                row
                for idx, row in enumerate(rows)
                if idx not in {item["row_number"] for item in validation["bad_rows"]}
            ]
            if validation["missing_fields"] or validation["unexpected_fields"]:
                quarantine_path = self.destination.quarantine(
                    self.connector.stream,
                    rows,
                    run_id=run_id,
                    reason="contract_schema_failure",
                )
                result = {
                    "status": "failed_contract",
                    "run_id": run_id,
                    "stream": self.connector.stream,
                    "records": 0,
                    "records_extracted": len(rows),
                    "records_loaded": 0,
                    "records_quarantined": len(rows),
                    "quarantine": str(quarantine_path),
                    "validation": validation,
                    "retry_count": retry_count,
                }
                self._record_run(store, result, started_at, stream_state.get("cursor"), previous_schema_version, "failed")
                return result

            if validation["bad_rows"]:
                self.destination.quarantine(
                    self.connector.stream,
                    [item["row"] | {"_errors": item["errors"]} for item in validation["bad_rows"]],
                    run_id=run_id,
                    reason="bad_records",
                )

            inferred_schema = validation["inferred_schema"] or previous_schema
            schema_changed = bool(validation["inferred_schema"]) and inferred_schema != previous_schema
            schema_version = previous_schema_version + 1 if schema_changed else max(previous_schema_version, 1)
            output = self.destination.write(
                self.connector.stream,
                good_rows,
                mode="full_refresh" if self.sync_mode == "full_refresh" else self.destination_mode,
                primary_key=self.contract.get("primary_key"),
                schema_version=schema_version,
                run_id=run_id,
            )
            cursor_field = self.contract["cursor_field"]
            previous_cursor = None if self.sync_mode == "full_refresh" else stream_state.get("cursor")
            checkpoint = max_cursor(good_rows, cursor_field, previous_cursor)
            if self.sync_mode == "full_refresh" or good_rows:
                state[self.connector.stream] = {
                    "cursor": checkpoint,
                    "schema": inferred_schema or previous_schema,
                    "schema_version": schema_version,
                    "updated_at": utc_iso(),
                }
                save_state(self.state_path, state)

            result = {
                "status": "success",
                "run_id": run_id,
                "stream": self.connector.stream,
                "records": len(good_rows),
                "records_extracted": len(rows),
                "records_loaded": len(good_rows),
                "records_quarantined": len(validation["bad_rows"]),
                "output": str(output),
                "validation": validation,
                "retry_count": retry_count,
                "checkpoint": checkpoint,
                "schema_version": schema_version,
                "schema_changed": schema_changed,
                "source_freshness": checkpoint,
            }
            store.record_schema_change(
                self.connector.stream,
                run_id,
                schema_version,
                validation["added_fields"],
                validation["missing_fields"],
            )
            self._record_run(store, result, started_at, checkpoint, schema_version, validation["contract_status"])
            return result
        except Exception as exc:
            result = {
                "status": "failed",
                "run_id": run_id,
                "stream": self.connector.stream,
                "records": 0,
                "records_extracted": len(rows),
                "records_loaded": 0,
                "records_quarantined": 0,
                "failure_reason": str(exc),
                "validation": validation,
                "retry_count": retry_count,
            }
            self._record_run(store, result, started_at, stream_state.get("cursor"), previous_schema_version or 1, "failed")
            return result
        finally:
            store.close()

    def _record_run(
        self,
        store: MetadataStore,
        result: dict,
        started_at: str,
        checkpoint: str | None,
        schema_version: int,
        contract_status: str,
    ) -> None:
        store.record_run(
            {
                "run_id": result["run_id"],
                "stream": self.connector.stream,
                "connector": self.connector.__class__.__name__,
                "status": result["status"],
                "started_at": started_at,
                "ended_at": utc_iso(),
                "records_extracted": result.get("records_extracted", 0),
                "records_loaded": result.get("records_loaded", 0),
                "records_quarantined": result.get("records_quarantined", 0),
                "failure_reason": result.get("failure_reason"),
                "retry_count": result.get("retry_count", 0),
                "checkpoint_value": result.get("checkpoint", checkpoint),
                "schema_version": result.get("schema_version", schema_version or 1),
                "source_freshness": result.get("source_freshness", checkpoint),
                "contract_status": contract_status,
            }
        )
