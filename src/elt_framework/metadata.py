from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True)


class MetadataStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self.create_schema()

    def create_schema(self) -> None:
        self.conn.executescript(
            """
            create table if not exists sync_runs (
              run_id text primary key,
              connector text not null,
              status text not null,
              started_at text not null,
              ended_at text not null,
              records_extracted integer not null,
              records_loaded integer not null,
              records_quarantined integer not null,
              failure_reason text,
              retry_count integer not null,
              checkpoint_value text,
              schema_version integer not null,
              source_freshness text,
              contract_status text not null
            );

            create table if not exists stream_status (
              stream text primary key,
              connector text not null,
              status text not null,
              last_run_id text not null,
              checkpoint_value text,
              schema_version integer not null,
              records_loaded integer not null,
              failed_records integer not null,
              updated_at text not null
            );

            create table if not exists schema_changes (
              change_id text primary key,
              stream text not null,
              run_id text not null,
              schema_version integer not null,
              added_fields_json text not null,
              missing_fields_json text not null,
              created_at text not null
            );
            """
        )
        self.conn.commit()

    def reset(self) -> None:
        self.conn.executescript("delete from sync_runs; delete from stream_status; delete from schema_changes;")
        self.conn.commit()

    def record_run(self, run: dict) -> None:
        self.conn.execute(
            """
            insert or replace into sync_runs (
              run_id, connector, status, started_at, ended_at, records_extracted,
              records_loaded, records_quarantined, failure_reason, retry_count,
              checkpoint_value, schema_version, source_freshness, contract_status
            )
            values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run["run_id"],
                run["connector"],
                run["status"],
                run["started_at"],
                run["ended_at"],
                run.get("records_extracted", 0),
                run.get("records_loaded", 0),
                run.get("records_quarantined", 0),
                run.get("failure_reason"),
                run.get("retry_count", 0),
                run.get("checkpoint_value"),
                run.get("schema_version", 1),
                run.get("source_freshness"),
                run.get("contract_status", "unknown"),
            ),
        )
        self.conn.execute(
            """
            insert into stream_status (
              stream, connector, status, last_run_id, checkpoint_value, schema_version,
              records_loaded, failed_records, updated_at
            )
            values (?, ?, ?, ?, ?, ?, ?, ?, ?)
            on conflict(stream) do update set
              connector=excluded.connector,
              status=excluded.status,
              last_run_id=excluded.last_run_id,
              checkpoint_value=excluded.checkpoint_value,
              schema_version=excluded.schema_version,
              records_loaded=excluded.records_loaded,
              failed_records=excluded.failed_records,
              updated_at=excluded.updated_at
            """,
            (
                run["stream"],
                run["connector"],
                run["status"],
                run["run_id"],
                run.get("checkpoint_value"),
                run.get("schema_version", 1),
                run.get("records_loaded", 0),
                run.get("records_quarantined", 0),
                run["ended_at"],
            ),
        )
        self.conn.commit()

    def record_schema_change(self, stream: str, run_id: str, schema_version: int, added: list[str], missing: list[str]) -> None:
        if not added and not missing:
            return
        change_id = f"{run_id}:{stream}:schema"
        self.conn.execute(
            """
            insert or replace into schema_changes (
              change_id, stream, run_id, schema_version, added_fields_json, missing_fields_json, created_at
            )
            values (?, ?, ?, ?, ?, ?, ?)
            """,
            (change_id, stream, run_id, schema_version, dumps(added), dumps(missing), utc_iso()),
        )
        self.conn.commit()

    def fetch_all(self, table: str) -> list[dict]:
        rows = self.conn.execute(f"select * from {table}").fetchall()
        return [dict(row) for row in rows]

    def close(self) -> None:
        self.conn.close()
