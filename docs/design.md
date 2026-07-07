# Connector Framework Design

The framework separates five concerns:

- connector reads records from a source
- contract validates required schema, cursor semantics, and quality rules
- destination writes raw and table data
- state stores the last committed cursor and schema version
- metadata records operational run history

This mirrors production connector systems where a failed load must not advance
checkpoint state.

## Lifecycle

```mermaid
sequenceDiagram
    participant Scheduler
    participant Connector
    participant Runner
    participant Destination
    participant Metadata

    Scheduler->>Runner: start sync(stream, mode)
    Runner->>Metadata: create run
    Runner->>Connector: read_page(cursor, page_token)
    Connector-->>Runner: records + next_page_token
    Runner->>Runner: infer schema and validate contract
    Runner->>Destination: write raw JSONL
    Runner->>Destination: append/upsert table rows
    Runner->>Runner: compute new checkpoint
    Runner->>Metadata: record counts, status, schema version
    Runner-->>Scheduler: sync result
```

## Adding A Connector

1. Subclass `BaseConnector`.
2. Set `stream`, `cursor_field`, and `primary_key`.
3. Implement `read_page(request, page_token)`.
4. Return `ConnectorPage(records=[...], next_page_token=...)`.
5. Add a contract file under `contracts/`.
6. Add connector contract tests for pagination, incremental cursor behavior,
   retry handling, and schema drift.

## Sync Modes

- `full_refresh`: replace the destination table.
- `incremental`: read records newer than the checkpoint.
- `append`: append rows without de-duplication.
- `upsert`: merge rows by primary key.

`upsert` is the default production-friendly mode for APIs that may redeliver
or update records. `append` is useful for immutable event streams.

## Contract Outcomes

- Missing required field: block the stream and keep checkpoint unchanged.
- Unexpected schema field: block unless the field is listed in
  `allowed_schema_drift`.
- Bad record value: quarantine that row and load the valid rows.
- Allowed new field: record a schema change and bump schema version.

## Failure Recovery

- Retryable source error: retry inside the sync runner.
- Rate limit: sleep for the retry interval and continue.
- Destination failure: rerun from prior checkpoint.
- Bad record: inspect quarantine, patch source or contract, replay from raw.
- Schema-breaking drift: update the contract or source before rerun.

## Metadata Tables

`sync_runs` answers "what happened in this run?"

`stream_status` answers "what is the current state of this stream?"

`schema_changes` answers "what schema changed and when?"

These are the first tables an operator needs when debugging connector health.
