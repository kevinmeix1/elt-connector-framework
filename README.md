# Mini Airbyte-Style ELT Connector Platform

A production-style connector framework for reusable source connectors,
incremental syncs, checkpointing, schema inference, schema drift handling,
bad-record quarantine, raw landing, modeled ELT tables, and connector tests.

The demo is local-first. JSONL files stand in for S3/MinIO raw objects, SQLite
stands in for Postgres metadata tables, and CSV modeled outputs stand in for a
DuckDB/Postgres analytical layer. The architecture maps cleanly to Airbyte,
Fivetran, dbt, S3/MinIO, Postgres, and DuckDB.

## Quick Start

```bash
make demo
make sync
make test
```

Open `.local/dashboard/index.html` after `make demo`.

## Screenshot

![Mini ELT connector control plane](docs/screenshots/dashboard.png)

## Architecture

```mermaid
flowchart LR
    A["Fake API connectors"] --> B["Base connector interface"]
    C["CSV connector"] --> B
    B --> D["Sync runner"]
    D --> E["Contract validation"]
    D --> F["Schema inference and drift detection"]
    D --> G["Checkpoint state"]
    D --> H["Raw landing zone"]
    E -->|bad rows| I["Quarantine"]
    H --> J["Lake tables"]
    J --> K["Modeled ELT tables"]
    D --> L["SQLite metadata tables"]
    L --> M["Dashboard"]
    F --> M
    K --> M
```

## What The Demo Runs

`make demo` and `make sync` run two connectors:

- `orders`: paginated fake API connector with retry, rate-limit handling,
  allowed schema drift, an invalid record quarantined, and an incremental
  upsert that updates an existing order.
- `customers`: paginated fake API connector with allowed schema drift and an
  incremental customer insert.

The workflow performs:

- full-refresh sync for both streams
- incremental sync for both streams
- raw JSONL landing
- upserted lake tables
- schema version files
- bad-record quarantine
- checkpoint persistence
- modeled analytical outputs
- dashboard rendering

## Generated Artifacts

- `.local/lake/raw/<stream>/<run_id>.jsonl`
- `.local/lake/tables/orders.csv`
- `.local/lake/tables/customers.csv`
- `.local/lake/schemas/<stream>_vN.json`
- `.local/lake/quarantine/<stream>/*.jsonl`
- `.local/modeled/fct_orders.csv`
- `.local/modeled/dim_customers.csv`
- `.local/modeled/mart_revenue_by_segment.csv`
- `.local/state/state.json`
- `.local/metadata/elt_metadata.db`
- `.local/dashboard/index.html`

## Connector Design

New connectors implement `BaseConnector`:

- `stream`: stream/table name.
- `cursor_field`: field used for incremental sync.
- `primary_key`: fields used for upsert idempotency.
- `read_page(request, page_token)`: returns one `ConnectorPage`.

The framework handles pagination, retries, rate-limit backoff, validation,
destination writes, checkpoints, and metadata recording outside the connector.
That separation keeps source-specific API code small.

## Sync Semantics

Supported sync modes:

- `full_refresh`: ignore prior cursor and replace destination rows.
- `incremental`: read records where cursor is greater than the stored
  checkpoint.
- `append`: append accepted rows to the destination table.
- `upsert`: merge accepted rows by primary key.

Checkpoint state advances only after records are validated and written. If a
schema-breaking contract failure occurs, the stream is quarantined and the
checkpoint does not advance.

## Schema Drift

Contracts live in `contracts/*.json`. They define required fields, cursor,
primary key, allowed drift fields, and quality rules.

Examples:

- Allowed added field: `orders.coupon_code`
- Allowed added field: `customers.marketing_opt_in`
- Blocking drift: unexpected fields not listed in `allowed_schema_drift`
- Missing required fields: stream-level contract failure
- Bad values: row-level quarantine while good rows still load

## Operational Metadata

SQLite metadata tables represent the Postgres tables a production deployment
would use:

- `sync_runs`: run ID, connector, status, extracted/loaded/quarantined counts,
  failure reason, retry count, checkpoint, schema version, source freshness, and
  contract status.
- `stream_status`: latest per-stream status and checkpoint.
- `schema_changes`: added and missing fields by run and schema version.

## Failure Recovery

- Transient API failure: retry with bounded attempts.
- Rate limit: sleep for the source-provided retry interval.
- Bad record: quarantine the row and load good rows.
- Schema-breaking drift: quarantine the batch and keep checkpoint unchanged.
- Failed destination write: rerun from the prior checkpoint.
- Duplicate delivery: use `upsert` mode and primary key merge.

## Airbyte/Fivetran Comparison

Similarities:

- source connectors are isolated from destination writes
- stream state is checkpointed independently
- raw landing is preserved
- schema changes are detected and versioned
- sync runs are observable

Differences:

- Airbyte has a large connector catalog and protocol.
- Fivetran manages hosted connectors and destination normalization.
- This project is intentionally small, local, and readable for interviews.
- Production hardening would add connector packaging, OAuth/secret handling,
  warehouse-specific destinations, scheduler integration, and cloud metadata
  storage.

## Production Migration Plan

- Replace local raw landing with S3 or MinIO.
- Replace SQLite metadata with Postgres.
- Replace CSV lake tables with DuckDB, Postgres, Snowflake, or BigQuery.
- Run transformations with dbt.
- Add orchestration with Airflow, Dagster, or Prefect.
- Add schema registry and connector conformance tests.
- Route quarantine files to incident management.

## Interview Talking Points

- Why checkpoints should advance only after a successful destination commit.
- Why bad-record quarantine and schema-breaking drift need different handling.
- How cursor-based incremental sync differs from CDC.
- Why `append` and `upsert` modes have different idempotency guarantees.
- How pagination, retries, and rate limits interact.
- What metadata is needed to debug a failed sync quickly.
