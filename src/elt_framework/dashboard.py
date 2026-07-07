from __future__ import annotations

import html
import json
from pathlib import Path


def esc(value: object) -> str:
    return html.escape("" if value is None else str(value))


def status_badge(value: str) -> str:
    status = value or "unknown"
    return f'<span class="badge {esc(status)}">{esc(status)}</span>'


def render_dashboard(
    output_path: str | Path,
    *,
    connectors: list[dict],
    runs: list[dict],
    stream_status: list[dict],
    schema_changes: list[dict],
    modeled_tables: dict,
) -> Path:
    connector_rows = "\n".join(
        "<tr>"
        f"<td>{esc(row['stream'])}</td>"
        f"<td>{esc(row['connector'])}</td>"
        f"<td>{esc(row['sync_modes'])}</td>"
        f"<td><code>{esc(row['command'])}</code></td>"
        "</tr>"
        for row in connectors
    )
    run_rows = "\n".join(
        "<tr>"
        f"<td>{esc(row.get('run_id'))}</td>"
        f"<td>{esc(row.get('connector'))}</td>"
        f"<td>{status_badge(row.get('status', 'unknown'))}</td>"
        f"<td>{esc(row.get('records_extracted'))}</td>"
        f"<td>{esc(row.get('records_loaded'))}</td>"
        f"<td>{esc(row.get('records_quarantined'))}</td>"
        f"<td>{esc(row.get('retry_count'))}</td>"
        f"<td>{esc(row.get('checkpoint_value'))}</td>"
        "</tr>"
        for row in runs
    )
    status_rows = "\n".join(
        "<tr>"
        f"<td>{esc(row.get('stream'))}</td>"
        f"<td>{status_badge(row.get('status', 'unknown'))}</td>"
        f"<td>{esc(row.get('records_loaded'))}</td>"
        f"<td>{esc(row.get('failed_records'))}</td>"
        f"<td>{esc(row.get('schema_version'))}</td>"
        f"<td>{esc(row.get('checkpoint_value'))}</td>"
        "</tr>"
        for row in stream_status
    )
    schema_rows = "\n".join(
        "<tr>"
        f"<td>{esc(row.get('stream'))}</td>"
        f"<td>{esc(row.get('schema_version'))}</td>"
        f"<td><code>{esc(row.get('added_fields_json'))}</code></td>"
        f"<td><code>{esc(row.get('missing_fields_json'))}</code></td>"
        "</tr>"
        for row in schema_changes
    )
    modeled_rows = "\n".join(
        f"<tr><td>{esc(name)}</td><td><code>{esc(path)}</code></td></tr>"
        for name, path in modeled_tables.items()
    )
    total_loaded = sum(int(row.get("records_loaded", 0)) for row in runs)
    failed_records = sum(int(row.get("records_quarantined", 0)) for row in runs)
    body = f"""
    <html>
    <head>
      <title>Mini ELT Connector Control Plane</title>
      <style>
        body {{ font-family: Inter, Arial, sans-serif; margin: 0; background: #f7f8fb; color: #1f2933; }}
        header {{ background: #16324f; color: white; padding: 28px 40px; }}
        main {{ padding: 28px 40px 48px; }}
        h1, h2 {{ margin: 0 0 12px; }}
        h2 {{ margin-top: 28px; }}
        .grid {{ display: grid; gap: 16px; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); }}
        .metric {{ background: white; border: 1px solid #d9e2ec; border-radius: 8px; padding: 16px; }}
        .metric strong {{ display: block; font-size: 30px; line-height: 1.1; }}
        table {{ width: 100%; border-collapse: collapse; background: white; border: 1px solid #d9e2ec; }}
        th, td {{ border-bottom: 1px solid #e6eef6; padding: 10px 12px; text-align: left; vertical-align: top; }}
        th {{ background: #edf2f7; color: #243b53; }}
        code {{ white-space: pre-wrap; font-size: 12px; }}
        .badge {{ display: inline-block; min-width: 74px; text-align: center; border-radius: 999px; padding: 3px 9px; font-size: 12px; font-weight: 700; }}
        .success {{ background: #dcfce7; color: #166534; }}
        .failed {{ background: #ffe3e3; color: #9b1c1c; }}
        .failed_contract {{ background: #ffedd5; color: #9a3412; }}
      </style>
    </head>
    <body>
      <header>
        <h1>Mini ELT Connector Control Plane</h1>
        <p>Reusable connectors, incremental checkpoints, schema drift, quarantine, and raw-to-modeled ELT.</p>
      </header>
      <main>
        <section class="grid">
          <div class="metric"><span>Connectors</span><strong>{len(connectors)}</strong></div>
          <div class="metric"><span>Sync runs</span><strong>{len(runs)}</strong></div>
          <div class="metric"><span>Records loaded</span><strong>{total_loaded}</strong></div>
          <div class="metric"><span>Failed records</span><strong>{failed_records}</strong></div>
          <div class="metric"><span>Schema changes</span><strong>{len(schema_changes)}</strong></div>
        </section>

        <h2>Connector List</h2>
        <table><tr><th>Stream</th><th>Connector</th><th>Sync Modes</th><th>Manual Trigger</th></tr>{connector_rows}</table>

        <h2>Sync Status</h2>
        <table><tr><th>Stream</th><th>Status</th><th>Records Loaded</th><th>Failed Records</th><th>Schema Version</th><th>Checkpoint</th></tr>{status_rows}</table>

        <h2>Run History</h2>
        <table><tr><th>Run ID</th><th>Connector</th><th>Status</th><th>Extracted</th><th>Loaded</th><th>Failed</th><th>Retries</th><th>Checkpoint</th></tr>{run_rows}</table>

        <h2>Schema Changes</h2>
        <table><tr><th>Stream</th><th>Version</th><th>Added Fields</th><th>Missing Fields</th></tr>{schema_rows}</table>

        <h2>Modeled Tables</h2>
        <table><tr><th>Table</th><th>Path</th></tr>{modeled_rows}</table>

        <h2>Manual Trigger</h2>
        <p><code>make sync</code></p>
      </main>
    </body>
    </html>
    """
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(body, encoding="utf-8")
    return output_path
