"""Persist dbt artifacts and produce a concise operational health report."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from payments_risk.config import PipelineSettings


def _load_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Required dbt artifact does not exist: {path}")
    return json.loads(path.read_text(encoding="utf-8"))  # type: ignore[no-any-return]


def capture_dbt_artifacts(settings: PipelineSettings) -> dict[str, Any]:
    """Store one pipeline summary and individual dbt result rows in DuckDB."""
    run_results = _load_json(settings.dbt_target_dir / "run_results.json")
    manifest = _load_json(settings.dbt_target_dir / "manifest.json")
    captured_at = datetime.now(UTC).replace(microsecond=0)
    results = run_results.get("results", [])
    failures = [result for result in results if result.get("status") in {"error", "fail"}]
    warnings = [result for result in results if result.get("status") == "warn"]
    summary = {
        "invocation_id": run_results.get("metadata", {}).get("invocation_id", "unknown"),
        "captured_at": captured_at.isoformat(),
        "dbt_version": run_results.get("metadata", {}).get("dbt_version", "unknown"),
        "model_count": sum(
            1
            for node in manifest.get("nodes", {}).values()
            if node.get("resource_type") == "model" and node.get("config", {}).get("enabled", True)
        ),
        "test_count": sum(
            1
            for node in manifest.get("nodes", {}).values()
            if node.get("resource_type") == "test" and node.get("config", {}).get("enabled", True)
        ),
        "result_count": len(results),
        "failure_count": len(failures),
        "warning_count": len(warnings),
        "status": "healthy" if not failures else "unhealthy",
    }

    settings.reports_dir.mkdir(parents=True, exist_ok=True)
    (settings.reports_dir / "latest_health.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )

    with duckdb.connect(str(settings.warehouse_path)) as connection:
        connection.execute("CREATE SCHEMA IF NOT EXISTS ops")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
                invocation_id VARCHAR,
                captured_at TIMESTAMPTZ,
                dbt_version VARCHAR,
                model_count INTEGER,
                test_count INTEGER,
                result_count INTEGER,
                failure_count INTEGER,
                warning_count INTEGER,
                status VARCHAR
            )
            """
        )
        connection.execute(
            "INSERT INTO ops.pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            list(summary.values()),
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.dbt_results (
                invocation_id VARCHAR,
                unique_id VARCHAR,
                resource_type VARCHAR,
                status VARCHAR,
                execution_seconds DOUBLE,
                message VARCHAR,
                captured_at TIMESTAMPTZ
            )
            """
        )
        for result in results:
            unique_id = result.get("unique_id", "unknown")
            connection.execute(
                "INSERT INTO ops.dbt_results VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    summary["invocation_id"],
                    unique_id,
                    unique_id.split(".", 1)[0],
                    result.get("status", "unknown"),
                    result.get("execution_time", 0.0),
                    result.get("message", ""),
                    captured_at,
                ],
            )
    return summary


def health_report(settings: PipelineSettings) -> dict[str, Any]:
    """Return the latest persisted pipeline and data-health indicators."""
    if not settings.warehouse_path.exists():
        return {"status": "not_built", "warehouse": str(settings.warehouse_path)}
    with duckdb.connect(str(settings.warehouse_path), read_only=True) as connection:
        schemas = {
            row[0]
            for row in connection.execute(
                "SELECT schema_name FROM information_schema.schemata"
            ).fetchall()
        }
        if "ops" not in schemas:
            return {"status": "not_built", "warehouse": str(settings.warehouse_path)}
        latest_run = connection.execute(
            """
            SELECT invocation_id, captured_at, model_count, test_count, failure_count,
                   warning_count, status
            FROM ops.pipeline_runs ORDER BY captured_at DESC LIMIT 1
            """
        ).fetchone()
        ingestion = connection.execute(
            """
            SELECT mode, bronze_rows, partition_count, ingested_at
            FROM ops.ingestion_runs ORDER BY ingested_at DESC LIMIT 1
            """
        ).fetchone()
        transaction_count = 0
        gold_tables = {
            row[0]
            for row in connection.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'gold'"
            ).fetchall()
        }
        if "fct_transactions" in gold_tables:
            count_result = connection.execute(
                "SELECT count(*) FROM gold.fct_transactions"
            ).fetchone()
            transaction_count = int(count_result[0]) if count_result else 0

    return {
        "status": latest_run[6] if latest_run else "unknown",
        "invocation_id": latest_run[0] if latest_run else None,
        "captured_at": str(latest_run[1]) if latest_run else None,
        "models": latest_run[2] if latest_run else 0,
        "tests": latest_run[3] if latest_run else 0,
        "failures": latest_run[4] if latest_run else 0,
        "warnings": latest_run[5] if latest_run else 0,
        "mode": ingestion[0] if ingestion else None,
        "bronze_rows": ingestion[1] if ingestion else 0,
        "partitions": ingestion[2] if ingestion else 0,
        "ingested_at": str(ingestion[3]) if ingestion else None,
        "gold_transactions": transaction_count,
    }
