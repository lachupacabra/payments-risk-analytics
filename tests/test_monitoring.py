import json
from pathlib import Path

import duckdb

from payments_risk.config import PipelineSettings
from payments_risk.monitoring import capture_dbt_artifacts, health_report


def test_capture_artifacts_and_health_report(tmp_path: Path) -> None:
    settings = PipelineSettings(
        data_dir=tmp_path / "data",
        warehouse_path=tmp_path / "data" / "warehouse" / "risk.duckdb",
        dbt_project_dir=tmp_path / "dbt",
    )
    settings.ensure_directories()
    settings.dbt_target_dir.mkdir(parents=True)
    run_results = {
        "metadata": {"invocation_id": "test-run", "dbt_version": "1.10.0"},
        "results": [
            {
                "unique_id": "model.project.one",
                "status": "success",
                "execution_time": 0.1,
                "message": "",
            },
            {
                "unique_id": "test.project.unique",
                "status": "pass",
                "execution_time": 0.1,
                "message": "",
            },
        ],
    }
    manifest = {
        "nodes": {
            "model.project.one": {"resource_type": "model"},
            "test.project.unique": {"resource_type": "test"},
        }
    }
    (settings.dbt_target_dir / "run_results.json").write_text(json.dumps(run_results))
    (settings.dbt_target_dir / "manifest.json").write_text(json.dumps(manifest))
    with duckdb.connect(str(settings.warehouse_path)) as connection:
        connection.execute("create schema ops")
        connection.execute(
            """
            create table ops.ingestion_runs (
              mode varchar, dataset_handle varchar, source_file varchar, source_sha256 varchar,
              source_rows bigint, bronze_rows bigint, min_step integer, max_step integer,
              partition_count integer, ingested_at timestamptz
            )
            """
        )
        connection.execute(
            "insert into ops.ingestion_runs values ('demo', 'fixture', 'x.csv', 'abc', 10, 10, 1, 2, 2, current_timestamp)"
        )
    summary = capture_dbt_artifacts(settings)
    assert summary["status"] == "healthy"
    report = health_report(settings)
    assert report["bronze_rows"] == 10
    assert report["models"] == 1
