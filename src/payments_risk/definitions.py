"""Dagster asset graph for ingestion, dbt transformations, and operational health."""

import json
import os
from collections.abc import Iterator, Mapping
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from payments_risk.config import PipelineSettings
from payments_risk.ingestion import ingest
from payments_risk.monitoring import capture_dbt_artifacts, health_report

settings = PipelineSettings()
settings.ensure_directories()
os.environ.setdefault("RISK_WAREHOUSE_PATH", str(settings.warehouse_path))
os.environ.setdefault("RISK_CUSTOMER_HASH_SALT", settings.customer_hash_salt)

dbt_project = DbtProject(
    project_dir=settings.dbt_project_dir,
    profiles_dir=settings.dbt_project_dir,
)
dbt_project.prepare_if_dev()


class RiskDagsterDbtTranslator(DagsterDbtTranslator):
    """Join the Python bronze asset to dbt sources and keep groups business-readable."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        if (
            dbt_resource_props.get("resource_type") == "source"
            and dbt_resource_props.get("source_name") == "bronze"
            and dbt_resource_props.get("name") == "transactions"
        ):
            return dg.AssetKey("bronze_transactions")
        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        if dbt_resource_props.get("resource_type") == "source":
            return "bronze"
        if dbt_resource_props.get("resource_type") == "seed":
            return "reference"
        return super().get_group_name(dbt_resource_props)


class IngestionConfig(dg.Config):
    """Dagster launch configuration for the upstream source asset."""

    mode: str = "demo"


@dg.asset(
    group_name="bronze",
    compute_kind="python",
    retry_policy=dg.RetryPolicy(max_retries=2, delay=5),
    description="Acquire, validate, partition, and register PaySim transaction events.",
)
def bronze_transactions(
    context: dg.AssetExecutionContext, config: IngestionConfig
) -> dg.MaterializeResult[Any]:
    if config.mode not in {"demo", "full"}:
        raise ValueError("mode must be either 'demo' or 'full'")
    manifest = ingest(settings, config.mode)  # type: ignore[arg-type]
    context.log.info("Published %s bronze rows", f"{manifest.bronze_rows:,}")
    return dg.MaterializeResult(
        metadata={
            "mode": manifest.mode,
            "rows": manifest.bronze_rows,
            "partitions": manifest.partition_count,
            "source_sha256": manifest.source_sha256,
            "manifest": dg.MetadataValue.json(json.loads(json.dumps(manifest.__dict__))),
        }
    )


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=RiskDagsterDbtTranslator(),
)
def risk_warehouse_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    """Materialize dbt seeds, snapshots, models, and tests as observable Dagster assets."""
    yield from dbt.cli(["build"], context=context).stream()


@dg.asset(
    deps=[risk_warehouse_assets],
    group_name="operations",
    compute_kind="python",
    description="Persist dbt artifacts and summarize pipeline SLAs and test health.",
)
def pipeline_health(context: dg.AssetExecutionContext) -> dg.MaterializeResult[Any]:
    summary = capture_dbt_artifacts(settings)
    context.log.info("Pipeline status: %s", summary["status"])
    return dg.MaterializeResult(metadata={key: value for key, value in summary.items()})


@dg.asset_check(asset=bronze_transactions, blocking=True)
def bronze_has_rows() -> dg.AssetCheckResult:
    report = health_report(settings)
    rows = int(report.get("bronze_rows", 0))
    return dg.AssetCheckResult(
        passed=rows > 0,
        metadata={"bronze_rows": rows},
        description="A successful ingestion must publish at least one bronze transaction.",
    )


all_assets_job = dg.define_asset_job("payments_risk_daily", selection=dg.AssetSelection.all())
daily_schedule = dg.ScheduleDefinition(job=all_assets_job, cron_schedule="0 6 * * *")

defs = dg.Definitions(
    assets=[bronze_transactions, risk_warehouse_assets, pipeline_health],
    asset_checks=[bronze_has_rows],
    resources={
        "dbt": DbtCliResource(
            project_dir=dbt_project,
            profiles_dir=settings.dbt_project_dir,
        )
    },
    jobs=[all_assets_job],
    schedules=[daily_schedule],
)
