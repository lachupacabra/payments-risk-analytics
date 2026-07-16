"""Command-line entrypoint for the end-to-end risk pipeline."""

from __future__ import annotations

import json
import os
import subprocess
from enum import StrEnum
from pathlib import Path

import typer
from rich.console import Console
from rich.panel import Panel

from payments_risk.config import PipelineSettings
from payments_risk.ingestion import ingest
from payments_risk.monitoring import capture_dbt_artifacts, health_report

app = typer.Typer(
    no_args_is_help=True, help="Build and operate the payments risk analytics pipeline."
)
console = Console()


class PipelineMode(StrEnum):
    demo = "demo"
    full = "full"


def _dbt_command(settings: PipelineSettings, arguments: list[str]) -> None:
    env = os.environ.copy()
    env["RISK_WAREHOUSE_PATH"] = str(settings.warehouse_path)
    env["RISK_CUSTOMER_HASH_SALT"] = settings.customer_hash_salt
    command = [
        "dbt",
        *arguments,
        "--project-dir",
        str(settings.dbt_project_dir),
        "--profiles-dir",
        str(settings.dbt_project_dir),
    ]
    subprocess.run(command, check=True, cwd=Path.cwd(), env=env)


@app.command("run")
def run_pipeline(
    mode: PipelineMode = typer.Option(
        PipelineMode.demo, help="Offline demo or complete PaySim data."
    ),
    full_refresh: bool = typer.Option(False, help="Rebuild incremental dbt models from scratch."),
    skip_docs: bool = typer.Option(False, help="Skip dbt documentation generation."),
) -> None:
    """Run acquisition, bronze publication, dbt build, monitoring, and docs."""
    settings = PipelineSettings()
    console.print(Panel.fit(f"Payments Risk Analytics — {mode.value} mode", style="bold cyan"))
    manifest = ingest(settings, mode.value)
    console.print(
        f"[green]Bronze published[/green]: {manifest.bronze_rows:,} rows, "
        f"{manifest.partition_count} partitions"
    )
    _dbt_command(settings, ["deps"])
    build_args = ["build"]
    if full_refresh:
        build_args.append("--full-refresh")
    _dbt_command(settings, build_args)
    summary = capture_dbt_artifacts(settings)
    if not skip_docs:
        _dbt_command(settings, ["docs", "generate"])
    console.print(Panel.fit(json.dumps(summary, indent=2), title="Pipeline health", style="green"))


@app.command("health")
def show_health() -> None:
    """Print the latest operational health and reconciliation summary."""
    report = health_report(PipelineSettings())
    console.print_json(data=report)
    if report.get("status") == "unhealthy":
        raise typer.Exit(code=1)


if __name__ == "__main__":
    app()
