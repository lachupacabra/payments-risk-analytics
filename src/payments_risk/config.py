"""Validated runtime configuration shared by the CLI, Dagster, and dashboard."""

from __future__ import annotations

from pathlib import Path

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class PipelineSettings(BaseSettings):
    """Runtime settings with repository-local, credential-free defaults."""

    model_config = SettingsConfigDict(
        env_prefix="RISK_", env_file=PROJECT_ROOT / ".env", extra="ignore"
    )

    data_dir: Path = Field(default=Path("data"))
    warehouse_path: Path = Field(default=Path("data/warehouse/risk.duckdb"))
    dbt_project_dir: Path = Field(default=Path("dbt"))
    customer_hash_salt: str = Field(default="local-demo-only-change-in-production")
    demo_rows: int = Field(default=50_000, ge=1_000, le=5_000_000)
    demo_seed: int = Field(default=20_260_716, ge=0)

    @field_validator("data_dir", "warehouse_path", "dbt_project_dir", mode="after")
    @classmethod
    def make_absolute(cls, value: Path) -> Path:
        """Resolve relative settings against the repository root, not the caller's cwd."""
        return value if value.is_absolute() else (PROJECT_ROOT / value).resolve()

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def bronze_dir(self) -> Path:
        return self.data_dir / "bronze" / "transactions"

    @property
    def manifests_dir(self) -> Path:
        return self.data_dir / "manifests"

    @property
    def reports_dir(self) -> Path:
        return self.data_dir / "reports"

    @property
    def dbt_target_dir(self) -> Path:
        return self.dbt_project_dir / "target"

    def ensure_directories(self) -> None:
        """Create generated-data directories required by the pipeline."""
        for path in (
            self.raw_dir,
            self.bronze_dir.parent,
            self.manifests_dir,
            self.reports_dir,
            self.warehouse_path.parent,
        ):
            path.mkdir(parents=True, exist_ok=True)
