from pathlib import Path

import duckdb
import pandas as pd
import pytest

from payments_risk.config import PipelineSettings
from payments_risk.ingestion import generate_demo_csv, publish_bronze, validate_source


@pytest.fixture
def settings(tmp_path: Path) -> PipelineSettings:
    return PipelineSettings(
        data_dir=tmp_path / "data",
        warehouse_path=tmp_path / "data" / "warehouse" / "risk.duckdb",
        dbt_project_dir=tmp_path / "dbt",
        demo_rows=1_000,
        demo_seed=42,
    )


def test_demo_generation_is_deterministic(settings: PipelineSettings) -> None:
    first = generate_demo_csv(settings).read_bytes()
    second = generate_demo_csv(settings).read_bytes()
    assert first == second
    frame = pd.read_csv(settings.raw_dir / "demo" / "paysim_demo.csv")
    assert len(frame) == 1_000
    assert frame["isFraud"].sum() >= 40


def test_publish_bronze_registers_view_and_manifest(settings: PipelineSettings) -> None:
    source = generate_demo_csv(settings)
    manifest = publish_bronze(settings, source, "demo")
    assert manifest.bronze_rows == 1_000
    assert manifest.partition_count > 0
    with duckdb.connect(str(settings.warehouse_path), read_only=True) as connection:
        assert connection.execute("select count(*) from bronze.transactions").fetchone()[0] == 1_000
        assert (
            connection.execute("select count(*) from bronze.ingestion_manifest").fetchone()[0] == 1
        )


def test_validation_rejects_negative_amount(settings: PipelineSettings) -> None:
    source = generate_demo_csv(settings)
    frame = pd.read_csv(source)
    frame.loc[0, "amount"] = -1
    frame.to_csv(source, index=False)
    with duckdb.connect() as connection, pytest.raises(ValueError, match="negative_amount_count"):
        validate_source(connection, source, "demo")
