from pathlib import Path

from payments_risk.config import PROJECT_ROOT, PipelineSettings


def test_relative_paths_resolve_from_project_root() -> None:
    settings = PipelineSettings(data_dir=Path("custom-data"))
    assert settings.data_dir == PROJECT_ROOT / "custom-data"


def test_expected_generated_paths() -> None:
    settings = PipelineSettings()
    assert settings.bronze_dir.name == "transactions"
    assert settings.dbt_target_dir.name == "target"
