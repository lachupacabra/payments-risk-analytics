# Contributing

1. Install the locked environment with `uv sync --locked`.
2. Create a branch and keep model grains, ownership, and business definitions documented.
3. Run `uv run ruff format .`, `uv run ruff check .`, `uv run mypy src`, and `uv run pytest`.
4. Run `uv run risk-pipeline run --mode demo --full-refresh` before opening a pull request.
5. Include a dbt unit or data test for every change to a risk rule or metric.

Never commit downloaded PaySim records, DuckDB files, credentials, or a production hashing salt.
