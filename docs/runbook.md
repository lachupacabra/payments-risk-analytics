# Payments risk pipeline runbook

## First response

1. Run `uv run risk-pipeline health` and record the invocation ID.
2. Open Dagster and identify the first failed upstream asset or dbt check.
3. Query `ops.dbt_results` for the failure message and execution time.
4. Do not bypass a blocking data contract to make downstream dashboards green.

## Common conditions

### Source schema or row-count failure

- Confirm the downloader resolved `ealaxi/paysim1/versions/2`.
- Compare the source columns and manifest checksum with the prior run.
- Treat an unexpected full row count as a dataset-version incident; do not silently update the constant.

### Freshness warning

- The static portfolio dataset warns after two days and errors after seven days since ingestion.
- Rerun acquisition if a fresh demonstration is expected.
- In production, check upstream delivery before changing the SLA.

### Reconciliation failure

- Compare `bronze.transactions`, `stg_transactions`, `int_transactions_enriched`, and `fct_transactions` counts.
- Check the incremental six-hour overlap and `merge` key.
- Run demo mode with `--full-refresh`; equality after full refresh indicates incremental-state repair is needed.

### Volume or risk-rate drift

- Break down the change by transaction type, event hour, rule, and customer type.
- Confirm whether the input window is complete before interpreting a business trend.
- Escalate sustained alert-rate changes with the affected rule and false-positive impact.

### Privacy or leakage test failure

- Stop publication.
- Remove raw customer IDs, labels, or balance columns from the affected gold/feature model.
- Add or update a unit test before rerunning.

## Recovery verification

Run the full local quality sequence and retain the green invocation ID:

```bash
uv run risk-pipeline run --mode demo --full-refresh
uv run dbt source freshness --project-dir dbt --profiles-dir dbt
uv run risk-pipeline health
```
