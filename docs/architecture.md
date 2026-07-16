# Architecture decisions

## Warehouse and execution model

DuckDB makes the complete analytics system reproducible without accounts, infrastructure, or spend. Bronze remains partitioned Parquet, while silver and gold relations live in a single local OLAP database. The separation preserves a clean migration seam: replace the bronze storage registration and dbt adapter while retaining SQL model contracts and business grains.

The pipeline has one implementation path. The CLI and Dagster call the same typed ingestion and monitoring services, so an interactive run cannot drift from an orchestrated run.

## Identity boundary

Raw PaySim account names exist only in `bronze.transactions`. `stg_transactions` immediately derives salted SHA-256 customer keys and drops the originals. All dimensions, facts, marts, dashboard queries, and ML features use only pseudonymous keys. dbt includes a metadata classification and a singular test that fails if a raw-identifier column appears in gold.

## Point-in-time behavior

Risk controls use event attributes available at scoring time: transaction type, amount, prior inbound movement, origin hourly velocity, and destination fan-in. The supplied fraud outcome is joined only in governed facts for evaluation. Balance columns are held in staging for audit but excluded from controls and feature outputs.

Incremental models reprocess a six-hour overlap so rolling fan-in and recent-inbound features remain stable at batch boundaries. The unique transaction key and DuckDB `merge` strategy make reruns idempotent. A full refresh remains the reconciliation oracle.

## Dimensional choices

- `fct_transactions` is the atomic transaction fact.
- `fct_risk_alerts` is a transaction-rule factless bridge, allowing multiple explanations per event.
- `fct_customer_daily_activity` is a periodic snapshot fact for entity operations.
- `dim_customer` is Type 1 for stable customer classification.
- `dim_customer_risk_history` is Type 2, built from a dbt snapshot of the current risk profile.
- Origin and destination are role-playing references to the same customer dimension.

## Operational model

Dagster treats the dbt manifest as an asset graph and streams dbt tests as asset checks. Python records artifact summaries in the warehouse, making the operational state queryable by the same dashboard. The daily schedule is included as a production-shaped example; it is disabled unless a Dagster daemon is running.
