# Payments Risk Analytics

[![CI](https://github.com/lachupacabra/payments-risk-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/lachupacabra/payments-risk-analytics/actions/workflows/ci.yml)
[![dbt docs](https://img.shields.io/badge/dbt-docs-FF694B?logo=dbt&logoColor=white)](https://lachupacabra.github.io/payments-risk-analytics/)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![uv](https://img.shields.io/badge/packages-uv-6E56CF)](https://docs.astral.sh/uv/)
[![License: MIT](https://img.shields.io/badge/code-MIT-22D3A6.svg)](LICENSE)

An end-to-end, production-style analytics system for detecting and measuring risky payment behavior. It turns raw synthetic financial events into tested dimensional models, transparent risk controls, customer profiles, operational metrics, and point-in-time-safe ML features.

The repository is deliberately runnable on a laptop: Python handles acquisition and bronze publication, dbt and DuckDB provide the warehouse, Dagster exposes lineage and asset health, and Streamlit presents the risk operation.

> **Portfolio scope:** this project models the engineering system around fraud analytics. Its controls are transparent examples, not a claim that four rules are a production fraud strategy.

## What this demonstrates

- Complete raw-to-bronze-to-silver-to-gold ownership.
- Event, customer, rule, transaction, and process-level dimensional modeling.
- Incremental `merge`, model contracts, seeds, macros, sources, snapshots/SCD2, exposures, and lineage.
- Unit, schema, relationship, reconciliation, privacy-boundary, and leakage tests.
- Source freshness, run history, data-quality signals, warning thresholds, and an operator runbook.
- Reproducible Python packaging with `uv`, offline CI fixtures, and a full 6.36-million-row path.
- A dashboard and ML feature contract that consume governed marts rather than raw tables.

![Payments Risk Command Center showing payment volume, fraud loss, precision, recall, and daily control trends](docs/assets/dashboard.png)

<details>
<summary>Dagster lineage and dbt documentation</summary>

![Dagster global asset lineage from bronze and reference data through risk analytics and operational health](docs/assets/dagster-lineage.png)

![Generated dbt documentation with project, source, exposure, and package navigation](docs/assets/dbt-docs.png)

</details>

## Architecture

```mermaid
flowchart LR
    A[PaySim v2<br/>or deterministic demo] -->|Python acquisition| B[Schema + value<br/>quality gate]
    B -->|Partitioned Parquet| C[(Bronze<br/>immutable events)]
    C --> D[dbt silver<br/>hashing + event features]
    D --> E[Transparent<br/>risk signals]
    E --> F[(Gold star schema<br/>facts + dimensions)]
    F --> G[Risk KPI marts]
    F --> H[Point-in-time<br/>ML features]
    G --> I[Streamlit<br/>command center]
    J[Dagster] -. orchestrates + observes .-> B
    J -. lineage + asset checks .-> F
    K[(Ops history)] -. dbt artifacts + SLAs .-> J
```

```mermaid
erDiagram
    DIM_DATE ||--o{ FCT_TRANSACTIONS : event_date
    DIM_TRANSACTION_TYPE ||--o{ FCT_TRANSACTIONS : categorizes
    DIM_CUSTOMER ||--o{ FCT_TRANSACTIONS : originates
    DIM_CUSTOMER ||--o{ FCT_TRANSACTIONS : receives
    FCT_TRANSACTIONS ||--o{ FCT_RISK_ALERTS : triggers
    DIM_RISK_RULE ||--o{ FCT_RISK_ALERTS : explains
    DIM_CUSTOMER ||--o{ FCT_CUSTOMER_DAILY_ACTIVITY : summarizes
    DIM_CUSTOMER ||--o{ DIM_CUSTOMER_RISK_HISTORY : changes_over_time
```

## Five-minute local run

Prerequisites: [uv](https://docs.astral.sh/uv/) and Python 3.12. No database, Kaggle account, or cloud credentials are needed.

```bash
git clone https://github.com/lachupacabra/payments-risk-analytics.git
cd payments-risk-analytics
uv sync --locked
uv run risk-pipeline run --mode demo
uv run risk-pipeline health
```

The demo command deterministically creates 50,000 PaySim-shaped events, validates and publishes bronze partitions, runs the complete dbt graph and tests, generates dbt documentation, and stores a machine-readable health report.

Explore the results:

```bash
# Risk operations dashboard
uv run streamlit run src/payments_risk/dashboard.py

# Dagster assets, lineage, runs, and checks
uv run dagster dev -m payments_risk.definitions

# dbt documentation locally
uv run dbt docs serve --project-dir dbt --profiles-dir dbt --port 8080
```

## Complete PaySim run

`full` mode downloads pinned dataset version 2 through KaggleHub and processes every source row. The download is roughly 186 MB compressed and 494 MB uncompressed.

```bash
uv run risk-pipeline run --mode full --full-refresh
```

The ingestion contract expects exactly 6,362,620 records. It records the source SHA-256, row count, event-hour range, partition count, version, and ingestion time before dbt runs. Raw data, Parquet files, DuckDB databases, and generated artifacts remain gitignored.

### Verified full-data result

The final local acceptance run reconciled all **6,362,620** records through bronze, silver, the transaction fact, and the ML feature mart with zero duplicate transaction keys. PaySim contains **8,213** labeled fraud events; the example controls detected **5,499** of them (67.0% recall) and 98.2% of labeled fraud value, while alerting on 1,384,326 transactions (0.4% precision).

That gap is useful rather than hidden: broad deterministic controls can recover high-value loss while creating an unacceptable investigation queue. The rule-performance and customer marts make the false-positive cost explicit and provide the data needed for segmentation, threshold calibration, and model-assisted reduction.

## Risk-control design

The rule catalog is versioned in [`risk_rules.csv`](dbt/seeds/risk_rules.csv), making thresholds and weights reviewable business configuration.

| Control | Boundary | Weight | Intended signal |
|---|---:|---:|---|
| High-value transfer | `amount >= 200,000` | 40 | Unusually large transfer/cash-out |
| Origin hourly velocity | `transactions >= 3` | 25 | Rapid activity from one origin |
| Destination six-hour fan-in | `distinct origins >= 5` | 20 | Concentration into one receiver |
| Rapid outflow | `outflow >= 80%` of recent inbound | 35 | Fast movement of recently received funds |

Scores are capped at 100 and mapped to low (`0–29`), medium (`30–59`), and high (`60–100`) tiers. The supplied `isFraud` field is used only as an outcome when calculating precision, recall, false positives, and detected loss. PaySim balance fields are never exposed in `mart_ml_features`, because cancelled fraud events make them leakage-prone.

## Modeled data products

| Layer | Product | Grain / purpose |
|---|---|---|
| Bronze | `bronze.transactions` | One immutable source transaction |
| Silver | `stg_transactions` | Typed event with hashed customer keys |
| Silver | `int_customer_events` | One transaction/customer/direction |
| Silver | `int_transactions_enriched` | Incremental point-in-time transaction features |
| Silver | `int_risk_signals` | One transaction/rule evaluation |
| Gold | `fct_transactions` | One governed scored transaction |
| Gold | `fct_risk_alerts` | One triggered transaction/rule alert |
| Gold | `fct_customer_daily_activity` | One customer/day periodic snapshot |
| Gold | `dim_customer_risk_history` | SCD2 customer-risk history |
| Mart | `mart_daily_risk_performance` | Portfolio risk KPIs by day |
| Mart | `mart_daily_rule_performance` | Rule precision and false positives by day |
| Mart | `mart_customer_risk_profile` | Current customer risk/exposure profile |
| Mart | `mart_pipeline_source_health` | Current source reconciliation and freshness SLA |
| Mart | `mart_ml_features` | Label- and balance-free feature contract |

Browse the generated [dbt documentation and lineage graph](https://lachupacabra.github.io/payments-risk-analytics/) for column definitions, constraints, tests, ownership, and downstream exposures.

## Reliability and observability

The pipeline fails before bronze publication on schema drift, null required fields, invalid transaction types, negative amounts, or an incorrect full-dataset row count. dbt then blocks publication on duplicate keys, broken relationships, invalid values, reconciliation failures, raw-identifier leakage, or ML label leakage.

Every dbt invocation is parsed into:

- `ops.ingestion_runs` — source version, checksum, volume, partitions, and freshness.
- `ops.pipeline_runs` — invocation, model/test counts, warnings, failures, and overall state.
- `ops.dbt_results` — node-level status, execution time, and failure message.

Freshness and anomaly conditions that may represent legitimate business changes are warnings with explicit triage guidance. See the [operator runbook](docs/runbook.md) and [data-quality design](docs/data-quality.md).

## Development

```bash
uv run ruff format --check .
uv run ruff check .
uv run mypy src
uv run pytest
uv run risk-pipeline run --mode demo --full-refresh
uv run dbt source freshness --project-dir dbt --profiles-dir dbt
```

CI executes the offline fixture path, so pull requests do not depend on Kaggle availability or secrets. The `uv.lock` file pins the complete Python environment.

## Design boundaries and production path

- **Synthetic events:** PaySim resembles mobile-money activity; it is not current Block customer data or an exhaustive representation of payment abuse.
- **Local warehouse:** DuckDB keeps review friction near zero. The SQL and layer boundaries are intentionally conventional so storage can move to Snowflake or another dbt adapter without redesigning the business model.
- **Batch simulation:** the dataset's `step` field is mapped to an anchored UTC hour. In production, event time and ingestion time would come from the source platform.
- **Example controls:** thresholds would be governed, segmented, backtested, and paired with statistical/ML systems in production.
- **Security:** the local salt is a convenience for synthetic data. Production deployments would inject a rotated secret from a secrets manager and enforce warehouse RBAC on bronze.

More detail is available in the [architecture notes](docs/architecture.md).

## Data and licensing

Code in this repository is released under the [MIT License](LICENSE). The downloaded [Synthetic Financial Datasets for Fraud Detection](https://www.kaggle.com/datasets/ealaxi/paysim1) dataset was created with the PaySim simulator and is licensed separately under CC BY-SA 4.0. No PaySim records are committed here. See [DATA_LICENSE.md](DATA_LICENSE.md) for attribution.
