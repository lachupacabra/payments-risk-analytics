# Data-quality strategy

Quality checks are placed at the earliest layer that can state the relevant contract.

| Layer | Blocking checks | Warning / monitoring signals |
|---|---|---|
| Acquisition | Pinned version, expected columns, required values, nonnegative amount, accepted type, full row count | Download availability and checksum change |
| Bronze | Unique transaction key, source manifest, successful Parquet publication | Freshness after two days; error after seven |
| Silver | Hash boundary, accepted types, transaction uniqueness, risk-rule unit tests | Window-feature distribution change |
| Gold | Keys, relationships, contracts, score bounds, row reconciliation | Daily volume and outcome-rate drift |
| Serving | No fraud-label/balance leakage, stable KPI grains | Alert-rate, precision, and false-positive shifts |

## Failure semantics

A blocking check exits non-zero and prevents CI or the orchestrated materialization from being reported healthy. Warning conditions surface for operator review because a large volume or rate shift can be legitimate customer behavior.

## Reconciliation

The source CSV count must equal bronze, staging, and `fct_transactions`. Incremental reruns are compared with a full-refresh build during integration verification. Each transaction-rule pair and customer-day key is unique.

## Leakage controls

PaySim fraud records can have cancellation-related balance behavior, so all four before/after balance fields are excluded from `mart_ml_features`. The `is_fraud` and source flag fields are also excluded. A singular test queries `information_schema.columns`, causing future accidental additions to fail the build.
