{{ config(
    contract={"enforced": true},
    materialized='incremental',
    unique_key='transaction_id',
    incremental_strategy='merge',
    on_schema_change='fail'
) }}

with scores as (
    select
        transaction_id,
        least(sum(risk_points), 100)::integer as risk_score,
        count(*) filter (where is_triggered)::integer as triggered_rule_count
    from {{ ref('int_risk_signals') }}
    group by transaction_id
),

scored as (
    select
        transactions.transaction_id,
        transactions.event_ts,
        transactions.event_date,
        transactions.origin_customer_key,
        transactions.destination_customer_key,
        transactions.transaction_type,
        transactions.amount,
        transactions.is_fraud,
        coalesce(scores.risk_score, 0)::integer as risk_score,
        coalesce(scores.triggered_rule_count, 0)::integer as triggered_rule_count
    from {{ ref('int_transactions_enriched') }} as transactions
    left join scores using (transaction_id)
)

select
    scored.transaction_id::varchar as transaction_id,
    scored.event_ts::timestamp as event_ts,
    scored.event_date::date as event_date,
    scored.origin_customer_key::varchar as origin_customer_key,
    scored.destination_customer_key::varchar as destination_customer_key,
    scored.transaction_type::varchar as transaction_type,
    scored.amount::double as amount,
    scored.is_fraud::boolean as is_fraud,
    scored.risk_score::integer as risk_score,
    scored.triggered_rule_count::integer as triggered_rule_count,
    tiers.risk_tier::varchar as risk_tier
from scored
join {{ ref('risk_tiers') }} as tiers
    on scored.risk_score between tiers.min_score and tiers.max_score
{% if is_incremental() %}
where scored.event_ts >= (
    select coalesce(max(event_ts) - interval '6 hours', timestamp '1900-01-01') from {{ this }}
)
{% endif %}
