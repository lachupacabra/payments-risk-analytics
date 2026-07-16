{{ config(contract={"enforced": true}) }}

with customer_transactions as (
    select
        events.customer_key,
        max(events.customer_type) as customer_type,
        count(distinct events.transaction_id)::bigint as transaction_count,
        sum(events.amount)::double as customer_exposure,
        count(distinct events.transaction_id) filter (where transactions.is_fraud)::bigint
            as fraud_transaction_count,
        count(distinct events.transaction_id) filter (where transactions.triggered_rule_count > 0)::bigint
            as alert_transaction_count,
        max(transactions.risk_score)::integer as max_transaction_risk_score,
        max(events.event_ts)::timestamp as profile_updated_at
    from {{ ref('int_customer_events') }} as events
    join {{ ref('fct_transactions') }} as transactions using (transaction_id)
    group by events.customer_key
)

select
    customers.customer_key::varchar as customer_key,
    customers.customer_type::varchar as customer_type,
    customers.transaction_count,
    customers.customer_exposure,
    customers.fraud_transaction_count,
    customers.alert_transaction_count,
    customers.max_transaction_risk_score,
    tiers.risk_tier::varchar as risk_tier,
    customers.profile_updated_at
from customer_transactions as customers
join {{ ref('risk_tiers') }} as tiers
    on customers.max_transaction_risk_score between tiers.min_score and tiers.max_score
