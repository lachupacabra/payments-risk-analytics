select
    {{ dbt_utils.generate_surrogate_key(['signals.transaction_id', 'signals.rule_code']) }}::varchar
        as risk_alert_key,
    signals.transaction_id::varchar as transaction_id,
    transactions.event_ts::timestamp as alert_ts,
    transactions.event_date::date as alert_date,
    transactions.origin_customer_key::varchar as customer_key,
    signals.rule_code::varchar as rule_code,
    signals.risk_points::integer as risk_points,
    transactions.is_fraud::boolean as is_fraud
from {{ ref('int_risk_signals') }} as signals
join {{ ref('fct_transactions') }} as transactions using (transaction_id)
where signals.is_triggered
