{{ config(contract={"enforced": true}, access='public') }}

with signal_pivot as (
    select
        transaction_id,
        bool_or(is_triggered) filter (where rule_code = 'HIGH_VALUE_TRANSFER')
            as high_value_transfer_flag,
        bool_or(is_triggered) filter (where rule_code = 'ORIGIN_HOURLY_VELOCITY')
            as origin_velocity_flag,
        bool_or(is_triggered) filter (where rule_code = 'DESTINATION_6H_FAN_IN')
            as destination_fan_in_flag,
        bool_or(is_triggered) filter (where rule_code = 'RAPID_OUTFLOW')
            as rapid_outflow_flag
    from {{ ref('int_risk_signals') }}
    group by transaction_id
)

select
    transactions.transaction_id::varchar as transaction_id,
    transactions.event_ts::timestamp as feature_ts,
    transactions.origin_customer_key::varchar as origin_customer_key,
    transactions.destination_customer_key::varchar as destination_customer_key,
    transactions.transaction_type::varchar as transaction_type,
    transactions.amount::double as amount,
    transactions.origin_hourly_transaction_count::integer as origin_hourly_transaction_count,
    transactions.destination_6h_distinct_origins::integer as destination_6h_distinct_origins,
    coalesce(transactions.recent_inbound_amount, 0)::double as recent_inbound_amount,
    coalesce(transactions.rapid_outflow_ratio, 0)::double as rapid_outflow_ratio,
    coalesce(signals.high_value_transfer_flag, false)::boolean as high_value_transfer_flag,
    coalesce(signals.origin_velocity_flag, false)::boolean as origin_velocity_flag,
    coalesce(signals.destination_fan_in_flag, false)::boolean as destination_fan_in_flag,
    coalesce(signals.rapid_outflow_flag, false)::boolean as rapid_outflow_flag
from {{ ref('int_transactions_enriched') }} as transactions
left join signal_pivot as signals using (transaction_id)
