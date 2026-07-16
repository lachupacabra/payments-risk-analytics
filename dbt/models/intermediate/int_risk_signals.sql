with evaluated as (
    select
        transactions.transaction_id,
        rules.rule_code::varchar as rule_code,
        rules.weight::integer as weight,
        case rules.rule_code
            when 'HIGH_VALUE_TRANSFER' then
                transactions.transaction_type in ('TRANSFER', 'CASH_OUT')
                and transactions.amount >= rules.threshold_value
            when 'ORIGIN_HOURLY_VELOCITY' then
                transactions.origin_hourly_transaction_count >= rules.threshold_value
            when 'DESTINATION_6H_FAN_IN' then
                transactions.destination_6h_distinct_origins >= rules.threshold_value
            when 'RAPID_OUTFLOW' then
                transactions.transaction_type in ('TRANSFER', 'CASH_OUT')
                and transactions.recent_inbound_amount is not null
                and transactions.amount >= rules.threshold_value * transactions.recent_inbound_amount
            else false
        end::boolean as is_triggered
    from {{ ref('int_transactions_enriched') }} as transactions
    cross join {{ ref('risk_rules') }} as rules
)

select
    transaction_id,
    rule_code,
    weight,
    is_triggered,
    case when is_triggered then weight else 0 end::integer as risk_points
from evaluated
