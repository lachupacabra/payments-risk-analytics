select
    {{ dbt_utils.generate_surrogate_key(['customer_key', 'event_date']) }}::varchar
        as customer_daily_activity_key,
    customer_key::varchar as customer_key,
    event_date::date as activity_date,
    count(distinct transaction_id)::bigint as transaction_count,
    count(distinct transaction_id) filter (where direction = 'inbound')::bigint
        as inbound_transaction_count,
    count(distinct transaction_id) filter (where direction = 'outbound')::bigint
        as outbound_transaction_count,
    sum(case when direction = 'inbound' then amount else 0 end)::double as inbound_amount,
    sum(case when direction = 'outbound' then amount else 0 end)::double as outbound_amount,
    count(distinct transaction_id) filter (where is_fraud)::bigint as fraud_transaction_count
from {{ ref('int_customer_events') }}
group by customer_key, event_date
