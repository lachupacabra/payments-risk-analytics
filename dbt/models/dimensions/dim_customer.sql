select
    customer_key::varchar as customer_key,
    max(customer_type)::varchar as customer_type,
    min(event_ts)::timestamp as first_seen_at,
    max(event_ts)::timestamp as last_seen_at,
    count(distinct transaction_id)::bigint as lifetime_transaction_count,
    sum(case when direction = 'inbound' then amount else 0 end)::double as lifetime_inbound_amount,
    sum(case when direction = 'outbound' then amount else 0 end)::double as lifetime_outbound_amount
from {{ ref('int_customer_events') }}
group by customer_key
