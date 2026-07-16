select
    transaction_id,
    customer_key,
    direction,
    max(case when direction = 'inbound' then amount end) over (
        partition by customer_key
        order by event_epoch
        range between 7200 preceding and 1 preceding
    )::double as recent_inbound_amount
from {{ ref('int_customer_events') }}
