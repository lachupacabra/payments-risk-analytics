select
    transaction_id,
    event_ts,
    event_date,
    epoch(event_ts)::bigint as event_epoch,
    origin_customer_key as customer_key,
    origin_customer_type as customer_type,
    'outbound'::varchar as direction,
    amount,
    transaction_type,
    is_fraud
from {{ ref('stg_transactions') }}

union all

select
    transaction_id,
    event_ts,
    event_date,
    epoch(event_ts)::bigint as event_epoch,
    destination_customer_key as customer_key,
    destination_customer_type as customer_type,
    'inbound'::varchar as direction,
    amount,
    transaction_type,
    is_fraud
from {{ ref('stg_transactions') }}
