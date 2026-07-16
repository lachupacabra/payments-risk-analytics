select
    transactions.*,
    count(distinct origin_customer_key) over (
        partition by destination_customer_key
        order by epoch(event_ts)::bigint
        range between 21600 preceding and current row
    )::integer as destination_6h_distinct_origins
from {{ ref('stg_transactions') }} as transactions
