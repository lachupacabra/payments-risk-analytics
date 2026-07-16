{{ config(
    materialized='incremental',
    unique_key='transaction_id',
    incremental_strategy='merge',
    on_schema_change='fail'
) }}

with enriched as (
    select
        transactions.*,
        count(*) over (
            partition by transactions.origin_customer_key, transactions.event_hour
        )::integer as origin_hourly_transaction_count,
        customer_features.recent_inbound_amount,
        {{ safe_divide('transactions.amount', 'customer_features.recent_inbound_amount') }}
            as rapid_outflow_ratio
    from {{ ref('int_destination_activity') }} as transactions
    left join {{ ref('int_customer_event_features') }} as customer_features
        on transactions.transaction_id = customer_features.transaction_id
        and transactions.origin_customer_key = customer_features.customer_key
        and customer_features.direction = 'outbound'
)

select *
from enriched
{% if is_incremental() %}
where event_ts >= (
    select coalesce(max(event_ts) - interval '6 hours', timestamp '1900-01-01') from {{ this }}
)
{% endif %}
