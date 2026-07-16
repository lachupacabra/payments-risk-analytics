select
    transaction_id::varchar as transaction_id,
    source_row_number::bigint as source_row_number,
    step::integer as event_hour,
    event_ts::timestamp as event_ts,
    event_date::date as event_date,
    transaction_type::varchar as transaction_type,
    amount::double as amount,
    {{ hash_customer_id('origin_customer_id') }}::varchar as origin_customer_key,
    case when origin_customer_id like 'M%' then 'merchant' else 'consumer' end::varchar
        as origin_customer_type,
    {{ hash_customer_id('destination_customer_id') }}::varchar as destination_customer_key,
    case when destination_customer_id like 'M%' then 'merchant' else 'consumer' end::varchar
        as destination_customer_type,
    origin_opening_balance::double as origin_opening_balance,
    origin_closing_balance::double as origin_closing_balance,
    destination_opening_balance::double as destination_opening_balance,
    destination_closing_balance::double as destination_closing_balance,
    is_fraud::boolean as is_fraud,
    is_source_flagged_fraud::boolean as is_source_flagged_fraud,
    ingested_at::timestamptz as ingested_at,
    source_file::varchar as source_file,
    dataset_version::varchar as dataset_version
from {{ source('bronze', 'transactions') }}
