select
    dbt_scd_id::varchar as customer_risk_history_key,
    customer_key::varchar as customer_key,
    risk_tier::varchar as risk_tier,
    max_transaction_risk_score::integer as max_transaction_risk_score,
    alert_transaction_count::bigint as alert_transaction_count,
    profile_updated_at::timestamp as profile_updated_at,
    dbt_valid_from::timestamp as valid_from,
    dbt_valid_to::timestamp as valid_to,
    (dbt_valid_to is null)::boolean as is_current
from {{ ref('customer_risk_profile_snapshot') }}
