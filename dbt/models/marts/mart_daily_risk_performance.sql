{{ config(contract={"enforced": true}) }}

with classified as (
    select
        event_date,
        amount,
        is_fraud,
        triggered_rule_count > 0 as has_alert
    from {{ ref('fct_transactions') }}
)

select
    event_date,
    count(*)::bigint as transaction_count,
    sum(amount)::double as gross_payment_volume,
    count(*) filter (where is_fraud)::bigint as fraud_transaction_count,
    sum(amount) filter (where is_fraud)::double as fraud_loss,
    count(*) filter (where has_alert)::bigint as alert_transaction_count,
    count(*) filter (where is_fraud and has_alert)::bigint as true_positive_count,
    count(*) filter (where not is_fraud and has_alert)::bigint as false_positive_count,
    count(*) filter (where is_fraud and not has_alert)::bigint as false_negative_count,
    sum(amount) filter (where is_fraud and has_alert)::double as detected_fraud_loss,
    {{ safe_divide('count(*) filter (where is_fraud)', 'count(*)') }} as fraud_rate,
    {{ safe_divide('count(*) filter (where has_alert)', 'count(*)') }} as alert_rate,
    {{ safe_divide('count(*) filter (where is_fraud and has_alert)', 'count(*) filter (where has_alert)') }}
        as precision,
    {{ safe_divide('count(*) filter (where is_fraud and has_alert)', 'count(*) filter (where is_fraud)') }}
        as recall,
    {{ safe_divide('count(*) filter (where not is_fraud and has_alert)', 'count(*) filter (where not is_fraud)') }}
        as false_positive_rate
from classified
group by event_date
