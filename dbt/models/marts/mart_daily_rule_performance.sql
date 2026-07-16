{{ config(contract={"enforced": true}) }}

select
    alerts.alert_date,
    alerts.rule_code,
    count(*)::bigint as alert_count,
    count(*) filter (where alerts.is_fraud)::bigint as true_positive_count,
    count(*) filter (where not alerts.is_fraud)::bigint as false_positive_count,
    {{ safe_divide('count(*) filter (where alerts.is_fraud)', 'count(*)') }} as precision
from {{ ref('fct_risk_alerts') }} as alerts
group by alerts.alert_date, alerts.rule_code
