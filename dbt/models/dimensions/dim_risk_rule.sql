select
    rule_code::varchar as rule_code,
    rule_name::varchar as rule_name,
    weight::integer as weight,
    threshold_value::double as threshold_value,
    severity::varchar as severity,
    description::varchar as description
from {{ ref('risk_rules') }}
