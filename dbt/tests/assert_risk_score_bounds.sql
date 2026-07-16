{{ config(group='risk_analytics') }}

select *
from {{ ref('fct_transactions') }}
where risk_score < 0 or risk_score > 100
