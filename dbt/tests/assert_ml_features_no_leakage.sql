{{ config(group='risk_analytics') }}

select column_name
from information_schema.columns
where table_schema = 'gold'
  and table_name = 'mart_ml_features'
  and lower(column_name) in (
      'is_fraud', 'is_source_flagged_fraud',
      'origin_opening_balance', 'origin_closing_balance',
      'destination_opening_balance', 'destination_closing_balance'
  )
