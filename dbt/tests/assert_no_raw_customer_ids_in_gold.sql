{{ config(group='risk_analytics') }}

select table_name, column_name
from information_schema.columns
where table_schema = 'gold'
  and lower(column_name) in (
      'nameorig', 'namedest', 'origin_customer_id', 'destination_customer_id'
  )
