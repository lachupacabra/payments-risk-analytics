select
    date_day::date as date_day,
    year(date_day)::integer as calendar_year,
    quarter(date_day)::integer as calendar_quarter,
    month(date_day)::integer as calendar_month,
    day(date_day)::integer as day_of_month,
    dayofweek(date_day)::integer as day_of_week,
    strftime(date_day, '%A')::varchar as day_name,
    (dayofweek(date_day) in (0, 6))::boolean as is_weekend
from generate_series(
    (select min(event_date)::timestamp from {{ ref('stg_transactions') }}),
    (select max(event_date)::timestamp from {{ ref('stg_transactions') }}),
    interval '1 day'
) as dates(date_day)
