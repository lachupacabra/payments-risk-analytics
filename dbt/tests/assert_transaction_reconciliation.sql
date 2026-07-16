{{ config(group='risk_analytics') }}

with counts as (
    select
        (select count(*) from {{ ref('stg_transactions') }}) as silver_count,
        (select count(*) from {{ ref('fct_transactions') }}) as gold_count
)

select * from counts where silver_count != gold_count
