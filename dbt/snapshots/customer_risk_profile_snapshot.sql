{% snapshot customer_risk_profile_snapshot %}
{{
    config(
      target_schema='snapshots',
      unique_key='customer_key',
      strategy='check',
      check_cols=['risk_tier', 'max_transaction_risk_score', 'alert_transaction_count'],
      invalidate_hard_deletes=True
    )
}}

select * from {{ ref('mart_customer_risk_profile') }}

{% endsnapshot %}
