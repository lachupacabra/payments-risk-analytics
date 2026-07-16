{% macro hash_customer_id(column_name) -%}
sha256(
    '{{ env_var("RISK_CUSTOMER_HASH_SALT", "local-demo-only-change-in-production") | replace("'", "''") }}'
    || '|'
    || cast({{ column_name }} as varchar)
)
{%- endmacro %}
