select
    transaction_type::varchar as transaction_type,
    transaction_type_name::varchar as transaction_type_name,
    is_money_movement::boolean as is_money_movement,
    is_merchant_payment::boolean as is_merchant_payment
from {{ ref('transaction_types') }}
