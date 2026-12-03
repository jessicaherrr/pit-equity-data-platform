select
    security_id,
    ex_date,
    action_type,
    value,
    prev_close,
    price_factor
from {{ source('silver', 'corporate_actions') }}
