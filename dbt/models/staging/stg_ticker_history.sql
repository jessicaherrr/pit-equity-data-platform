select
    security_id,
    ticker,
    valid_from,
    valid_to,
    source
from {{ source('silver', 'ticker_history') }}
