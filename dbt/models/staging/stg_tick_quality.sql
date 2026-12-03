select
    trade_date,
    symbol,
    stream,
    coalesce(reason_code, 'clean') as reason_code,
    rows as row_count,
    volume
from {{ source('silver', 'tick_quality') }}
