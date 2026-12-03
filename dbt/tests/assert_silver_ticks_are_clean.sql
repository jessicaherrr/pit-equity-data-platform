-- No crossed quotes and no non-positive prices or sizes may survive into silver.

select
    'trade' as tick_stream,
    symbol,
    trade_date,
    seq,
    'non-positive price or size' as problem
from {{ source('silver', 'trades_clean') }}
where price <= 0 or size <= 0

union all

select
    'quote' as tick_stream,
    symbol,
    trade_date,
    seq,
    'crossed or non-positive quote' as problem
from {{ source('silver', 'quotes_clean') }}
where bid > ask or bid <= 0 or ask <= 0
