-- Which ticker a security traded under, and when. Half-open windows:
-- valid_from <= day < valid_to. Use this to resolve any source keyed by ticker
-- as of a date, because tickers get renamed (FB -> META) and reissued (APC).

select
    security_id,
    ticker,
    valid_from,
    valid_to,
    valid_to = date '9999-12-31' as is_current,
    source
from {{ ref('stg_ticker_history') }}
