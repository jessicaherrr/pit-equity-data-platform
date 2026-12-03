-- Features that only need the security's own price history. Row offsets count
-- trading days, which is safe because a dbt test checks for gaps in the series.
-- Everything here uses prices up to and including trade_date's close.

with prices as (
    select
        security_id,
        trade_date,
        ticker_as_of,
        close,
        adj_close,
        ret_1d,
        volume,
        cum_split_factor
    from {{ ref('fct_prices_daily') }}
)

select
    security_id,
    trade_date,
    ticker_as_of,
    close,
    adj_close,
    cum_split_factor,
    -- 12-month return skipping the most recent month (Jegadeesh-Titman momentum).
    lag(adj_close, 21) over by_date / lag(adj_close, 252) over by_date - 1 as mom_12_1,
    -- Negative of the last month's return: high values are expected to bounce back.
    -(adj_close / lag(adj_close, 21) over by_date - 1) as reversal_1m,
    case
        when count(ret_1d) over last_60 = 60
            then stddev_samp(ret_1d) over last_60 * sqrt(252)
    end as vol_60d,
    avg(close * volume) over last_20 as dollar_volume_20d
from prices
window
    by_date as (partition by security_id order by trade_date),
    last_60 as (
        partition by security_id order by trade_date
        rows between 59 preceding and current row
    ),
    last_20 as (
        partition by security_id order by trade_date
        rows between 19 preceding and current row
    )
