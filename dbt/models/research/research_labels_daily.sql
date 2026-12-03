-- Forward returns: the labels a model is trained to predict.
-- Kept in their own table so they can never leak into the feature table by accident.
--
-- fwd_ret_21d is the total return from trade_date's close to the close 21
-- trading days later, from my adjusted prices. If the security stops trading
-- inside the window, the return runs to its last price and the flag says so.
-- Free data has no delisting returns (what holders finally received), so
-- this understates the loss for bankruptcies. docs/findings.md discusses it.

with prices as (
    select
        security_id,
        trade_date,
        adj_close
    from {{ ref('fct_prices_daily') }}
),

securities as (
    select
        security_id,
        last_price_date
    from {{ ref('dim_security') }}
),

data_end as (
    select max(trade_date) as last_trade_date from {{ ref('dim_trading_calendar') }}
),

forward_prices as (
    select
        security_id,
        trade_date,
        adj_close,
        lead(adj_close, 21) over by_date as adj_close_21d_later,
        last_value(adj_close) over next_21 as last_adj_close_in_window,
        count(*) over next_21 - 1 as days_in_window
    from prices
    window
        by_date as (partition by security_id order by trade_date),
        next_21 as (
            partition by security_id order by trade_date
            rows between current row and 21 following
        )
)

select
    f.security_id,
    f.trade_date,
    case
        when f.days_in_window = 21
            then f.adj_close_21d_later / f.adj_close - 1
        when s.last_price_date < d.last_trade_date
            then f.last_adj_close_in_window / f.adj_close - 1
    end as fwd_ret_21d,
    f.days_in_window < 21 and s.last_price_date < d.last_trade_date as fwd_ret_21d_hits_delisting
from forward_prices as f
inner join securities as s on f.security_id = s.security_id
cross join data_end as d
