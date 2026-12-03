-- One row per security per trading day. Raw prices, my split/dividend
-- adjustment and the vendor's adjustment side by side, so the reconciliation
-- tests can compare them row by row.
--
-- Two comparisons. Levels (adj_vs_vendor_rel_diff): a corporate action one side
-- missed shifts every adjusted price before it, so one event shows up on
-- hundreds of rows. Daily returns (ret_vs_vendor_diff): the same event shows
-- up on exactly one row, its ex-date. The error test uses returns; the level
-- comparison only warns.

with prices as (
    select * from {{ ref('stg_prices_daily') }}
),

tickers as (
    select * from {{ ref('dim_ticker_history') }}
),

prices_with_vendor_returns as (
    select
        *,
        vendor_adj_close
        / lag(vendor_adj_close) over (partition by security_id order by trade_date)
        - 1 as vendor_ret_1d
    from prices
)

select
    p.security_id,
    p.trade_date,
    t.ticker as ticker_as_of,
    p.open,
    p.high,
    p.low,
    p.close,
    p.volume,
    p.close * p.volume as dollar_volume,
    p.div_cash,
    p.split_factor,
    p.cum_split_factor,
    p.adj_factor,
    p.adj_open,
    p.adj_high,
    p.adj_low,
    p.adj_close,
    p.ret_1d,
    p.vendor_adj_factor,
    p.vendor_adj_close,
    p.adj_vs_vendor_rel_diff,
    p.vendor_ret_1d,
    p.ret_1d - p.vendor_ret_1d as ret_vs_vendor_diff
from prices_with_vendor_returns as p
left join tickers as t
    on
        p.security_id = t.security_id
        and p.trade_date >= t.valid_from
        and p.trade_date < t.valid_to
