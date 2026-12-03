-- Trading days, derived from the price data itself.
-- A date is a trading day if at least half of the securities listed at that
-- time have a price on it. That rules out the odd vendor row on a holiday
-- without needing an exchange calendar library.

with prices as (
    select
        security_id,
        trade_date
    from {{ ref('stg_prices_daily') }}
),

listing_spans as (
    select
        security_id,
        min(trade_date) as first_date,
        max(trade_date) as last_date
    from prices
    group by security_id
),

priced_per_date as (
    select
        trade_date,
        count(*) as priced
    from prices
    group by trade_date
),

listed_per_date as (
    select
        d.trade_date,
        count(*) as listed
    from priced_per_date as d
    inner join listing_spans as s
        on d.trade_date between s.first_date and s.last_date
    group by d.trade_date
),

trading_days as (
    select d.trade_date
    from priced_per_date as d
    inner join listed_per_date as l on d.trade_date = l.trade_date
    where d.priced >= 0.5 * l.listed
)

select
    trade_date,
    row_number() over (order by trade_date) as trading_day_index,
    lag(trade_date) over (order by trade_date) as prev_trade_date,
    lead(trade_date) over (order by trade_date) as next_trade_date,
    -- Last trading day of the month: the monthly rebalance date in the research layer.
    trade_date = max(trade_date) over (
        partition by year(trade_date), month(trade_date)
    ) as is_month_end
from trading_days
