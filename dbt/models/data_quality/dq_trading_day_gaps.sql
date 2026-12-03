-- Trading days with no price row, between each security's first and last price.

with calendar as (
    select trade_date from {{ ref('dim_trading_calendar') }}
),

spans as (
    select
        security_id,
        first_price_date,
        last_price_date
    from {{ ref('dim_security') }}
    where has_prices
),

expected as (
    select
        s.security_id,
        c.trade_date
    from spans as s
    inner join calendar as c
        on c.trade_date between s.first_price_date and s.last_price_date
),

prices as (
    select
        security_id,
        trade_date
    from {{ ref('fct_prices_daily') }}
)

select
    e.security_id,
    count(*) as expected_days,
    count(p.trade_date) as priced_days,
    count(*) - count(p.trade_date) as missing_days
from expected as e
left join prices as p
    on e.security_id = p.security_id and e.trade_date = p.trade_date
group by e.security_id
