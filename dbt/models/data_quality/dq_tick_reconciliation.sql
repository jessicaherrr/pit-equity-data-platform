-- Daily bars rebuilt from SYNTHETIC ticks against the real daily bar.
-- The generator anchors each day to the real bar, so after cleaning the
-- volume and OHLC should match exactly; a mismatch means cleaning dropped a
-- good trade or kept a bad one.

with ticks as (
    select * from {{ ref('fct_microstructure_daily') }}
),

bars as (
    select * from {{ ref('fct_prices_daily') }}
)

select
    t.security_id,
    t.trade_date,
    t.volume as tick_volume,
    b.volume as vendor_volume,
    t.volume / b.volume - 1 as volume_rel_diff,
    t.open = b.open and t.high = b.high and t.low = b.low and t.close = b.close as ohlc_matches,
    t.trade_count,
    t.rejected_duplicate
    + t.rejected_non_positive_price
    + t.rejected_non_positive_size
    + t.rejected_outside_regular_session
    + t.rejected_price_outlier as rejected_trades
from ticks as t
inner join bars as b
    on t.security_id = b.security_id and t.trade_date = b.trade_date
