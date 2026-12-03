-- Daily microstructure features. Built from SYNTHETIC ticks: the daily open,
-- high, low, close and volume match the real bar, everything inside the day
-- is generated. is_synthetic is always true and stays on the row on purpose.

select
    security_id,
    symbol,
    trade_date,
    open,
    high,
    low,
    close,
    volume,
    vwap,
    trade_count,
    realized_vol,
    realized_vol_annualized,
    avg_spread_bps,
    buy_volume,
    sell_volume,
    order_imbalance,
    late_report_count,
    rejected_duplicate,
    rejected_non_positive_price,
    rejected_non_positive_size,
    rejected_outside_regular_session,
    rejected_price_outlier,
    is_synthetic
from {{ ref('stg_microstructure_daily') }}
