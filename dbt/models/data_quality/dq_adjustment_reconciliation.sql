-- My split/dividend-adjusted prices against the vendor's, one row per security.
--
-- level_outlier_rows: days where the adjusted closes differ by more than
-- var('adjustment_tolerance'). A run of them before some date means one side
-- missed a corporate action on that date.
-- return_mismatch_dates: the days where the daily adjusted returns differ,
-- i.e. the corporate action dates themselves. Those are what to look up.

with prices as (
    select
        security_id,
        trade_date,
        adj_vs_vendor_rel_diff,
        abs(adj_vs_vendor_rel_diff) > {{ var('adjustment_tolerance') }} as is_level_outlier,
        abs(ret_vs_vendor_diff) > {{ var('adjustment_tolerance') }} as is_return_mismatch
    from {{ ref('fct_prices_daily') }}
)

select
    security_id,
    count(*) as price_rows,
    count(*) filter (where is_level_outlier) as level_outlier_rows,
    max(abs(adj_vs_vendor_rel_diff)) as max_abs_rel_diff,
    min(trade_date) filter (where is_level_outlier) as first_level_outlier_date,
    max(trade_date) filter (where is_level_outlier) as last_level_outlier_date,
    count(*) filter (where is_return_mismatch) as return_mismatch_rows,
    list(trade_date order by trade_date) filter (where is_return_mismatch) as return_mismatch_dates
from prices
group by security_id
