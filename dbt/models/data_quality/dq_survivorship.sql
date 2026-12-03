-- How much of the universe disappeared during the sample, and how much of
-- that the price source can still serve. One row per delisting reason, plus
-- a total row.

with securities as (
    select
        security_id,
        is_delisted,
        coalesce(delisting_reason, 'unknown') as delisting_reason,
        has_prices,
        coverage_status
    from {{ ref('dim_security') }}
),

by_reason as (
    select
        case when is_delisted then delisting_reason else 'still listed' end as category,
        count(*) as securities,
        count(*) filter (where has_prices) as with_prices,
        count(*) filter (where coverage_status = 'recycled') as lost_to_ticker_reuse,
        count(*) filter (where coverage_status = 'missing') as missing_at_source
    from securities
    group by category
),

total as (
    select
        'total' as category,
        count(*) as securities,
        count(*) filter (where has_prices) as with_prices,
        count(*) filter (where coverage_status = 'recycled') as lost_to_ticker_reuse,
        count(*) filter (where coverage_status = 'missing') as missing_at_source
    from securities
)

select
    category,
    securities,
    with_prices,
    lost_to_ticker_reuse,
    missing_at_source,
    securities / (select t.securities from total as t) as share_of_universe
from by_reason
union all
select
    category,
    securities,
    with_prices,
    lost_to_ticker_reuse,
    missing_at_source,
    1.0 as share_of_universe
from total
