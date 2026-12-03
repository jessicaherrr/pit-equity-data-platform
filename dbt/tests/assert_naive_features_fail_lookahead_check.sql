-- A test of the test. The naive feature table is built to leak, so the
-- look-ahead rule must flag it. If the naive table showed no violations, the
-- check would be toothless and this test fails.

with violations as (
    select count(*) as n
    from {{ ref('research_features_naive_daily') }}
    where
        equity_known_date > trade_date
        or net_income_known_date > trade_date
        or cpi_known_date > trade_date
)

select n
from violations
where n = 0
