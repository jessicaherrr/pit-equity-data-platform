-- What a researcher would have called "the latest number" for each security and
-- metric, on every date that knowledge changed. Grain: (security_id, metric, as_of).
--
-- Two rules, both point-in-time:
--   1. the latest period is the newest period_end among versions known by as_of
--   2. its value is the newest version of that period known by as_of
-- Rule 1 matters because one filing reports several periods: a 10-K/A that
-- restates FY2019 is the most recent filing, but FY2020 is still the latest period.
--
-- Flows (revenue, net income, operating cash flow) use annual figures only, so
-- a number is always a full fiscal year. Balances use any 10-Q or 10-K.

with versions as (
    select
        security_id,
        metric,
        period_end,
        value,
        known_date,
        accession
    from {{ ref('fct_fundamentals_pit') }}
    where
        (
            metric in ('revenue', 'net_income', 'operating_cash_flow')
            and period_type = 'annual'
        )
        or (
            metric in ('total_assets', 'total_equity', 'shares_outstanding')
            and period_type = 'instant'
        )
),

knowledge_changes as (
    -- The range frame includes every version that became known on the same day.
    select distinct
        security_id,
        metric,
        known_date as as_of,
        max(period_end) over (
            partition by security_id, metric
            order by known_date
            range between unbounded preceding and current row
        ) as latest_period_end
    from versions
),

current_values as (
    select
        k.security_id,
        k.metric,
        k.as_of,
        k.latest_period_end as period_end,
        v.value,
        v.known_date as source_known_date,
        v.accession as source_accession
    from knowledge_changes as k
    asof inner join versions as v
        on
            k.security_id = v.security_id
            and k.metric = v.metric
            and k.latest_period_end = v.period_end
            and k.as_of >= v.known_date
),

year_ago_values as (
    -- The same metric about one year earlier, as known on as_of. Used for growth.
    select
        c.security_id,
        c.metric,
        c.as_of,
        v.value as year_ago_value,
        v.period_end as year_ago_period_end,
        v.known_date as year_ago_known_date
    from current_values as c
    inner join versions as v
        on
            c.security_id = v.security_id
            and c.metric = v.metric
            and v.period_end
            between c.period_end - interval 380 day and c.period_end - interval 350 day
            and c.as_of >= v.known_date
    qualify row_number() over (
        partition by c.security_id, c.metric, c.as_of
        order by v.period_end desc, v.known_date desc
    ) = 1
)

select
    c.security_id,
    c.metric,
    c.as_of,
    c.period_end,
    c.value,
    c.source_known_date,
    c.source_accession,
    y.year_ago_value,
    y.year_ago_period_end,
    y.year_ago_known_date
from current_values as c
left join year_ago_values as y
    on
        c.security_id = y.security_id
        and c.metric = y.metric
        and c.as_of = y.as_of
