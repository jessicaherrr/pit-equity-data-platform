-- The naive counterpart of int_fundamentals_timeline, for the leakage demo only.
-- Each period's latest restated value is treated as known on period_end.
-- source_known_date keeps the truth: the day the value used here first became
-- public. For a restated period that is the restatement's date, not the date
-- of the original filing.

with versions as (
    select
        security_id,
        metric,
        period_type,
        period_end,
        value,
        known_date,
        accession,
        valid_to,
        version_number,
        is_restatement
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

latest_versions as (
    select
        security_id,
        metric,
        period_end,
        value,
        accession
    from versions
    where valid_to = date '9999-12-31'
    -- A period can have two current versions if two filings were known the same day.
    qualify row_number() over (
        partition by security_id, metric, period_end order by known_date desc, accession desc
    ) = 1
),

value_first_known as (
    -- The current value was first published by the last version that changed
    -- the number: the latest restatement, or the original filing if none.
    select
        security_id,
        metric,
        period_end,
        max(known_date) filter (
            where version_number = 1 or is_restatement
        ) as value_known_date
    from versions
    group by security_id, metric, period_end
),

naive_values as (
    select
        v.security_id,
        v.metric,
        v.period_end as as_of,
        v.period_end,
        v.value,
        k.value_known_date as source_known_date,
        v.accession as source_accession
    from latest_versions as v
    inner join value_first_known as k
        on
            v.security_id = k.security_id
            and v.metric = k.metric
            and v.period_end = k.period_end
)

select
    c.security_id,
    c.metric,
    c.as_of,
    c.period_end,
    c.value,
    c.source_known_date,
    c.source_accession,
    y.value as year_ago_value,
    y.period_end as year_ago_period_end,
    y.source_known_date as year_ago_known_date
from naive_values as c
left join naive_values as y
    on
        c.security_id = y.security_id
        and c.metric = y.metric
        and y.period_end between c.period_end - interval 380 day and c.period_end - interval 350 day
qualify row_number() over (
    partition by c.security_id, c.metric, c.as_of order by y.period_end desc
) = 1
