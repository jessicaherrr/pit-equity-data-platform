-- Independent look-ahead check. The *_known_date columns could be wrong in the
-- same way the features are, so this ignores them: it takes each accession the
-- feature row used, looks up when that filing first became known in the
-- bitemporal fact table, and fails on any filing that was not public by trade_date.

with used as (
    select
        security_id,
        trade_date,
        equity_accession as accession
    from {{ ref('research_features_daily') }}
    union all
    select
        security_id,
        trade_date,
        net_income_accession
    from {{ ref('research_features_daily') }}
    union all
    select
        security_id,
        trade_date,
        assets_accession
    from {{ ref('research_features_daily') }}
    union all
    select
        security_id,
        trade_date,
        shares_accession
    from {{ ref('research_features_daily') }}
),

filing_known as (
    select
        accession,
        min(known_date) as known_date
    from {{ ref('fct_fundamentals_pit') }}
    group by accession
)

select
    u.security_id,
    u.trade_date,
    u.accession,
    f.known_date
from used as u
inner join filing_known as f on u.accession = f.accession
where f.known_date > u.trade_date
