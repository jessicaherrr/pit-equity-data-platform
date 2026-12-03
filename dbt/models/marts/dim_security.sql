-- One row per security. security_id is stable: it does not change when the
-- company renames its ticker. Price coverage comes from the data, not the config.

with securities as (
    select * from {{ ref('stg_security_master') }}
),

price_coverage as (
    select
        security_id,
        min(trade_date) as first_price_date,
        max(trade_date) as last_price_date,
        count(*) as price_days
    from {{ ref('stg_prices_daily') }}
    group by security_id
),

fundamental_coverage as (
    select
        security_id,
        min(known_date) as first_fundamental_date,
        count(distinct accession) as filings
    from {{ ref('stg_fundamentals_pit') }}
    group by security_id
)

select
    s.security_id,
    s.ticker as current_ticker,
    s.tiingo_ticker,
    s.cik,
    s.company_name,
    s.sic,
    s.sic_description,
    s.config_status,
    s.delisting_reason,
    s.is_delisted,
    s.is_otc,
    s.coverage_status,
    s.coverage_detail,
    s.listing_exchange,
    s.listing_start,
    s.listing_end,
    p.first_price_date,
    p.last_price_date,
    coalesce(p.price_days, 0) as price_days,
    f.first_fundamental_date,
    coalesce(f.filings, 0) as filings_with_fundamentals,
    p.security_id is not null as has_prices,
    -- Config says active but the data says the listing ended (or the reverse).
    (s.config_status = 'delisted') != s.is_delisted as status_mismatch
from securities as s
left join price_coverage as p on s.security_id = p.security_id
left join fundamental_coverage as f on s.security_id = f.security_id
