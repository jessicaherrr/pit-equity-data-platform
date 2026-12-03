{#
  Builds a research feature table from a fundamentals timeline and a macro timeline.

  research_features_daily and research_features_naive_daily both call this
  macro. The feature formulas are therefore identical, and the only difference
  between the two tables is which timelines they are given: the point-in-time
  ones, or the naive ones keyed by period end with restated values. That keeps
  the leakage demo honest: it measures look-ahead and nothing else.

  Both timelines have one row per (key, as_of): the value someone would call
  "latest" from as_of onward, and source_known_date, the day it really became
  public. Every *_known_date lineage column comes from source_known_date.
#}
{% macro feature_table(fundamentals_timeline, macro_timeline) %}

with prices as (
    select * from {{ ref('int_price_features') }}
),

timeline as (
    select * from {{ fundamentals_timeline }}
),

equity as (
    select * from timeline where metric = 'total_equity'
),

net_income as (
    select * from timeline where metric = 'net_income'
),

assets as (
    select * from timeline where metric = 'total_assets'
),

shares as (
    select * from timeline where metric = 'shares_outstanding'
),

with_fundamentals as (
    select
        p.*,
        eq.value as total_equity,
        eq.source_known_date as equity_known_date,
        eq.source_accession as equity_accession,
        ni.value as net_income_annual,
        ni.source_known_date as net_income_known_date,
        ni.source_accession as net_income_accession,
        ni.year_ago_value as net_income_annual_year_ago,
        ni.year_ago_known_date as net_income_year_ago_known_date,
        a.value as total_assets,
        a.source_known_date as assets_known_date,
        a.source_accession as assets_accession,
        a.year_ago_value as total_assets_year_ago,
        a.year_ago_known_date as assets_year_ago_known_date,
        sh.value as shares_reported,
        sh.period_end as shares_as_of,
        sh.source_known_date as shares_known_date,
        sh.source_accession as shares_accession
    from prices as p
    asof left join equity as eq
        on p.security_id = eq.security_id and p.trade_date >= eq.as_of
    asof left join net_income as ni
        on p.security_id = ni.security_id and p.trade_date >= ni.as_of
    asof left join assets as a
        on p.security_id = a.security_id and p.trade_date >= a.as_of
    asof left join shares as sh
        on p.security_id = sh.security_id and p.trade_date >= sh.as_of
),

split_history as (
    select security_id, trade_date, cum_split_factor
    from {{ ref('fct_prices_daily') }}
),

with_market_cap as (
    -- A share count reported before a split is on the old basis. Scale it by
    -- the splits between the count's date and trade_date, or market cap is off
    -- by the split ratio until the next filing.
    select
        f.*,
        f.close
        * f.shares_reported
        * f.cum_split_factor
        / coalesce(s.cum_split_factor, 1.0) as market_cap
    from with_fundamentals as f
    asof left join split_history as s
        on f.security_id = s.security_id and f.shares_as_of >= s.trade_date
),

calendar as (
    select trade_date from {{ ref('dim_trading_calendar') }}
),

macro_timeline as (
    select * from {{ macro_timeline }}
),

dgs10 as (
    select * from macro_timeline where series_id = 'DGS10'
),

dgs2 as (
    select * from macro_timeline where series_id = 'DGS2'
),

cpi as (
    select * from macro_timeline where series_id = 'CPIAUCSL'
),

fed_funds as (
    select * from macro_timeline where series_id = 'FEDFUNDS'
),

macro as (
    select
        c.trade_date,
        t10.value - t2.value as yield_curve_slope,
        cpi.yoy_change as cpi_yoy,
        ff.value as fed_funds_rate,
        t10.source_known_date as dgs10_known_date,
        t2.source_known_date as dgs2_known_date,
        cpi.source_known_date as cpi_known_date,
        cpi.year_ago_known_date as cpi_year_ago_known_date,
        ff.source_known_date as fed_funds_known_date
    from calendar as c
    asof left join dgs10 as t10 on c.trade_date >= t10.as_of
    asof left join dgs2 as t2 on c.trade_date >= t2.as_of
    asof left join cpi on c.trade_date >= cpi.as_of
    asof left join fed_funds as ff on c.trade_date >= ff.as_of
),

microstructure as (
    select * from {{ ref('fct_microstructure_daily') }}
)

select
    f.security_id,
    f.trade_date,
    f.ticker_as_of,
    f.close,
    f.adj_close,
    f.market_cap,
    f.dollar_volume_20d,

    -- price features
    f.mom_12_1,
    f.reversal_1m,
    f.vol_60d,

    -- fundamental features
    f.total_equity / nullif(f.market_cap, 0) as book_to_market,
    f.net_income_annual / nullif(f.market_cap, 0) as earnings_yield,
    f.total_assets / nullif(f.total_assets_year_ago, 0) - 1 as asset_growth,
    f.net_income_annual / nullif(f.total_assets, 0) as roa,
    -- Change in annual net income, scaled by assets: a simple earnings-surprise
    -- measure, and the feature most exposed to look-ahead, because prices move
    -- on the day the new number becomes public.
    (f.net_income_annual - f.net_income_annual_year_ago)
    / nullif(f.total_assets, 0) as earnings_change,

    -- microstructure features (synthetic ticks; null on days without ticks)
    m.avg_spread_bps as spread_bps,
    m.order_imbalance,
    m.realized_vol_annualized as realized_vol_intraday,
    m.trade_count,

    -- macro regime features (the same for every security on a date)
    macro.yield_curve_slope,
    macro.cpi_yoy,
    macro.fed_funds_rate,

    -- lineage: the day each source value became public
    f.equity_known_date,
    f.net_income_known_date,
    f.assets_known_date,
    f.assets_year_ago_known_date,
    f.net_income_year_ago_known_date,
    f.shares_known_date,
    f.equity_accession,
    f.net_income_accession,
    f.assets_accession,
    f.shares_accession,
    macro.dgs10_known_date,
    macro.dgs2_known_date,
    macro.cpi_known_date,
    macro.cpi_year_ago_known_date,
    macro.fed_funds_known_date,
    -- Tick features come from that day's own ticks, known at the close.
    case when m.security_id is not null then f.trade_date end as microstructure_known_date
from with_market_cap as f
left join macro on f.trade_date = macro.trade_date
left join microstructure as m
    on f.security_id = m.security_id and f.trade_date = m.trade_date

{% endmacro %}
