select
    security_id,
    ticker,
    tiingo_ticker,
    cik,
    company_name,
    sic,
    sic_description,
    config_status,
    delisting_reason,
    coverage_status,
    coverage_detail,
    listing_exchange,
    listing_start,
    listing_end,
    is_delisted,
    is_otc
from {{ source('silver', 'security_master') }}
