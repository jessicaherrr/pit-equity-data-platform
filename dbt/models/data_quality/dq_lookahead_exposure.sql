-- How far ahead of the truth the naive feature table is, per input.
-- For each lineage column: the share of naive rows that used a value not yet
-- public on trade_date, and the median number of days it was early.

with naive as (
    select * from {{ ref('research_features_naive_daily') }}
),

{% set inputs = [
    'equity', 'net_income', 'net_income_year_ago', 'assets', 'shares', 'cpi', 'dgs10'
] %}

exposure as (
    {% for input in inputs %}
        select
            '{{ input }}' as feature_input,
            count(*) filter (where {{ input }}_known_date is not null) as rows_with_value,
            count(*) filter (where {{ input }}_known_date > trade_date) as rows_using_future_data,
            median(datediff('day', trade_date, {{ input }}_known_date))
            filter (where {{ input }}_known_date > trade_date) as median_days_early
        from naive
        {% if not loop.last %}union all{% endif %}
    {% endfor %}
)

select
    feature_input,
    rows_with_value,
    rows_using_future_data,
    rows_using_future_data / nullif(rows_with_value, 0) as share_using_future_data,
    median_days_early
from exposure
