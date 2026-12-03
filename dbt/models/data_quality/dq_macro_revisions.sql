-- How much macro numbers move between first release and today's vintage.

with vintages as (
    select * from {{ ref('fct_macro_vintages') }}
    where value is not null
),

first_and_latest as (
    select
        series_id,
        observation_date,
        max(value) filter (where is_first_release) as first_value,
        max(value) filter (where is_current_vintage) as current_value,
        count(*) as vintages
    from vintages
    group by series_id, observation_date
)

select
    series_id,
    count(*) as observations,
    count(*) filter (where vintages > 1) as observations_revised,
    avg(vintages) as avg_vintages_per_observation,
    median(abs(current_value / nullif(first_value, 0) - 1))
    filter (where vintages > 1) as median_abs_revision,
    max(abs(current_value / nullif(first_value, 0) - 1)) as max_abs_revision
from first_and_latest
group by series_id
