-- The naive counterpart of int_macro_timeline, for the leakage demo only.
-- Today's revised value of each observation, treated as known on its
-- observation date. source_known_date keeps the real first publication date.

with vintages as (
    select
        series_id,
        observation_date,
        value,
        valid_from,
        is_current_vintage
    from {{ ref('fct_macro_vintages') }}
    where value is not null
),

current_values as (
    select
        series_id,
        observation_date,
        value
    from vintages
    where is_current_vintage
),

first_release as (
    select
        series_id,
        observation_date,
        min(valid_from) as first_known_date
    from vintages
    group by series_id, observation_date
),

naive_values as (
    select
        c.series_id,
        c.observation_date as as_of,
        c.observation_date,
        c.value,
        f.first_known_date as source_known_date
    from current_values as c
    inner join first_release as f
        on
            c.series_id = f.series_id
            and c.observation_date = f.observation_date
)

select
    c.series_id,
    c.as_of,
    c.observation_date,
    c.value,
    c.source_known_date,
    y.value as year_ago_value,
    y.source_known_date as year_ago_known_date,
    c.value / nullif(y.value, 0) - 1 as yoy_change
from naive_values as c
left join naive_values as y
    on
        c.series_id = y.series_id
        and y.observation_date = c.observation_date - interval 1 year
