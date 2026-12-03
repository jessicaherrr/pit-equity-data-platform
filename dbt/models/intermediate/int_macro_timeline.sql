-- For each macro series: the newest observation and its value as known on
-- every date that a vintage was published. Grain: (series_id, as_of).
--
-- A revision republishes old observations, so "the vintage published most
-- recently" is not the same as "the newest observation". The newest
-- observation known by as_of is a running max over publication dates; its
-- value is the vintage of that observation in force on as_of.

with vintages as (
    select
        series_id,
        observation_date,
        value,
        valid_from,
        valid_to
    from {{ ref('fct_macro_vintages') }}
    where value is not null
),

knowledge_changes as (
    select distinct
        series_id,
        valid_from as as_of,
        max(observation_date) over (
            partition by series_id
            order by valid_from
            range between unbounded preceding and current row
        ) as latest_observation_date
    from vintages
),

current_values as (
    select
        k.series_id,
        k.as_of,
        k.latest_observation_date as observation_date,
        v.value,
        v.valid_from as source_known_date
    from knowledge_changes as k
    inner join vintages as v
        on
            k.series_id = v.series_id
            and k.latest_observation_date = v.observation_date
            and k.as_of >= v.valid_from
            and k.as_of < v.valid_to
),

year_ago_values as (
    -- The observation twelve months earlier, in the vintage in force on as_of.
    select
        c.series_id,
        c.as_of,
        v.value as year_ago_value,
        v.valid_from as year_ago_known_date
    from current_values as c
    inner join vintages as v
        on
            c.series_id = v.series_id
            and v.observation_date = c.observation_date - interval 1 year
            and c.as_of >= v.valid_from
            and c.as_of < v.valid_to
)

select
    c.series_id,
    c.as_of,
    c.observation_date,
    c.value,
    c.source_known_date,
    y.year_ago_value,
    y.year_ago_known_date,
    c.value / nullif(y.year_ago_value, 0) - 1 as yoy_change
from current_values as c
left join year_ago_values as y
    on
        c.series_id = y.series_id
        and c.as_of = y.as_of
