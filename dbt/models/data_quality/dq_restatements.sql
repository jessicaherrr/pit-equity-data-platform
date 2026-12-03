-- How often reported numbers change after first publication, and by how much.
-- A period counts as restated if any later version differs from the first one.

with versions as (
    select * from {{ ref('fct_fundamentals_pit') }}
),

periods as (
    select
        metric,
        period_type,
        security_id,
        period_start,
        period_end,
        count(*) as versions,
        bool_or(is_restatement) as was_restated,
        max(abs(restatement_pct)) as max_abs_change
    from versions
    group by metric, period_type, security_id, period_start, period_end
)

select
    metric,
    period_type,
    count(*) as periods,
    count(*) filter (where versions > 1) as periods_reported_more_than_once,
    count(*) filter (where was_restated) as periods_restated,
    count(*) filter (where was_restated) / count(*) as restated_share,
    median(max_abs_change) filter (where was_restated) as median_abs_change_when_restated,
    quantile_cont(max_abs_change, 0.9) filter (where was_restated) as p90_abs_change_when_restated,
    max(max_abs_change) as max_abs_change
from periods
group by metric, period_type
