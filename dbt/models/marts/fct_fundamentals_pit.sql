-- Bitemporal fundamentals: one row per version of a reported number.
--   period_start / period_end   when the number was true (business time)
--   filed_at / known_date        when it became public (knowledge time)
--   valid_from / valid_to        the window in which this version was the latest
--                                known version of that period (half-open)
-- A restated number gets a new row; the old row's valid_to is closed. Nothing
-- is overwritten, so "what did we know on date D" is always answerable.

with versions as (
    select * from {{ ref('stg_fundamentals_pit') }}
)

select
    security_id,
    cik,
    metric,
    concept,
    unit,
    period_type,
    period_start,
    period_end,
    period_days,
    fiscal_year,
    fiscal_period,
    value,
    prior_value,
    is_restatement,
    case
        when is_restatement then value / nullif(prior_value, 0) - 1
    end as restatement_pct,
    version_number,
    accession,
    form,
    filed_date,
    accepted_at as filed_at,
    known_date,
    known_date_source,
    known_date as valid_from,
    coalesce(
        lead(known_date) over (
            partition by security_id, metric, period_type, period_start, period_end
            order by version_number
        ),
        date '9999-12-31'
    ) as valid_to,
    first_seen_at
from versions
