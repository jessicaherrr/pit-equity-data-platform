-- SYNTHETIC tick cleaning: rows per reason code across all days.

select
    stream,
    reason_code,
    sum(row_count) as row_count,
    sum(volume) as volume
from {{ ref('stg_tick_quality') }}
group by stream, reason_code
