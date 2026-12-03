select
    series_id,
    observation_date,
    valid_from,
    valid_to,
    value,
    release_number,
    is_first_release,
    title,
    frequency,
    units
from {{ source('silver', 'macro_vintages') }}
