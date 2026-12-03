-- Every published value of every macro observation (ALFRED vintages).
-- valid_from is the day the value was published; valid_to is the day it was
-- replaced by a revision (half-open, 9999-12-31 while current).

select
    series_id,
    observation_date,
    value,
    valid_from,
    valid_to,
    release_number,
    is_first_release,
    valid_to = date '9999-12-31' as is_current_vintage,
    title,
    frequency,
    units
from {{ ref('stg_macro_vintages') }}
