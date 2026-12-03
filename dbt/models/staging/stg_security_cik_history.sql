select
    security_id,
    cik,
    valid_from,
    valid_to
from {{ source('silver', 'security_cik_history') }}
