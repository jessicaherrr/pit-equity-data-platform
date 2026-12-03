{#
  Within each `partition_by` group, half-open [valid_from, valid_to) windows
  must not overlap. With partition_by=security_id: a security has one ticker at
  a time. With partition_by=ticker: a ticker belongs to one security at a time.
#}
{% test no_overlapping_windows(model, partition_by, valid_from='valid_from', valid_to='valid_to') %}

with ordered as (
    select
        {{ partition_by }} as partition_key,
        {{ valid_from }} as window_start,
        {{ valid_to }} as window_end,
        lead({{ valid_from }}) over (
            partition by {{ partition_by }} order by {{ valid_from }}, {{ valid_to }}
        ) as next_start
    from {{ model }}
)

select *
from ordered
where next_start < window_end

{% endtest %}
