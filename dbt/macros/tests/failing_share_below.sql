{#
  Passes while the share of rows matching `failing` stays at or below `max_share`.
  Used where a few exceptions are expected in real data but a large number
  means something is broken (vendor adjustment disagreements, trading-day gaps).
#}
{% test failing_share_below(model, failing, max_share, where='true') %}

with counts as (
    select
        count(*) filter (where {{ failing }}) as failing_rows,
        count(*) as total_rows
    from {{ model }}
    where {{ where }}
)

select
    failing_rows,
    total_rows,
    failing_rows / total_rows as failing_share
from counts
where total_rows > 0 and failing_rows / total_rows > {{ max_share }}

{% endtest %}
