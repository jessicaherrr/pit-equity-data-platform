{#
  LOOK-AHEAD CHECK. Fails if any row used a source value that became public
  after the row's as-of date. `column_name` holds the day the source value
  became known; `as_of` is the date the feature row is for.

  Every returned row is a feature computed with information from the future.
#}
{% test no_look_ahead(model, column_name, as_of) %}

select
    {{ as_of }} as as_of_date,
    {{ column_name }} as source_known_date,
    '{{ column_name }} is after {{ as_of }}: LOOK-AHEAD' as failure
from {{ model }}
where {{ column_name }} > {{ as_of }}

{% endtest %}
