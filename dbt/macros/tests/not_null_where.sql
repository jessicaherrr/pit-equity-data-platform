{#
  `column_name` must be filled on every row where `condition` holds.
  Used so a feature can never dodge the look-ahead check by having no lineage.
#}
{% test not_null_where(model, column_name, condition) %}

select *
from {{ model }}
where ({{ condition }}) and {{ column_name }} is null

{% endtest %}
