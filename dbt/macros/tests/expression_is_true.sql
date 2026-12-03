{% test expression_is_true(model, expression, column_name=None, where='true') %}

select *
from {{ model }}
where ({{ where }}) and not ({{ expression }})

{% endtest %}
