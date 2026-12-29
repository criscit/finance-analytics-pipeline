{% macro t_invest_amount(field) %}
  ({{ field }}.units::decimal(26,9) + {{ field }}.nano::bigint * 0.000000001)
{% endmacro %}
