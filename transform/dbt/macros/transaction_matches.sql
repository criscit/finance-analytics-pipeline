{% macro match_description(value) -%}
lower(trim(regexp_replace(replace({{ value }}, chr(160), ' '), '\s+', ' ', 'g')))
{%- endmacro %}

{% macro movement_direction(amount) -%}
case when {{ amount }} < 0 then 'debit' when {{ amount }} > 0 then 'credit' else 'neutral' end
{%- endmacro %}

{% macro transaction_matches(movements, overrides, rules, patterns) %}
with inputs as (
  select m.movement_id, m.transacted_at::date as movement_date, m.platform_name,
         {{ match_description('m.description') }} as normalized,
         {{ movement_direction('m.amount_currency') }} as direction
  from {{ movements }} m
  left join {{ overrides }} o using (movement_id)
  where o.movement_id is null or o.description is not distinct from o.source_description
), descriptions as (
  select distinct platform_name, normalized, direction from inputs
  semi join {{ rules }} using (platform_name)
), hits as (
  select d.*, r.rule_id
  from descriptions d
  join {{ rules }} r on r.platform_name = d.platform_name and r.pattern = d.normalized
    and r.match_type = 'exact' and r.direction in ('any', d.direction)
  {% for rule_id, platform, direction, pattern in patterns %}
  union all
  select d.*, '{{ dbt.escape_single_quotes(rule_id) }}' as rule_id
  from descriptions d
  where d.platform_name = '{{ dbt.escape_single_quotes(platform) }}'
    and '{{ dbt.escape_single_quotes(direction) }}' in ('any', d.direction)
    and regexp_matches(d.normalized, '{{ dbt.escape_single_quotes(pattern) }}')
  {% endfor %}
)
select i.movement_id, h.rule_id, r.priority, r.is_active and i.movement_date >= r.valid_from as eligible,
       r.expense_type, r.category, r.subcategory, r.display_description
from inputs i
join hits h using (platform_name, normalized, direction)
join {{ rules }} r using (rule_id)
{% endmacro %}

{% macro resolve_transaction_matches(matches) %}
select movement_id,
       {% for field in ['expense_type','category','subcategory','display_description'] %}
       case when count(distinct ({{ field }} is null, {{ field }})) = 1
            then max({{ field }}) end as {{ field }},
       {% endfor %}
       count(distinct (expense_type, category, subcategory, display_description)) > 1 as needs_review
from (
  select * from {{ matches }} where eligible
  qualify priority = max(priority) over (partition by movement_id)
) winners
group by movement_id
{% endmacro %}
