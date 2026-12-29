{% macro classify_movements(movements, overrides, rules, categories) %}
with movements as (select * from {{ movements }}),
candidates as (
  select distinct m.movement_id, r.category, r.subcategory, r.priority
  from movements m
  join {{ rules }} r
    on (r.platform_name is null or r.platform_name = m.platform_name)
   and (r.source_description is null or r.source_description = m.description)
   and case when r.priority = 10
            then r.source_category = trim(replace(m.category, chr(160), ' '))
            when r.priority = 30 then r.source_category is not distinct from m.category
            else true end
  qualify r.priority = max(r.priority) over (partition by m.movement_id)
), winners as (
  select movement_id, count(*) > 1 as conflict,
         min(category) as category, min(subcategory) as subcategory
  from candidates group by movement_id
), resolved as (
  select m.* exclude (category, description),
         case when o.movement_id is not null then o.category
              when w.conflict then 'Uncategorized'
              else coalesce(w.category, nullif(trim(m.category), ''), 'Uncategorized') end as category,
         case when o.movement_id is not null then o.subcategory
              when not w.conflict then w.subcategory end as subcategory,
         coalesce(o.description, m.description) as description, o.comment,
         o.movement_id is not null as is_override, o.expense_type,
         o.movement_id is null and coalesce(w.conflict, false) as needs_review
  from movements m
  left join {{ overrides }} o using (movement_id)
  left join winners w using (movement_id)
)
select t.* exclude (expense_type),
       case when t.is_override then t.expense_type
            when not t.needs_review then d.default_expense_type end as expense_type
from resolved t
left join {{ categories }} d
  on d.category = t.category and d.subcategory is not distinct from t.subcategory
{% endmacro %}
