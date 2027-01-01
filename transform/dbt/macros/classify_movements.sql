{% macro classify_movements(movements, overrides, rules, categories, defaults, matches=none) %}
with explicit_labels as (
  {% if matches is not none %}
    {{ resolve_transaction_matches(matches) }}
  {% else %}
    select movement_id, expense_type, category, subcategory, description as display_description,
           false as needs_review from {{ overrides }} where false
  {% endif %}
), resolved as (
  select m.* exclude (category, description),
         case when o.movement_id is not null then o.category
              when e.movement_id is not null then coalesce(e.category, 'NONE')
              when r.description_key is not null then coalesce(r.category, 'NONE')
              else coalesce(s.category_new, nullif(trim(m.category), ''), 'NONE') end as category,
         case when o.movement_id is not null then o.subcategory
              when e.movement_id is not null then e.subcategory
              else r.subcategory end as subcategory,
         -- Matches exclude manually edited descriptions. Reviewed categories still win.
         coalesce(e.display_description, o.description, r.display_description, m.description) as description, o.comment,
         o.movement_id is not null as is_override, o.expense_type,
         coalesce(e.expense_type, r.expense_type) as matched_expense_type,
         e.movement_id is not null as explicit_match, r.priority,
         o.movement_id is null and coalesce(e.needs_review, r.needs_review, false) as needs_review
  from {{ movements }} m
  left join {{ overrides }} o using (movement_id)
  left join explicit_labels e on e.movement_id = m.movement_id
  left join {{ rules }} r
    on e.movement_id is null and r.platform_name = m.platform_name
   and r.description_key = {{ transaction_description_key('m.description') }}
  left join {{ defaults }} s
    on r.description_key is null and o.movement_id is null and e.movement_id is null
   and s.category_raw = trim(replace(m.category, chr(160), ' '))
)
select t.* exclude (expense_type, matched_expense_type, priority, explicit_match),
       case when t.is_override then t.expense_type
            when t.subcategory = 'Sugar' then 'Wants'
            when t.explicit_match or t.priority = 30 then t.matched_expense_type
            when not t.needs_review then d.default_expense_type end as expense_type
from resolved t
left join {{ categories }} d
  on d.category = t.category and d.subcategory is not distinct from t.subcategory
{% endmacro %}
