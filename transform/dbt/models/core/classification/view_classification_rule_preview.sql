{{ config(materialized='view', tags=['reporting']) }}

-- Include draft and historical hits, including rows with protected manual labels.
with hits as (
  select h.*, m.transacted_at, m.platform_name, m.description,
         count(*) over (partition by h.movement_id) as matching_rules,
         max(h.priority) filter (where h.eligible) over (partition by h.movement_id) as winning_priority,
         o.movement_id is not null as manual_labels,
         case when o.movement_id is not null then o.category
              when r.description_key is not null then coalesce(r.category, 'NONE')
              else coalesce(s.category_new, nullif(trim(m.category), ''), 'NONE') end as prior_category,
         case when o.movement_id is not null then o.subcategory else r.subcategory end as prior_subcategory,
         r.description_key is not null and o.movement_id is null as inferred_match,
         coalesce(o.description, r.display_description, m.description) as prior_description,
         count(*) over (partition by h.rule_id) as rule_hits
  from {{ ref('transaction_rule_matches') }} h
  join {{ ref('mart_native_movements') }} m using (movement_id)
  left join {{ ref('transaction_overrides') }} o on o.movement_id = h.movement_id
  left join {{ ref('transaction_rules') }} r
    on r.platform_name = m.platform_name
   and r.description_key = {{ transaction_description_key('m.description') }}
  left join {{ ref('seed_map_transaction_category') }} s
    on r.description_key is null and s.category_raw = trim(replace(m.category, chr(160), ' '))
)
select *, eligible and priority = winning_priority as selected,
       not manual_labels and (category, subcategory) is distinct from (prior_category, prior_subcategory) as changes_category,
       count(distinct (expense_type, category, subcategory, display_description))
         over (partition by movement_id, priority) > 1 as conflicting_labels
from hits
