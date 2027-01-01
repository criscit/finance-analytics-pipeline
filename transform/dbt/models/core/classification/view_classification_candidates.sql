{{ config(materialized='view', tags=['reporting']) }}

-- Only suggest a pattern when reviewed examples agree. Never promote it automatically.
with samples as (
  select m.platform_name, {{ movement_direction('m.amount_currency') }} as direction,
         {{ match_description('m.description') }} as normalized,
         o.movement_id is not null as reviewed, o.expense_type, o.category, o.subcategory
  from {{ ref('mart_native_movements') }} m
  left join {{ ref('transaction_overrides') }} o using (movement_id)
), merchants as (
  select *, regexp_replace(
    regexp_replace(normalized, '^.* торговая точка другого банка ', ''),
    ' purchase$', ''
  ) as merchant
  from samples
), grouped as (
  select *, regexp_replace(merchant, ' [a-z]+[0-9][a-z0-9]*$', '') as stem
  from merchants
)
select platform_name, direction, stem,
       '(^| )' || regexp_escape(stem) ||
       case when bool_or(stem <> merchant) then '( [a-z]+[0-9][a-z0-9]*)?' else '' end ||
       '( purchase)?$' as suggested_pattern,
       count(*) as movements, count(distinct normalized) as variants,
       countif(reviewed) as reviewed_count, countif(not reviewed) as unreviewed_count,
       max(expense_type) as expense_type, max(category) as category, max(subcategory) as subcategory
from grouped
where length(stem) >= 3
group by platform_name, direction, stem
having count(distinct normalized) > 1 and countif(reviewed) >= 2
   and count(distinct (expense_type, category, subcategory)) filter (where reviewed) = 1
   and max(expense_type) is not null and max(category) is not null
