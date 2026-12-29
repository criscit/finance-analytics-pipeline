-- One missing label must not suppress a unanimous type for the next movement.
with reviewed as (
  select category, subcategory, min(expense_type) as expected_type
  from {{ ref('transaction_overrides') }}
  where coalesce(trim(subcategory), '') not in ('', 'NONE')
    and coalesce(trim(expense_type), '') not in ('', 'NONE')
  group by category, subcategory
  having count(distinct expense_type) = 1
)
select category, subcategory
from {{ ref('dim_transaction_category') }}
full join reviewed using (category, subcategory)
where default_expense_type is distinct from
      case when category = 'Income' then 'Wealth'
           when category = 'Crypto' and subcategory = 'Yield' then 'Wealth'
           when category = 'Grocery' and subcategory = 'Supermarket' then 'Needs'
           else expected_type end
