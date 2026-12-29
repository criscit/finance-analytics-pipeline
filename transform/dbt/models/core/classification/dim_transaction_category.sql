-- Infer only from reviewed types. Unknown subcategories can mix unrelated purchases.
with labels as (
  select category, subcategory, nullif(nullif(trim(expense_type), ''), 'NONE') as expense_type
  from {{ ref('transaction_overrides') }}
)
select category, subcategory,
       case when category = 'Income' then 'Wealth'
            when category = 'Crypto' and subcategory = 'Yield' then 'Wealth'
            when category = 'Grocery' and subcategory = 'Supermarket' then 'Needs'
            when nullif(trim(subcategory), '') is not null and subcategory <> 'NONE'
                 and count(distinct expense_type) = 1
            then min(expense_type) end as default_expense_type
from labels
group by category, subcategory
