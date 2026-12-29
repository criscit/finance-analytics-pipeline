-- Blank or conflicting types prevent inference for new movements.
select category, subcategory,
       case when count(expense_type) = count(*) and count(distinct expense_type) = 1
            then min(expense_type) end as default_expense_type
from {{ ref('transaction_overrides') }}
group by category, subcategory
