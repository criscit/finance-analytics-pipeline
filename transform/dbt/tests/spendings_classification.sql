select movement_id from {{ ref('imart_bind_transactions') }}
where coalesce(lower(trim(expense_type)), '') in ('', 'uncategorized')
   or coalesce(lower(trim(category)), '') in ('', 'uncategorized')
   or coalesce(lower(trim(subcategory)), '') in ('', 'uncategorized')
