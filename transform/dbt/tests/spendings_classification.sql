select movement_id from {{ ref('imart_bind_transactions') }}
where nullif(trim(expense_type), '') is null
   or nullif(trim(category), '') is null
   or nullif(trim(subcategory), '') is null
