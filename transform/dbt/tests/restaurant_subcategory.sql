select movement_id from {{ ref('imart_bind_transactions') }}
where subcategory = 'Restaurants'
