{{ config(materialized='view', tags=['reporting']) }}

select transacted_at, platform_name,
       {% for field in ['expense_type', 'category', 'subcategory'] %}
       case when {{ field }} is null or lower(trim({{ field }})) in ('', 'uncategorized')
            then 'NONE' else {{ field }} end as {{ field }},
       {% endfor %}
       description, amount_rub, amount_usd, comment, movement_id
from {{ ref('mart_classified_transactions') }}
