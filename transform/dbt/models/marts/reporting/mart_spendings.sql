{{ config(materialized='view', tags=['reporting']) }}

select transacted_at, platform_name,
       {% for field in ['expense_type', 'category', 'subcategory'] %}
       case when nullif(trim({{ field }}), '') is null then 'NONE' else {{ field }} end as {{ field }},
       {% endfor %}
       description, amount_rub, amount_usd, comment, movement_id
from {{ ref('mart_classified_transactions') }}
