{{ config(materialized='view', alias='view_transactions') }}

select transacted_at, platform_name, expense_type, category, subcategory,
       description, amount_rub, amount_usd, comment, movement_id
from {{ ref('mart_spendings') }}
