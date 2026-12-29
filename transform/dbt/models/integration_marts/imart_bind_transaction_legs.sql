{{ config(materialized='view', alias='view_transaction_legs') }}

select transacted_at, platform_name, category, description, amount_currency,
       currency, reference_price_usd, movement_id
from {{ ref('mart_native_movements') }}
