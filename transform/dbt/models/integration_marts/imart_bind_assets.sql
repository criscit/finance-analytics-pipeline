{{ config(materialized='view', alias='view_assets') }}

select type, platform_name, category, description, amount_currency, currency, amount_rub,
       amount_usd, apy_pct, source, comments
from {{ ref('mart_assets') }}
