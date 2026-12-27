-- depends_on: {{ ref('transactions_column_map') }}
{{ config(materialized='table') }}

with typed as (
  select
    {{ get_stg_columns_list_map('fns_items') }}
  from {{ source('fns', 'items') }}
)
select typed.*, merchants.bank_description
from typed
left join {{ ref('fns_merchant_map') }} as merchants using (seller_inn)
