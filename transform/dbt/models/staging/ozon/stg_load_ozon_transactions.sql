-- depends_on: {{ ref('transactions_column_map') }}
{{ config(materialized='table') }}

select
  {{ get_stg_columns_list_map('ozon_transactions') }}
from {{ source('ozon', 'transactions') }} as raw_transactions
