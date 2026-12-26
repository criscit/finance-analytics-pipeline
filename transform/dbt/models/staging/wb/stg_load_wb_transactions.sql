-- depends_on: {{ ref('transactions_column_map') }}
{{ config(materialized='table') }}

select
  {{ get_stg_columns_list_map('wb_transactions') }}
from {{ source('wb', 'transactions') }} as raw_transactions
