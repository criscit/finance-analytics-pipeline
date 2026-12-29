{{ config(materialized='view') }}

select
  snapshot_at::timestamptz as snapshot_at,
  account_id,
  account::json as account,
  portfolio::json as portfolio,
  balances::json as balances,
  operations::json[] as operations
from {{ source('t_invest', 'snapshot') }}
