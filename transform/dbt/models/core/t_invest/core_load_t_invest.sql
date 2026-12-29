{{ config(materialized='view') }}

select
  snapshot_at, account_id,
  account->>'type' as account_type,
  account->>'status' as account_status,
  (account->>'openedDate')::timestamptz as opened_at,
  portfolio, balances, operations,
  snapshot_at = max(snapshot_at) over () as is_current,
  snapshot_at = max(snapshot_at) over (partition by account_id) as latest_for_account
from {{ ref('stg_load_t_invest') }}
