{{ config(materialized='table') }}

select
  transaction_bk,
  category_nm,
  description,
  transaction_amt,
  transaction_currency_cd,
  transacted_at_utc,
  total_rewards_amt,
  current_timestamp at time zone 'UTC' as processed_at
from
  {{ ref('core_load_t_bank_transactions') }}
where
  status_nm = 'OK'
