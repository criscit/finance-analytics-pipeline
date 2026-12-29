with expanded as (
  select account_id, account_type, unnest(operations) as op
  from {{ ref('core_load_t_invest') }}
  where latest_for_account
)
select
  account_id, account_type,
  account_id || ':' || (op->>'id') as operation_bk,
  op->>'id' as operation_id,
  op->>'parentOperationId' as parent_operation_id,
  (op->>'date')::timestamptz at time zone 'UTC' as transacted_at_utc,
  op->>'type' as operation_type,
  op->>'description' as description,
  op->>'ticker' as ticker,
  op->>'name' as instrument_name,
  op->>'instrumentUid' as instrument_uid,
  (op->>'quantityDone')::bigint as quantity_done,
  {{ t_invest_amount('op.price') }} as price,
  {{ t_invest_amount('op.payment') }} as payment,
  upper(op.payment->>'currency') as currency
from expanded
