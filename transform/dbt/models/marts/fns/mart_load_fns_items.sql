select
  * exclude (__load_key),
  -- Value of goods at final settlement, including prepaid goods. Not a bank debit.
  case when payment_stage = 'full_settlement' then
    case operation_kind
      when 'purchase' then -item_amt_rub
      when 'refund' then item_amt_rub
    end
  end as settled_item_amt_rub
from {{ ref('core_load_fns_items') }}
